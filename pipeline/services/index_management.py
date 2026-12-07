"""Previewed index changes. Backend work never runs inside a SQL transaction."""

from contextlib import ExitStack
from copy import deepcopy
from datetime import datetime, timezone, timedelta
import hashlib
import json
import logging
import os
from typing import Literal
from uuid import uuid4

from fastapi import HTTPException
from pydantic import BaseModel, ConfigDict, Field, StrictBool

from .. import db, index_operation_state as state, search_consumers, vector_store
from ..auth.permissions import Permission
from ..index_creation_state import stamp
from ..index_locks import collection_lock
from ..ingestion_records import prepare_ingestion_records
from ..instances import normalize_instance
from . import access, index_creation, indexes

_log = logging.getLogger(__name__)


class Change(BaseModel):
    model_config = ConfigDict(extra="forbid")
    action: Literal["edit", "set_default", "unregister", "delete"]
    display_name: str | None = Field(None, max_length=120)
    purpose: str | None = Field(None, max_length=1000)
    on_disk_payload: StrictBool | None = None


class Confirm(BaseModel):
    model_config = ConfigDict(extra="forbid")
    confirmation: str = Field("", max_length=255)
    external_usage_checked: StrictBool = False


def digest(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True, ensure_ascii=False).encode()).hexdigest()


def authorise(user, instance, action):
    instance = access.assert_can_manage_indexes(user, instance)
    if action != "edit" and user.token_disabled_mode:
        raise HTTPException(403, "Index removal/default changes require enabled authentication and admin in the tenant")
    if action != "edit" and Permission.ADMIN not in user.permissions_in(instance):
        raise HTTPException(403, "This index action requires admin in the tenant")
    return instance


def public(record):
    return {key: record[key] for key in ("id","instance","name","action","physical_index","status","error_message","created_at","updated_at")} | {
        "impact": json.loads(record["impact_json"]) if record["impact_json"] else None,
    }


def visible(operation_id, user):
    record = state.get(operation_id)
    if not record:
        raise HTTPException(404, "Index operation not found")
    access.assert_can_manage_indexes(user, record["instance"])
    return record


def controls(instance, name, user):
    instance = access.assert_can_view_tenant(user, instance)
    row = db.get_index(instance, name)
    if not row:
        raise HTTPException(404, "Index not found")
    permissions = user.permissions_in(instance)
    can_edit = bool(permissions & {Permission.PIPELINE, Permission.ADMIN})
    return {"enabled": vector_store.vector_store_backend() == "qdrant", "can_edit": can_edit,
            "can_admin": Permission.ADMIN in permissions and not user.token_disabled_mode, "model_read_only": True,
            "operations": [public(r) for r in state.recent(instance,row["name"])] if can_edit else []}


def search_targets(user):
    scope = access.instance_scope_for_user(user)
    if scope is None:
        scope = sorted({r["instance"] for r in db.index_inventory_snapshot([])["registry"]})
    try:
        aliases = vector_store.get_vector_store().list_index_aliases()
    except vector_store.VectorStoreError:
        aliases = None
    targets = []
    for instance in scope:
        if Permission.SEARCH not in user.permissions_in(instance): continue
        for row in db.list_indexes(instance):
            if row["status"] != "active": continue
            targets.append({"instance":instance,"index":row["name"],"label":row["display_name"] or row["name"],
                            "is_default":bool(row["is_default"]),
                            "physical_index":_physical(row["marqo_index"],aliases) if aliases is not None else None})
    return {"targets":targets,"can_custom":user.is_instance_unrestricted()}


def _physical(stored, aliases):
    mapped = indexes.physical_for_backend(stored) or stored
    return aliases.get(mapped, mapped)


def _config():
    return {"embedding": index_creation.profile(), "mapping": os.environ.get("QDRANT_INDEX_MAP", ""),
            "suffix": os.environ.get("QDRANT_INDEX_SUFFIX", ""), "default": vector_store.default_physical_index(),
            "search": db.get_search_settings()["indexName"], "import_deployment": os.environ.get("CHUNK_IMPORT_DEPLOYMENT", ""),
            "import_targets": os.environ.get("CHUNK_IMPORT_DEV_TARGETS", ""),
            "search_consumers":os.environ.get("SEARCH_CONSUMERS_JSON","[]")}


def evidence(snapshot, record, aliases):
    row = next((r for r in snapshot["registry"] if r["instance"] == record["instance"] and r["name"] == record["name"]), None)
    if not row:
        raise ValueError("The registration no longer exists; refresh its operation status")
    row = dict(row)
    if record.get("_fenced") and row["status"] == "deleting":
        row["status"] = "active"
    default = next((r for r in snapshot["registry"] if r["instance"] == record["instance"] and r["is_default"]), None)
    source = _physical(default["marqo_index"],aliases) if default else None
    target = record["physical_index"]
    payload = json.loads(record["payload_json"])
    metadata_only = record["action"] == "edit" and payload.get("on_disk_payload") is None
    relevant = {target, source} if record["action"] == "set_default" else {target}
    registrations = [dict(r) for r in snapshot["registry"] if _physical(r["marqo_index"],aliases) in relevant]
    for r in registrations:
        if record.get("_fenced") and r["instance"] == record["instance"] and r["name"] == record["name"]:
            r["status"] = "active"
    history = [h for h in snapshot["history"] if _physical(h["index_name"],aliases) in relevant]
    publications = [p for p in snapshot["imports"] if _physical(p["physical_index"],aliases) in relevant]
    value = {"row":row,"tenant":snapshot["tenant"],"config":_config()}
    if not metadata_only:
        value.update(registrations=registrations,default=default,documents=snapshot["documents"],
                     history=history,publications=publications,jobs=snapshot["jobs"],manifests=snapshot["manifests"],
                     aliases={k:v for k,v in aliases.items() if v in relevant or k in relevant})
        value["consumer_routes"]=[r for r in snapshot["consumer_routes"] if r["physical_index"] in relevant or
                                  (r["instance"]==record["instance"] and r["logical_index"]==record["name"])]
    return digest(value), row, default, registrations, history, publications


def _imports(snapshot, instance=None, name=None):
    try:
        mapping = json.loads(os.environ.get("CHUNK_IMPORT_DEV_TARGETS", "{}"))
    except ValueError:
        return []
    if os.environ.get("CHUNK_IMPORT_DEPLOYMENT", "").strip().lower() != "dev" or not isinstance(mapping,dict):
        return []
    return [r for r in snapshot["registry"] if mapping.get(r["instance"]) == r["name"]
            and (instance is None or (r["instance"] == instance and r["name"] == name))]


def coverage(store, target, live, documents):
    """Check exact expected IDs, payloads, exclusions and visibility from SQL."""
    for doc in documents:
        expected = prepare_ingestion_records(doc["document_id"],doc["filename"],db.get_chunks(doc["workflow_id"],include_excluded=True),
                                             workflow_id=doc["workflow_id"],instance=doc["instance"])
        if doc.get("is_disabled") or doc.get("query_enabled") == 0:
            expected = []
        if live["workflows"].get(doc["workflow_id"],0) != len(expected):
            return False
        for start in range(0,len(expected),100):
            wanted = {r["_id"]:r for r in expected[start:start+100]}
            actual = {r.get("_id"):r for r in store.get_documents(target,list(wanted))}
            if actual.keys() != wanted.keys():
                return False
            for key, record in wanted.items():
                hit = actual[key]
                if hit.get("query_enabled") is not True:
                    return False
                for field in ("instance","workflow_id","doc_id","chunk_num","text","text_for_embedding","is_reference","domain_tags"):
                    if field == "domain_tags":
                        if (hit.get(field) or "") != (record.get(field) or ""): return False
                    elif hit.get(field) != record.get(field):
                        return False
    return True


def _plan(record, snapshot, store, aliases):
    sql_hash,row,default,registrations,history,publications = evidence(snapshot,record,aliases)
    target,action = record["physical_index"],record["action"]
    payload = json.loads(record["payload_json"])
    blockers,desired = [],{}
    if not snapshot["tenant"] or snapshot["tenant"]["status"] != "active": blockers.append("The tenant is not active")
    if row["status"] != "active": blockers.append("The registration has an unresolved operation")
    if _physical(row["marqo_index"],aliases) != target: blockers.append("The collection mapping changed")
    others = [r for r in registrations if _physical(r["marqo_index"],aliases) == target and r["id"] != row["id"]]
    foreign = any(r["instance"] != record["instance"] for r in registrations)
    old_name = default["name"] if default else None
    moved = [d for d in snapshot["documents"] if d["index"] is None or (default and d["index"] == old_name)] if action == "set_default" else []
    assigned = [d for d in snapshot["documents"] if d["index"] == row["name"] or (d["index"] is None and row["is_default"])]
    known = []
    if row["is_default"]: known.append("Tenant default ingestion/search")
    if _physical(vector_store.default_physical_index(),aliases) == target: known.append("Configured backend default")
    if _physical(db.get_search_settings()["indexName"],aliases) == target: known.append("Configured physical search target")
    import_rows = _imports(snapshot)
    if action != "edit" and os.environ.get("CHUNK_IMPORT_DEPLOYMENT", "").strip().lower() == "dev":
        try:
            configured = json.loads(os.environ.get("CHUNK_IMPORT_DEV_TARGETS", "{}"))
            if not isinstance(configured,dict): raise ValueError()
            if record["instance"] in configured and not any(r["instance"] == record["instance"] for r in import_rows): raise ValueError()
        except ValueError:
            blockers.append("Prepared-import routing cannot be verified; reconcile its configuration first")
    if any(_physical(r["marqo_index"],aliases) == target for r in import_rows): known.append("Configured prepared-import target")
    if publications: known.append("Pinned prepared-import publications")
    routes=[r for r in snapshot["consumer_routes"] if r["backend_url"]==store.url and r["physical_index"]==target]
    for route in routes: known.append("Managed DEV search: "+route["consumer_id"] if route["instance"]==record["instance"] else "Other tenant search service")
    external=record.get("_external",[])
    if action=="delete":
        for consumer in external:
            if consumer["state"]!="reported": blockers.append("A configured external search service could not be verified")
            if target in {consumer.get("collection"),consumer.get("protected_collection")}:
                known.append("External search: "+consumer["label"])
    affected = moved if action == "set_default" else [d for d in snapshot["documents"] if d["workflow_id"] in {h["workflow_id"] for h in history}]
    busy_ids = {d["workflow_id"] for d in moved+assigned+affected}
    busy = any(j["workflow_id"] in busy_ids and j["status"] in {"running","queued","pending","waiting_review"} for j in snapshot["jobs"])
    live = None
    marker = None
    missing_after_delete = False
    metadata_only = action == "edit" and payload.get("on_disk_payload") is None
    if not metadata_only and action != "unregister":
        if foreign: blockers.append("Collection ownership is shared or cannot be established")
        elif not store.index_exists(target):
            if action == "delete" and record.get("_fenced"):
                missing_after_delete = True
            else: blockers.append("The collection is missing; this action cannot proceed")
        else:
            live = store.inspect_collection(target,record["instance"])
            if live["own_records"] != live["records"]: blockers.append("Collection ownership is shared or cannot be established")
            marker = store.index_creation_token(target)
    if action == "edit":
        desired = {key:payload[key].strip() for key in ("display_name","purpose") if payload.get(key) is not None and payload[key].strip() != (row.get(key) or "")}
        if payload.get("on_disk_payload") is not None:
            if others: blockers.append("Shared collection storage cannot be changed through one registration")
            if not row.get("creation_id") or marker != row["creation_id"]: blockers.append("Storage edits require a collection created and owned by this pipeline")
            if live and live["config"]["params"].get("on_disk_payload") != payload["on_disk_payload"]:
                desired["on_disk_payload"] = payload["on_disk_payload"]
            if record.get("_recovering") and live and not blockers:
                desired["on_disk_payload"] = payload["on_disk_payload"]
            if busy: blockers.append("A related document/import job is still active")
        if not desired: blockers.append("No supported setting or metadata change was selected")
    elif action == "set_default":
        if row["is_default"]: blockers.append("This index is already the tenant default")
        if row.get("embedding_model") and row["embedding_model"] != index_creation.profile()["model"]:
            blockers.append("The registered embedding model differs from the configured pipeline model; rebuild and verify a compatible destination first")
        if default and default["status"] != "active": blockers.append("The current default has an unresolved operation")
        if busy or any(d["stage"] != "completed" for d in moved): blockers.append("Current default documents have unfinished work; finish or reconcile it first")
        source = _physical(default["marqo_index"],aliases) if default else None
        if source and source != target:
            if any(_physical(r["marqo_index"],aliases) == source for r in import_rows) or any(_physical(p["physical_index"],aliases) == source for p in publications):
                blockers.append("Prepared imports are pinned to an affected destination; reconcile that routing before changing the default")
        if live and not blockers:
            report = store.describe_index(target)
            if not report.has_passage_tensor or report.missing_core: blockers.append("The destination schema is not compatible with pipeline retrieval")
            elif not coverage(store,target,live,moved): blockers.append("The destination does not contain the exact current chunks/visibility for every affected document; populate and verify it first")
    else:
        if row["is_default"]: blockers.append("Set another verified tenant default before removing this registration")
        if assigned: blockers.append("Documents are still assigned here; move/reconcile their destination first")
        if busy: blockers.append("A related document job is still active")
        if action == "unregister":
            if any(r["instance"]==record["instance"] and r["logical_index"]==record["name"] for r in snapshot["consumer_routes"]):
                blockers.append("A managed DEV search service still uses this logical registration")
            if _imports(snapshot,record["instance"],record["name"]) or any(p["instance"] == record["instance"] and p["logical_index"] == record["name"] for p in publications):
                blockers.append("A prepared-import route/publication still uses this logical registration")
            if not others and known: blockers.append("A configured consumer still depends on this collection registration")
        else:
            if others: blockers.append("Other registrations share this collection; physical deletion is blocked")
            if any(value == target or key == target for key,value in aliases.items()): blockers.append("Native backend aliases still refer to this collection")
            if known: blockers.append("A configured consumer or pinned publication still uses this collection")
            if not row.get("creation_id") or (not missing_after_delete and marker != row["creation_id"]): blockers.append("Physical deletion requires verified pipeline ownership; legacy/unregistered data is protected")
            if any(normalize_instance(h["instance"]) != record["instance"] for h in history): blockers.append("Other tenant history still references this collection")
    if action != "edit" and any(payload.get(k) is not None for k in ("display_name","purpose","on_disk_payload")):
        blockers.append("Edit fields cannot be combined with this action")
    impact = {"allowed":not blockers,"blockers":list(dict.fromkeys(blockers)),"physical_index":target,
              "known_consumers":known,"external_consumers":"Configured services are checked; unregistered consumers still require operator confirmation",
              "documents_assigned":len(assigned),"affected_documents":len(affected),"unset_index_documents":sum(d["index"] is None for d in moved),
              "documents":[{"workflow_id":d["workflow_id"],"filename":d["display_name"] or d["filename"]} for d in affected[:100]],
              "live_records":live["records"] if live and live["own_records"] == live["records"] else None,
              "old_default":old_name,"changes":desired,"data_retained":action == "unregister",
              "model_read_only":True,"backend_already_deleted":missing_after_delete}
    baseline = {"sql_hash":sql_hash,"live":live,"marker":marker,"desired":desired,
                "affected_ids":[d["workflow_id"] for d in moved],"history_names":sorted({h["index_name"] for h in history}),
                "external":external}
    return baseline,impact


def preview(instance,name,payload,user):
    instance = authorise(user,instance,payload.action)
    row = db.get_index(instance,name)
    if not row: raise HTTPException(404,"Index not found")
    if vector_store.vector_store_backend() != "qdrant": raise HTTPException(409,"Managed index changes currently require Qdrant")
    store = vector_store.get_vector_store()
    try: aliases = store.list_index_aliases()
    except vector_store.VectorStoreError as exc: raise HTTPException(503,"Backend aliases are unavailable; no change was made") from exc
    record = {"id":uuid4().hex,"instance":instance,"name":row["name"],"action":payload.action,"actor":user.user_id,
              "payload_json":payload.model_dump_json(),"backend":"qdrant","backend_url":store.url,
              "physical_index":_physical(row["marqo_index"],aliases),"created_at":stamp(),"updated_at":stamp()}
    state.reserve(record)
    try:
        record["_external"]=search_consumers.protections(instance) if payload.action=="delete" else []
        before = state.snapshot(instance,default_docs=payload.action == "set_default")
        baseline,impact = _plan(record,before,store,aliases)
        after = state.snapshot(instance,default_docs=payload.action == "set_default")
        if evidence(after,record,aliases)[0] != baseline["sql_hash"]:
            raise ValueError("Pipeline records changed during verification; create a fresh preview")
        state.mark(record["id"],"preview" if impact["allowed"] else "blocked",baseline=baseline,impact=impact)
    except (ValueError,vector_store.VectorStoreError):
        state.mark(record["id"],"blocked",error="The preview could not be verified. No changes were made; create a fresh preview.")
    return public(state.get(record["id"]))


def recheck(operation_id,user):
    record = visible(operation_id,user)
    authorise(user,record["instance"],record["action"])
    if record["status"] == "completed": return public(record)
    if vector_store.vector_store_backend() != record["backend"]: raise HTTPException(409,"Backend changed; operation was not redirected")
    store = vector_store.get_vector_store()
    if store.url != record["backend_url"]: raise HTTPException(409,"Backend connection changed; operation was not redirected")
    try:
        with collection_lock(record["backend"],store.url,record["physical_index"]):
            fence = state.fence(record)
            record["_fenced"] = bool(fence and fence["operation_id"] == record["id"])
            record["_recovering"] = record["status"] in {"running","needs_retry","blocked"}
            record["_external"]=search_consumers.protections(record["instance"]) if record["action"]=="delete" else []
            aliases = store.list_index_aliases()
            if record["physical_index"] in aliases: raise ValueError("The target name became an alias; recheck was blocked")
            snap = state.snapshot(record["instance"],default_docs=record["action"] == "set_default")
            old = json.loads(record["baseline_json"] or "{}")
            row = next((r for r in snap["registry"] if r["instance"] == record["instance"] and r["name"] == record["name"]),None)
            if record["_fenced"] and (not row or row["creation_id"] != old.get("marker")):
                raise ValueError("The registration ownership changed during recovery")
            baseline,impact = _plan(record,snap,store,aliases)
            if record["_fenced"] and baseline["marker"] is None: baseline["marker"] = old.get("marker")
            if evidence(state.snapshot(record["instance"],default_docs=record["action"] == "set_default"),record,aliases)[0] != baseline["sql_hash"]:
                raise ValueError("Pipeline records changed during recheck")
            state.mark(record["id"],"preview" if impact["allowed"] else "blocked",baseline=baseline,impact=impact)
    except db.IndexUnavailable as exc: raise HTTPException(409,str(exc)) from exc
    except (ValueError,vector_store.VectorStoreError) as exc:
        state.mark(record["id"],"blocked",error="Recheck could not establish a safe current preview. Existing deletion fences remain in place.")
    return public(state.get(record["id"]))


def execute(operation_id,confirmation,user):
    record = visible(operation_id,user)
    authorise(user,record["instance"],record["action"])
    if record["status"] == "completed": return public(record)
    record["_executor"] = user.user_id
    if record["status"] not in {"preview","running","needs_retry"}: raise HTTPException(409,"Create a new verified preview before applying this action")
    baseline = json.loads(record["baseline_json"])
    if not baseline: raise HTTPException(409,"No verified preview is available")
    if record["status"] == "preview" and datetime.now(timezone.utc)-datetime.fromisoformat(record["updated_at"]) > timedelta(minutes=15):
        raise HTTPException(409,"The preview expired; verify a fresh preview")
    required = record["physical_index"] if record["action"] == "delete" else record["name"]
    if record["action"] != "edit" and confirmation.confirmation != required:
        raise HTTPException(400,"Confirmation does not match the previewed target")
    if record["action"] in {"unregister","delete"} and not confirmation.external_usage_checked:
        raise HTTPException(400,"Confirm that external users/consumers were checked before removing this target")
    if vector_store.vector_store_backend() != record["backend"]: raise HTTPException(409,"Backend configuration changed; operation was not redirected")
    store = vector_store.get_vector_store()
    if store.url != record["backend_url"]: raise HTTPException(409,"Backend connection changed; operation was not redirected")
    try:
        with ExitStack() as locks:
            snap = state.snapshot(record["instance"],default_docs=record["action"] == "set_default")
            aliases = store.list_index_aliases()
            default = next((r for r in snap["registry"] if r["instance"] == record["instance"] and r["is_default"]),None)
            targets = {record["physical_index"]}
            if record["action"] == "set_default" and default: targets.add(_physical(default["marqo_index"],aliases))
            for target in sorted(targets): locks.enter_context(collection_lock(record["backend"],store.url,target))
            latest = state.get(operation_id)
            if latest["status"] == "completed": return public(latest)
            if latest["updated_at"] != record["updated_at"]:
                raise HTTPException(409,"The saved operation changed; reload its current preview before confirming")
            fence = state.fence(record)
            record["_fenced"] = bool(fence and fence["operation_id"] == record["id"])
            def validate(current):
                if evidence(current,record,aliases)[0] != baseline["sql_hash"]:
                    raise ValueError("Pipeline/consumer state changed since preview; no further change was made")
            validate(snap)
            if record["action"]=="delete" and search_consumers.protections(record["instance"])!=baseline.get("external",[]):
                raise ValueError("External search-service routing changed or could not be verified; refresh the preview")
            target = record["physical_index"]
            if target in aliases: raise ValueError("The target became a native alias; operation blocked")
            exists = store.index_exists(target) if baseline["live"] is not None else None
            current = store.inspect_collection(target,record["instance"]) if exists else None
            if baseline["live"] is not None:
                if current is None:
                    if record["action"] != "delete" or not record["_fenced"]: raise ValueError("The collection disappeared after preview")
                else:
                    comparison = deepcopy(current)
                    if record["action"] == "edit" and "on_disk_payload" in baseline["desired"]:
                        # Recover an update whose response was lost, permitting
                        # only this one expected config difference.
                        comparison["config"]["params"]["on_disk_payload"] = baseline["live"]["config"]["params"].get("on_disk_payload")
                    if comparison != baseline["live"]: raise ValueError("Backend content or settings changed since preview")
                    if record["action"] in {"edit","delete"} and store.index_creation_token(target) != baseline["marker"]:
                        raise ValueError("Collection ownership marker changed")
            if record["action"] == "delete":
                if not record["_fenced"]:
                    state.begin_delete(record,validate)
                    record["_fenced"] = True
                if exists: store.delete_owned_index(target,baseline["marker"])
                if store.index_exists(target): raise vector_store.VectorStoreError("Deletion not confirmed")
            else:
                state.mark(record["id"],"running")
                if record["action"] == "edit" and "on_disk_payload" in baseline["desired"]:
                    store.update_owned_storage(target,baseline["marker"],baseline["desired"]["on_disk_payload"])
            return public(state.commit(record,validate,affected_ids=baseline["affected_ids"],history_names=baseline["history_names"],desired=baseline["desired"]))
    except db.IndexUnavailable as exc:
        raise HTTPException(409,str(exc)) from exc
    except ValueError as exc:
        state.mark(record["id"],"blocked",error=str(exc))
    except Exception as exc:
        _log.error("Index operation %s outcome unconfirmed (%s)",record["id"],type(exc).__name__)
        state.mark(record["id"],"needs_retry",error="The outcome was not confirmed. Refresh/retry this saved operation; registration and deletion fences are retained.")
    return public(state.get(record["id"]))
