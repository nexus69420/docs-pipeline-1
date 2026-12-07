"""Previewed DEV search routing. PROD is always observation-only."""

from contextlib import ExitStack
from datetime import datetime, timezone, timedelta
import json
import os
from uuid import uuid4

from fastapi import HTTPException
from pydantic import BaseModel, ConfigDict, Field

from .. import db, search_consumers as consumers, vector_store
from ..auth.permissions import Permission
from ..index_creation_state import stamp
from ..index_locks import assert_writable, collection_lock
from ..index_operation_state import transaction
from . import access, index_creation, indexes


class Selection(BaseModel):
    model_config=ConfigDict(extra="forbid")
    index: str = Field(pattern=r"^[a-z0-9_]{1,40}$")


class Confirmation(BaseModel):
    model_config=ConfigDict(extra="forbid")
    confirmation: str = Field(max_length=255)


def definition(consumer_id,user,*,write=False):
    try: consumer=consumers.definition(consumer_id)
    except ValueError as exc: raise HTTPException(503,str(exc)) from exc
    if not consumer: raise HTTPException(404,"Search service not found")
    access.assert_can_view_tenant(user,consumer.instance)
    if write and user.token_disabled_mode:
        raise HTTPException(403,"DEV switching requires enabled authentication and admin in the tenant")
    needed=Permission.ADMIN if write else Permission.SEARCH
    if needed not in user.permissions_in(consumer.instance): raise HTTPException(403,"Requires permission in this tenant")
    if write and (consumer.environment!="dev" or consumer.kind!="managed"):
        raise HTTPException(403,"Only managed DEV search services can switch; PROD is read-only")
    return consumer


def get_operation(operation_id):
    with db.get_connection() as conn:
        row=conn.execute("SELECT * FROM search_route_operations WHERE id=?",(operation_id,)).fetchone()
        return dict(row) if row else None


def visible(operation_id,user):
    op=get_operation(operation_id)
    if not op: raise HTTPException(404,"Routing operation not found")
    consumer=definition(op["consumer_id"],user,write=True)
    if consumer.instance!=op["instance"]: raise HTTPException(404,"Routing operation not found")
    return consumer,op


def public(op):
    baseline=json.loads(op["baseline_json"])
    return {key:op[key] for key in ("id","consumer_id","instance","logical_index","physical_index","status","error_message","created_at","updated_at")} | {
        "previous_target":(baseline["sql"]["route"] or {}).get("physical_index"),
        "target_records":baseline["live"]["records"],"environment":"dev",
    }


def list_consumers(user):
    try: entries=consumers.definitions()
    except ValueError as exc: raise HTTPException(503,str(exc)) from exc
    scope=access.instance_scope_for_user(user)
    rows=[]
    for c in entries:
        if (scope is not None and c.instance not in scope) or Permission.SEARCH not in user.permissions_in(c.instance): continue
        saved=consumers.route(c.id)
        if saved and saved["instance"]!=c.instance: saved=None
        observed=consumers.probe(c)
        verified=bool(c.kind=="managed" and saved and observed.get("identity_verified")
                      and observed["state"]=="reported" and observed.get("revision")==saved["revision"]
                      and observed.get("collection")==saved["physical_index"])
        admin=Permission.ADMIN in user.permissions_in(c.instance) and not user.token_disabled_mode
        with db.get_connection() as conn:
            operations=[public(dict(r)) for r in conn.execute("SELECT * FROM search_route_operations WHERE consumer_id=? AND instance=? ORDER BY created_at DESC LIMIT 10",(c.id,c.instance))] if admin and c.kind=="managed" and c.environment=="dev" else []
        recovery=bool(c.kind=="managed" and saved and not saved["verified_at"])
        if recovery and admin and saved["operation_id"] not in {op["id"] for op in operations}:
            active=get_operation(saved["operation_id"])
            if active and active["instance"]==c.instance and active["consumer_id"]==c.id: operations.insert(0,public(active))
        state="verified" if verified else "drift" if c.kind=="managed" and saved and observed["state"]=="reported" else observed["state"]
        if c.kind=="managed" and not saved and observed.get("identity_verified") and observed.get("gateway_status")=="unconfigured": state="unconfigured"
        rows.append({"id":c.id,"label":c.label,"instance":c.instance,"environment":c.environment,
            "configured_target":saved["physical_index"] if saved else c.protected_collection,
            "observed_target":observed.get("collection"),
            "state":state,"reason":"Stored and running targets do not match" if state=="drift" else observed.get("reason"),
            "source":"Managed gateway readback" if c.kind=="managed" else "Configured service health report; application routing must be verified separately",
            "can_switch":admin and c.kind=="managed" and c.environment=="dev" and vector_store.vector_store_backend()=="qdrant",
            "recovery_required":recovery,
            "operations":operations,
            "choices":[{"index":r["name"],"label":r["display_name"] or r["name"]} for r in db.list_indexes(c.instance) if r["status"]=="active"] if admin and c.kind=="managed" and c.environment=="dev" else []})
    return {"services":rows,"checked_at":stamp(),"note":"Switching DEV retrieval does not change ingestion defaults or copy documents. PROD routing is read-only."}


def sql_state(c,name,conn=None):
    if conn is None:
        with db.get_connection() as connection:
            connection.execute("BEGIN")
            return sql_state(c,name,connection)
    tenant=conn.execute("SELECT * FROM tenants WHERE id=?",(c.instance,)).fetchone()
    target=conn.execute("SELECT * FROM tenant_indexes WHERE instance=? AND name=?",(c.instance,name)).fetchone()
    return {"tenant":dict(tenant) if tenant else None,"registration":dict(target) if target else None,
            "route":consumers.route(c.id,conn),"config_hash":consumers.config_hash(c),
            "profile_hash":consumers.profile_hash(),"backend":vector_store.vector_store_backend(),
            "backend_url":vector_store.get_vector_store().url,
            "mapping":os.environ.get("QDRANT_INDEX_MAP",""),
            "suffix":os.environ.get("QDRANT_INDEX_SUFFIX","")}


def validate_binding(c,current):
    if current["backend"]!="qdrant": raise ValueError("DEV routing requires Qdrant")
    if not current["tenant"] or current["tenant"]["status"]!="active": raise ValueError("The tenant is not active")
    row=current["registration"]
    if not row or row["status"]!="active": raise ValueError("Select an active registered tenant index")
    if row.get("embedding_model") and row["embedding_model"]!=index_creation.profile()["model"]:
        raise ValueError("The destination uses a different registered embedding model")
    saved=current["route"]
    if saved and saved["instance"]!=c.instance: raise ValueError("Saved route ownership needs operator review")
    return row


def destination(store,c,row):
    mapped=indexes.physical_for_backend(row["marqo_index"]) or row["marqo_index"]
    return store.list_index_aliases().get(mapped,mapped)


def validate_live(store,c,target):
    assert_writable("qdrant",store.url,target)
    if not store.index_exists(target): raise ValueError("The destination collection is missing")
    live=store.inspect_collection(target,c.instance)
    if not live["records"]: raise ValueError("Ingest documents into the destination before switching DEV")
    if live["records"]!=live["own_records"]: raise ValueError("Destination ownership is mixed or unstamped")
    schema=store.describe_index(target)
    if not schema.has_passage_tensor or schema.missing_core: raise ValueError("Destination schema is incompatible with pipeline retrieval")
    return live


def gateway_matches(c,saved):
    observed=consumers.probe(c)
    if not observed.get("identity_verified"): return False
    if saved is None: return observed.get("gateway_status")=="unconfigured" and observed.get("configured_collection") is None and observed.get("collection") is None and observed.get("revision") is None
    configured=(observed.get("configured_collection")==saved["physical_index"] and observed.get("configured_revision")==saved["revision"])
    return configured and (observed["state"]!="reported" or
                           (observed.get("collection")==saved["physical_index"] and observed.get("revision")==saved["revision"]))


def production_evidence(c):
    result=[]
    for prod in consumers.definitions():
        # A differently labelled/tenanted PROD service may still reach this
        # DEV gateway. Tenant membership is not evidence of route isolation.
        if prod.environment!="prod": continue
        observed=consumers.probe(prod)
        if observed["state"]!="reported": raise ValueError("A configured PROD target is unverified; DEV switching is blocked until its isolation can be checked")
        if observed.get("reported_consumer_id")==c.id or observed.get("reported_environment")=="dev":
            raise ValueError("A PROD service reports a managed DEV gateway; separate its routing before switching DEV")
        result.append({"id":prod.id,"collection":observed["collection"],"consumer_id":observed.get("reported_consumer_id")})
    return result


def preview(consumer_id,selection,user):
    c=definition(consumer_id,user,write=True)
    try:
        current=sql_state(c,selection.index);row=validate_binding(c,current)
        saved=current["route"]
        if saved and not saved["verified_at"]: raise ValueError("Recover the saved routing operation before starting another")
        if not gateway_matches(c,saved): raise ValueError("Managed gateway identity/current target could not be verified; deploy/configure it first")
        production=production_evidence(c)
        store=vector_store.get_vector_store();target=destination(store,c,row)
        if saved and target==saved["physical_index"] and saved["profile_hash"]==current["profile_hash"] and saved["config_hash"]==current["config_hash"]:
            raise ValueError("DEV already uses this collection")
        live=validate_live(store,c,target)
        if sql_state(c,selection.index)!=current: raise ValueError("Routing/index state changed during verification")
    except (ValueError,vector_store.VectorStoreError) as exc:
        message=str(exc) if isinstance(exc,ValueError) else "Destination verification failed; no routing changed"
        raise HTTPException(409,message) from exc
    now=stamp();op={"id":uuid4().hex,"consumer_id":c.id,"instance":c.instance,"logical_index":row["name"],
        "physical_index":target,"actor":user.user_id,"status":"preview","baseline_json":json.dumps({"sql":current,"live":live,"production":production}),
        "created_at":now,"updated_at":now}
    with transaction() as conn:
        if sql_state(c,selection.index,conn)!=current: raise HTTPException(409,"Routing state changed; create a fresh preview")
        conn.execute(f"INSERT INTO search_route_operations ({','.join(op)}) VALUES ({','.join('?' for _ in op)})",tuple(op.values()))
    return public(get_operation(op["id"]))


def verify_applied(c,op):
    saved=consumers.route(c.id)
    if not saved or saved["operation_id"]!=op["id"]: raise HTTPException(409,"Saved routing state changed; no route was overwritten")
    observed=consumers.probe(c)
    good=(observed.get("identity_verified") and observed["state"]=="reported" and
          observed.get("collection")==saved["physical_index"] and observed.get("revision")==saved["revision"])
    with transaction() as conn:
        if consumers.route(c.id,conn)!=saved: raise HTTPException(409,"Routing state changed during readback")
        if good:
            now=stamp()
            conn.execute("UPDATE search_consumer_routes SET verified_at=? WHERE consumer_id=?",(now,c.id))
            conn.execute("UPDATE search_route_operations SET status='completed',error_message=NULL,updated_at=? WHERE id=?",(now,op["id"]))
        else:
            conn.execute("UPDATE search_route_operations SET status='needs_retry',error_message=?,updated_at=? WHERE id=?",
                         ("DEV target was saved but gateway readback is unconfirmed. Retry this saved operation; do not submit a replacement.",stamp(),op["id"]))
    return public(get_operation(op["id"]))


def confirm(operation_id,confirmation,user):
    c,op=visible(operation_id,user)
    if op["status"]=="completed": return public(op)
    if confirmation.confirmation!=op["physical_index"]: raise HTTPException(400,"Type the exact previewed collection name")
    baseline=json.loads(op["baseline_json"]);store=vector_store.get_vector_store()
    if baseline["sql"]["config_hash"]!=consumers.config_hash(c) or baseline["sql"]["profile_hash"]!=consumers.profile_hash() or baseline["sql"]["backend_url"]!=store.url:
        raise HTTPException(409,"Service/backend/model configuration changed; routing was not redirected")
    try:
        with ExitStack() as locks:
            locks.enter_context(collection_lock("routing",str(db.DB_PATH),c.id))
            op=get_operation(operation_id)
            if op["status"]=="completed": return public(op)
            saved=consumers.route(c.id)
            if saved and saved["operation_id"]==op["id"]: return verify_applied(c,op)
            if op["status"]!="preview": raise HTTPException(409,"Create a fresh routing preview")
            if datetime.now(timezone.utc)-datetime.fromisoformat(op["created_at"])>timedelta(minutes=15): raise HTTPException(409,"Routing preview expired")
            targets={op["physical_index"]}
            if saved: targets.add(saved["physical_index"])
            for target in sorted(targets): locks.enter_context(collection_lock("qdrant",store.url,target))
            current=sql_state(c,op["logical_index"]);row=validate_binding(c,current)
            if current!=baseline["sql"] or destination(store,c,row)!=op["physical_index"]: raise ValueError("Routing/index state changed since preview")
            if not gateway_matches(c,saved): raise ValueError("The current gateway target changed or could not be verified")
            if production_evidence(c)!=baseline["production"]: raise ValueError("PROD routing observations changed; create a fresh DEV preview")
            if validate_live(store,c,op["physical_index"])!=baseline["live"]: raise ValueError("Destination content/settings changed since preview")
            with transaction() as conn:
                if sql_state(c,op["logical_index"],conn)!=baseline["sql"]: raise ValueError("Routing state changed before publication")
                db._assert_binding_available(conn,c.instance,op["logical_index"])
                now=stamp()
                conn.execute("""INSERT INTO search_consumer_routes VALUES (?,?,?,?,?,?,?,?,NULL,?)
                    ON CONFLICT(consumer_id) DO UPDATE SET instance=excluded.instance, logical_index=excluded.logical_index,
                    physical_index=excluded.physical_index,backend_url=excluded.backend_url,profile_hash=excluded.profile_hash,
                    config_hash=excluded.config_hash,revision=excluded.revision,verified_at=NULL,operation_id=excluded.operation_id""",
                    (c.id,c.instance,op["logical_index"],op["physical_index"],store.url,consumers.profile_hash(),consumers.config_hash(c),op["id"],op["id"]))
                conn.execute("UPDATE search_route_operations SET status='verifying',updated_at=? WHERE id=?",(now,op["id"]))
                conn.execute("""INSERT INTO audit_logs (workflow_id,document_id,action_type,entity_type,metadata,timestamp)
                    VALUES ('','','dev_search_switch','search_consumer',?,?)""",
                    (json.dumps({"consumer_id":c.id,"instance":c.instance,"from":(saved or {}).get("physical_index"),"to":op["physical_index"],
                                 "operation_id":op["id"],"requested_by":op["actor"],"actor":user.user_id}),now))
            return verify_applied(c,op)
    except db.IndexUnavailable as exc: raise HTTPException(409,str(exc)) from exc
    except (ValueError,vector_store.VectorStoreError) as exc:
        raise HTTPException(409,str(exc) if isinstance(exc,ValueError) else "Destination verification failed; retry after checking the service") from exc
