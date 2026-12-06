"""Read-only inventory of the configured backend, registry and pipeline history.

The registry grants visibility, not a collection-name prefix. Platform admins
retain their control-plane-only role. Unregistered discovery is available only
to the existing data-unrestricted local operator; tenant users see owned history.
"""

import json
import os
from datetime import datetime, timezone

from fastapi import HTTPException

from .. import db, search_consumers, vector_store
from ..auth.permissions import Permission
from ..instances import normalize_instance
from . import access, indexes


def _safe_settings(settings):
    # Return a deliberately small schema view, never arbitrary backend settings
    # or registry settings_json (which can contain connection credentials).
    result = {key: settings[key] for key in ("type", "model") if isinstance(settings.get(key), str)}
    if isinstance(settings.get("on_disk_payload"), bool):
        result["on_disk_payload"] = settings["on_disk_payload"]
    for key, fields in {
        "dense": ("name", "size", "distance", "multivector_comparator"),
        "sparse": ("name", "present", "modifier", "idf"),
    }.items():
        if isinstance(settings.get(key), dict):
            result[key] = {field: settings[key][field] for field in fields if field in settings[key]}
    result["fields"] = sorted({
        field["name"] for field in (settings.get("allFields") or [])
        if isinstance(field, dict) and isinstance(field.get("name"), str)
    })
    return result


def read_inventory(user, *, target=None, limit=50, offset=0, query=""):
    scope = access.instance_scope_for_user(user)
    if scope is not None:
        scope = [tenant for tenant in scope if Permission.SEARCH in user.permissions_in(tenant)]
    snapshot = db.index_inventory_snapshot(scope)
    unrestricted = scope is None
    allowed = None if unrestricted else set(scope)
    store = None
    discovery_error = None
    live_names = None
    native_aliases = {}
    has_visible_records = bool(snapshot["history"]) or any(
        allowed is None or normalize_instance(r["instance"]) in allowed for r in snapshot["registry"]
    )
    if has_visible_records or unrestricted:
        try:
            store = vector_store.get_vector_store()
            live_names = {r["indexName"] for r in store.list_indexes()}
            native_aliases = store.list_index_aliases()
        except vector_store.VectorStoreError:
            live_names = None
            discovery_error = (
                "Backend inventory unavailable. Pipeline records are still shown; "
                "native aliases cannot be resolved, so some entries may refer to the same collection."
            )

    def physical_for(name):
        mapped = indexes.physical_for_backend(name) or name
        return native_aliases.get(mapped, mapped)

    rows = {}
    documents = {d["workflow_id"]: d for d in snapshot["documents"]}
    members = {}
    ownership = {}

    def entry(name):
        physical = physical_for(name)
        if physical not in rows:
            rows[physical] = {
                "physical_index": physical, "aliases": set(), "registrations": [],
                "usage": [], "live_state": "unknown", "live_records": None,
                "live_error": None, "settings": None,
            }
            members[physical] = {}
        rows[physical]["aliases"].add(name)
        return rows[physical]

    def member(physical, workflow_id):
        if workflow_id not in members[physical]:
            members[physical][workflow_id] = {
                **documents[workflow_id], "assigned": False, "history": [],
            }
        return members[physical][workflow_id]

    registry = snapshot["registry"]
    for r in registry:
        ownership.setdefault(physical_for(r["marqo_index"]), set()).add(normalize_instance(r["instance"]))
    for r in snapshot["owners"]:
        ownership.setdefault(physical_for(r["index_name"]), set()).add(normalize_instance(r["instance"]))

    for r in registry:
        tenant = normalize_instance(r["instance"])
        if allowed is not None and tenant not in allowed:
            continue
        row = entry(r["marqo_index"])
        row["registrations"].append({
            "instance": tenant, "name": r["name"], "stored_index": r["marqo_index"],
            "is_default": bool(r["is_default"]), "status": r["status"],
            "embedding_model": r["embedding_model"],
            "display_name": r["display_name"], "purpose": r["purpose"],
        })
        if r["is_default"]:
            row["usage"].append(f"{tenant}: default ingestion and tenant search")
        for d in documents.values():
            if normalize_instance(d["instance"]) != tenant:
                continue
            if d["index"] == r["name"] or (not d["index"] and r["is_default"]):
                member(row["physical_index"], d["workflow_id"])["assigned"] = True

    for h in snapshot["history"]:
        physical = physical_for(h["index_name"])
        if h["status"] == "removed" and physical not in rows and live_names is not None and physical not in live_names:
            continue  # Retain SQL audit history without resurrecting deleted inventory cards.
        row = entry(h["index_name"])
        member(row["physical_index"], h["workflow_id"])["history"].append(h)

    try:
        imports = json.loads(os.environ.get("CHUNK_IMPORT_DEV_TARGETS", "{}"))
    except (ValueError, TypeError):
        imports = {}
    if not isinstance(imports, dict):
        imports = {}
    import_enabled = os.environ.get("CHUNK_IMPORT_DEPLOYMENT", "").strip().lower() == "dev"
    configured = [("Configured backend default",vector_store.default_physical_index()),
                  ("Configured physical search target",db.get_search_settings()["indexName"])]
    with db.get_connection() as conn:
        routes=[dict(r) for r in conn.execute("SELECT consumer_id,instance,physical_index,backend_url FROM search_consumer_routes")]
    try: observed_definitions=search_consumers.definitions()
    except ValueError: observed_definitions=[]
    for row in rows.values():
        row["usage"].extend(label for label,name in configured if physical_for(name)==row["physical_index"])
        row["usage"].extend("DEV search: "+r["consumer_id"] for r in routes
                            if (allowed is None or r["instance"] in allowed) and r["physical_index"]==row["physical_index"] and
                            store is not None and r["backend_url"]==store.url)
        row["usage"].extend(f"{c.environment.upper()} search (configured): {c.label}" for c in observed_definitions
                            if (allowed is None or c.instance in allowed) and c.protected_collection==row["physical_index"])
        for r in row["registrations"]:
            if import_enabled and imports.get(r["instance"]) == r["name"]:
                row["usage"].append(f"{r['instance']}: prepared-chunk DEV import target")

    # Resolve visibility before probing a requested collection. An arbitrary
    # physical name must not become an existence/settings oracle for a tenant.
    if target is not None and target not in rows and not unrestricted:
        raise HTTPException(404, "Index not found")
    if unrestricted and live_names is not None:
        for name in sorted(live_names):
            # Backend names are already physical; do not alias-map them again.
            if name not in rows:
                rows[name] = {
                    "physical_index": name, "aliases": set(), "registrations": [],
                    "usage": [], "live_state": "unknown", "live_records": None,
                    "live_error": None, "settings": None,
                }
                members[name] = {}
        for alias, physical in native_aliases.items():
            if physical in rows:
                rows[physical]["aliases"].add(alias)
    if target is not None and target not in rows:
        if discovery_error:
            raise HTTPException(503, "Backend inventory unavailable; index existence is unknown")
        raise HTTPException(404, "Index not found")

    selected = rows.values() if target is None else [rows[target]]
    for row in selected:
        name = row["physical_index"]
        has_foreign_owner = allowed is not None and bool(ownership.get(name, set()) - allowed)
        # A history row alone does not establish current exclusive ownership.
        can_read_global = unrestricted or (bool(row["registrations"]) and not has_foreign_owner)
        row["live_scope"] = "whole_collection" if can_read_global else "withheld"
        if live_names is None:
            row["live_state"] = "unavailable"
            row["live_error"] = discovery_error
        elif name not in live_names:
            row["live_state"] = "missing"
        else:
            row["live_state"] = "present"
            if can_read_global:
                try:
                    count = store.get_stats(name).get("numberOfDocuments") if unrestricted else store.scoped_record_count(name,sorted(allowed))
                    if count is None and not unrestricted:
                        row["live_scope"] = "withheld"
                    else:
                        row["live_records"] = count
                        if target is not None:
                            row["settings"] = _safe_settings(store.get_readonly_settings(name))
                except vector_store.VectorStoreError:
                    row["live_state"] = "unavailable"
                    row["live_records"] = None
                    row["settings"] = None
                    row["live_error"] = "Live collection metadata unavailable. Counts are not verified."
        row["aliases"] = sorted(row["aliases"])
        row["registrations"].sort(key=lambda r: (r["instance"], r["name"]))
        row["usage"] = sorted(set(row["usage"]))
        row["ownership"] = "registered" if row["registrations"] else "history_only" if members[name] else "unregistered"
        docs = list(members[name].values())
        for d in docs:
            # One workflow can have receipts under several aliases. Keep the
            # most recently indexed receipt, never sum duplicate cached counts.
            d["history"].sort(key=lambda h: (h["last_indexed_at"] or "", h["last_verified_at"] or "", h["index_name"]))
            latest = d["history"][-1] if d["history"] else None
            d["last_indexed_at"] = latest["last_indexed_at"] if latest else None
            d["recorded_chunks"] = latest["chunk_count_indexed"] if latest else None
            d["index_status"] = latest["status"] if latest else "no_receipt"
            d["history_aliases"] = [h["index_name"] for h in d.pop("history")]
        row["pipeline"] = {
            "documents": len(docs), "assigned_documents": sum(d["assigned"] for d in docs),
            "documents_with_receipts": sum(bool(d["history_aliases"]) for d in docs),
            "sql_chunks": sum(d["sql_chunks"] for d in docs),
            "excluded_chunks": sum(d["excluded_chunks"] for d in docs),
            "recorded_chunks": sum(d["recorded_chunks"] or 0 for d in docs),
            "stale_documents": sum(bool(d["reindex_required"]) for d in docs),
            "last_indexed_at": max((d["last_indexed_at"] for d in docs if d["last_indexed_at"]), default=None),
        }
        if target is not None:
            q = query.casefold()
            matching = sorted(
                (d for d in docs if q in f"{d['filename']} {d['display_name'] or ''} {d['workflow_id']}".casefold()),
                key=lambda d: ((d["display_name"] or d["filename"]).casefold(), d["workflow_id"]),
            )
            row["documents"] = matching[offset:offset + limit]
            row["document_total"] = len(matching)
    result = {
        "backend": vector_store.vector_store_backend(), "connection": "Configured pipeline connection",
        "checked_at": datetime.now(timezone.utc).isoformat(),
        "scope": "all_backend_collections" if unrestricted else "authorised_registry_and_history",
        "discovery_error": discovery_error,
        "scope_note": (
            "Includes unregistered collections on this connection; ownership is unresolved for those entries."
            if unrestricted else
            "Only indexes registered to your search-enabled tenants and their pipeline history are visible. "
            "Unregistered backend collections require data-unrestricted operator access."
        ),
        "usage_note": "Configured search services are shown separately below. Unregistered external chat/voice consumers remain unknown.",
    }
    if target is not None:
        return {**result, "index": rows[target]}
    return {**result, "indexes": sorted(rows.values(), key=lambda r: r["physical_index"])}
