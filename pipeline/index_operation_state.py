"""Persistent previews, recovery receipts and atomic index-registry changes."""

from contextlib import contextmanager
import json

from . import db, import_state
from .index_creation_state import stamp


@contextmanager
def transaction():
    with db.get_connection() as conn, conn:
        conn.execute("BEGIN IMMEDIATE")
        yield conn


def snapshot(instance, *, default_docs=False, conn=None):
    if conn is None:
        with db.get_connection() as connection:
            connection.execute("BEGIN")
            return snapshot(instance, default_docs=default_docs, conn=connection)
    scope, params, _ = db._normalized_instance_filter([instance], "d.instance")
    registry = [dict(r) for r in conn.execute("SELECT * FROM tenant_indexes ORDER BY id")]
    docs = [dict(r) for r in conn.execute(f"SELECT d.* FROM documents d WHERE 1=1 {scope} ORDER BY workflow_id", params)]
    history = [dict(r) for r in conn.execute("SELECT s.*, d.instance FROM document_index_status s JOIN documents d ON d.workflow_id = s.workflow_id ORDER BY s.workflow_id, s.index_name")]
    imports = [dict(r) for r in conn.execute("SELECT p.*, d.instance FROM prepared_imports p JOIN documents d ON d.workflow_id = p.workflow_id ORDER BY p.workflow_id")]
    jobs = [dict(r) for r in conn.execute(f"SELECT j.* FROM document_jobs j JOIN documents d ON d.workflow_id=j.workflow_id WHERE 1=1 {scope} ORDER BY j.id", params)]
    routes = [dict(r) for r in conn.execute("SELECT * FROM search_consumer_routes ORDER BY consumer_id")]
    tenant = conn.execute("SELECT * FROM tenants WHERE id=?", (instance,)).fetchone()
    default = next((r for r in registry if r["instance"] == instance and r["is_default"]), None)
    manifests = {}
    if default_docs:
        manifests = {d["workflow_id"]: import_state.manifest(d["workflow_id"], conn=conn)
                     for d in docs if d["index"] is None or (default and d["index"] == default["name"])}
    return {"tenant": dict(tenant) if tenant else None, "registry": registry, "documents": docs,
            "history": history, "imports": imports, "jobs": jobs, "manifests": manifests, "consumer_routes":routes}


def reserve(record):
    with transaction() as conn:
        conn.execute(f"INSERT INTO index_operations ({','.join(record)}) VALUES ({','.join('?' for _ in record)})", tuple(record.values()))
    return get(record["id"])


def get(operation_id):
    with db.get_connection() as conn:
        row = conn.execute("SELECT * FROM index_operations WHERE id=?", (operation_id,)).fetchone()
        return dict(row) if row else None


def mark(operation_id, status, *, error=None, baseline=None, impact=None):
    with transaction() as conn:
        conn.execute("""UPDATE index_operations SET status=?, error_message=?, updated_at=?,
            baseline_json=COALESCE(?,baseline_json), impact_json=COALESCE(?,impact_json)
            WHERE id=? AND status != 'completed'""",
            (status, error, stamp(), json.dumps(baseline) if baseline is not None else None,
             json.dumps(impact) if impact is not None else None, operation_id))


def recent(instance, name, limit=25):
    with db.get_connection() as conn:
        return [dict(r) for r in conn.execute("SELECT * FROM index_operations WHERE instance=? AND name=? ORDER BY created_at DESC LIMIT ?", (instance, name, limit))]


def fence(record):
    with db.get_connection() as conn:
        row = conn.execute("SELECT * FROM index_tombstones WHERE backend=? AND backend_url=? AND physical_index=?",
                           (record["backend"], record["backend_url"], record["physical_index"])).fetchone()
        return dict(row) if row else None


def begin_delete(record, validate):
    with transaction() as conn:
        validate(snapshot(record["instance"], conn=conn))
        current = conn.execute("SELECT operation_id FROM index_tombstones WHERE backend=? AND backend_url=? AND physical_index=?",
                               (record["backend"],record["backend_url"],record["physical_index"])).fetchone()
        if current and current["operation_id"] != record["id"]:
            raise db.IndexUnavailable("Another removal operation owns this collection fence")
        conn.execute("INSERT OR IGNORE INTO index_tombstones VALUES (?, ?, ?, ?, 'deleting')",
                     (record["backend"],record["backend_url"],record["physical_index"],record["id"]))
        conn.execute("UPDATE tenant_indexes SET status='deleting' WHERE instance=? AND name=?", (record["instance"],record["name"]))
        conn.execute("INSERT OR IGNORE INTO index_retired_bindings VALUES (?, ?, ?)", (record["instance"],record["name"],record["id"]))
        conn.execute("UPDATE index_operations SET status='running', updated_at=? WHERE id=?", (stamp(),record["id"]))


def commit(record, validate, *, affected_ids=(), history_names=(), desired=None):
    with transaction() as conn:
        validate(snapshot(record["instance"], default_docs=record["action"] == "set_default", conn=conn))
        if record["action"] == "edit":
            fields = {key: desired[key] for key in ("display_name", "purpose") if key in (desired or {})}
            if fields:
                conn.execute(f"UPDATE tenant_indexes SET {','.join(key+'=?' for key in fields)} WHERE instance=? AND name=?",
                             (*fields.values(),record["instance"],record["name"]))
        elif record["action"] == "set_default":
            # Includes documents whose index was NULL BEFORE promotion. SQL
            # assignments and default flags change in the same transaction.
            for workflow in affected_ids:
                conn.execute('UPDATE documents SET "index"=? WHERE workflow_id=?', (record["name"],workflow))
            conn.execute("UPDATE tenant_indexes SET is_default=0 WHERE instance=?", (record["instance"],))
            conn.execute("UPDATE tenant_indexes SET is_default=1 WHERE instance=? AND name=?", (record["instance"],record["name"]))
        else:
            conn.execute("DELETE FROM tenant_indexes WHERE instance=? AND name=?", (record["instance"],record["name"]))
            conn.execute("INSERT OR IGNORE INTO index_retired_bindings VALUES (?, ?, ?)", (record["instance"],record["name"],record["id"]))
            if record["action"] == "delete":
                for stored in history_names:
                    scope,params,_ = db._normalized_instance_filter([record["instance"]],"documents.instance")
                    conn.execute("""UPDATE document_index_status SET status='removed', chunk_count_indexed=0,
                        last_verified_at=? WHERE index_name=? AND workflow_id IN (
                        SELECT workflow_id FROM documents WHERE 1=1 """+scope+")", (stamp(),stored,*params))
                conn.execute("UPDATE index_tombstones SET status='deleted' WHERE operation_id=?", (record["id"],))
        conn.execute("""INSERT INTO audit_logs (workflow_id, document_id, action_type, entity_type, metadata, timestamp)
            VALUES ('', '', ?, 'index', ?, ?)""", ("index_"+record["action"],json.dumps({"instance":record["instance"],"name":record["name"],
            "physical_index":record["physical_index"],"actor":record.get("_executor",record["actor"]),
            "requested_by":record["actor"],"operation_id":record["id"],"affected_documents":len(affected_ids)}),stamp()))
        conn.execute("UPDATE index_operations SET status='completed', error_message=NULL, updated_at=? WHERE id=?", (stamp(),record["id"]))
    return get(record["id"])
