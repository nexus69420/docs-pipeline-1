"""Durable index-creation receipts. No backend calls inside SQL transactions."""

from contextlib import contextmanager
from datetime import datetime, timezone
import fcntl
import hashlib
import json
from pathlib import Path
import sqlite3

from . import db


class CreationBusy(ValueError):
    pass


def stamp():
    return datetime.now(timezone.utc).isoformat()


@contextmanager
def operation_lock(operation_id):
    directory = Path(db.DB_PATH).parent / f".{Path(db.DB_PATH).name}-index-locks"
    directory.mkdir(mode=0o700, parents=True, exist_ok=True)
    path = directory / hashlib.sha256(operation_id.encode()).hexdigest()
    with path.open("a") as handle:
        try:
            fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as exc:
            raise CreationBusy("This creation request is already running") from exc
        try:
            yield
        finally:
            fcntl.flock(handle, fcntl.LOCK_UN)


def get(operation_id):
    with db.get_connection() as conn:
        row = conn.execute("SELECT c.*, t.status AS registration_status FROM index_creations c LEFT JOIN tenant_indexes t ON t.creation_id=c.id WHERE c.id = ?", (operation_id,)).fetchone()
        return dict(row) if row else None


def for_key(instance, request_key):
    with db.get_connection() as conn:
        row = conn.execute("SELECT * FROM index_creations WHERE instance = ? AND request_key = ?", (instance, request_key)).fetchone()
        return dict(row) if row else None


def recent(instances):
    if not instances:
        return []
    with db.get_connection() as conn:
        rows = conn.execute(
            f"SELECT c.*, t.status AS registration_status FROM index_creations c LEFT JOIN tenant_indexes t ON t.creation_id=c.id WHERE c.instance IN ({','.join('?' for _ in instances)}) ORDER BY c.created_at DESC, c.id DESC LIMIT 50",
            instances,
        ).fetchall()
        return [dict(row) for row in rows]


def reserve(record):
    """Reserve a tenant/name once; a lost response can use the same request key."""
    with db.get_connection() as conn, conn:
        conn.execute("BEGIN IMMEDIATE")
        db._assert_binding_available(conn, record["instance"], record["name"])
        if conn.execute("SELECT 1 FROM tenant_indexes WHERE instance = ? AND name = ?", (record["instance"], record["name"])).fetchone():
            raise ValueError("An index with this name is already registered")
        try:
            conn.execute(
                f"INSERT INTO index_creations ({','.join(record)}) VALUES ({','.join('?' for _ in record)})",
                tuple(record.values()),
            )
        except sqlite3.IntegrityError as exc:
            raise ValueError("This name or request is already reserved; check recent creation requests") from exc
    return get(record["id"])


def set_status(operation_id, status, error=None):
    with db.get_connection() as conn, conn:
        conn.execute("UPDATE index_creations SET status = ?, error_message = ?, updated_at = ? WHERE id = ? AND status != 'completed'",
                     (status, error, stamp(), operation_id))


def register(record):
    """Commit registration, success receipt and audit entry atomically.

    No default flip and no reassignment of existing documents, even when this
    tenant has no other registered index. Defaults are a separate explicit flow.
    """
    now = stamp()
    with db.get_connection() as conn, conn:
        conn.execute("BEGIN IMMEDIATE")
        tenant = conn.execute("SELECT status FROM tenants WHERE id = ?", (record["instance"],)).fetchone()
        if not tenant or tenant["status"] != "active":
            raise ValueError("Tenant is no longer active; registration was not published")
        db._assert_binding_available(conn, record["instance"], record["name"])
        existing = conn.execute("SELECT * FROM tenant_indexes WHERE instance = ? AND name = ?", (record["instance"], record["name"])).fetchone()
        if existing:
            if existing["creation_id"] != record["id"] or existing["marqo_index"] != record["physical_index"]:
                raise ValueError("The registration changed during creation; operator review is required")
        else:
            try:
                cursor = conn.execute("""INSERT INTO tenant_indexes
                    (instance, name, marqo_index, embedding_model, is_default, status, created_at, display_name, purpose, creation_id)
                    VALUES (?, ?, ?, ?, 0, 'active', ?, ?, ?, ?)""",
                    (record["instance"], record["name"], record["physical_index"],
                     json.loads(record["profile_json"])["model"], now,
                     record["display_name"], record["purpose"], record["id"]))
            except sqlite3.IntegrityError as exc:
                raise ValueError("This physical target is already registered; operator review is required") from exc
            conn.execute("""INSERT INTO audit_logs
                (workflow_id, document_id, action_type, entity_type, entity_id, metadata, timestamp)
                VALUES ('', '', 'index_create', 'index', ?, ?, ?)""",
                (cursor.lastrowid, json.dumps({"instance": record["instance"], "name": record["name"],
                    "creation_id": record["id"], "physical_index": record["physical_index"], "actor": record["requested_by"]}), now))
        conn.execute("UPDATE index_creations SET status = 'completed', error_message = NULL, updated_at = ? WHERE id = ?", (now, record["id"]))
    return get(record["id"])
