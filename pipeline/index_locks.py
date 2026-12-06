"""Collection fences shared by API and workers on the SQLite volume.

Policy stays outside adapters. Qdrant writers take the same POSIX lock as
management operations and reject durable deletion fences before any write.
"""

from contextlib import contextmanager
from contextlib import ExitStack
import fcntl
import hashlib
from pathlib import Path

from . import db, vector_store


@contextmanager
def collection_lock(backend, url, physical, *, shared=False):
    directory = Path(db.DB_PATH).parent / f".{Path(db.DB_PATH).name}-collection-locks"
    directory.mkdir(mode=0o700, parents=True, exist_ok=True)
    key = hashlib.sha256(f"{backend}\n{url}\n{physical}".encode()).hexdigest()
    with (directory / key).open("a") as handle:
        try:
            fcntl.flock(handle, (fcntl.LOCK_SH if shared else fcntl.LOCK_EX) | fcntl.LOCK_NB)
        except BlockingIOError as exc:
            raise db.IndexUnavailable("An index operation is in progress; retry after it finishes") from exc
        try:
            yield
        finally:
            fcntl.flock(handle, fcntl.LOCK_UN)


def assert_writable(backend, url, physical):
    with db.get_connection() as conn:
        fence = conn.execute("SELECT 1 FROM index_tombstones WHERE backend = ? AND backend_url = ? AND physical_index = ?",
                             (backend, url, physical)).fetchone()
    if fence:
        raise db.IndexUnavailable("This collection is retired or awaiting deletion recovery; it cannot be written or recreated")


class GuardedStore:
    def __init__(self, store):
        self._store = store

    def __getattr__(self, name):
        function = getattr(self._store, name)
        positions = {"create_index": 0, "add_documents": 0, "update_documents": 0, "set_query_enabled": 0,
                     "delete_document": 1, "delete_chunk": 2}
        if name not in positions:
            return function

        def write(*args, **kwargs):
            backend = vector_store.vector_store_backend()
            position = positions[name]
            raw = args[position] if len(args) > position else kwargs.get("index", kwargs.get("index_name"))
            physical = vector_store.resolve_backend_index(raw) or raw
            aliases = self._store.list_index_aliases()
            physical = aliases.get(physical, physical)
            with ExitStack() as locks:
                for target in sorted({raw,physical}):
                    locks.enter_context(collection_lock(backend,self._store.url,target,shared=True))
                # Document disable/purge also visits historical receipts. A
                # verified absent retired collection needs no further purge;
                # do not make those document controls unusable after removal.
                if name in {"delete_document", "delete_chunk"} and raw == physical:
                    with db.get_connection() as conn:
                        retired = conn.execute(
                            "SELECT status FROM index_tombstones WHERE backend=? AND backend_url=? AND physical_index=?",
                            (backend,self._store.url,physical)).fetchone()
                    if retired and retired["status"] == "deleted" and not self._store.index_exists(physical):
                        return {"deleted": 0}
                for target in sorted({raw,physical}):
                    assert_writable(backend,self._store.url,target)
                return function(*args, **kwargs)
        return write


def guard_store(store):
    return GuardedStore(store) if vector_store.vector_store_backend() == "qdrant" and not isinstance(store, GuardedStore) else store
