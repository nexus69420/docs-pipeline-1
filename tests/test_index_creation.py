"""Creation must never adopt existing data or publish an unverified registry row."""

from concurrent.futures import ThreadPoolExecutor
import json
import subprocess
import sys
from threading import Event
from uuid import uuid4

import pytest

from pipeline import index_creation_state as state, vector_store
from pipeline.auth import deps
from pipeline.services import index_creation as creation
from tests.helpers import http_status, master_admin, member, seed_document


class Creator:
    url = "http://user:private-password@qdrant.invalid:6333"

    def __init__(self):
        self.collections = {"sentinel": {"token": None, "count": 7}}
        self.aliases = {}
        self.creates = []
        self.ensures = []
        self.fail = None
        self.entered = self.release = None

    def list_index_aliases(self):
        return self.aliases

    def index_exists(self, name):
        if self.fail == "unavailable":
            self.fail = None
            raise vector_store.VectorStoreError("private-password")
        return name in self.collections

    def create_owned_index(self, name, token, *, on_disk_payload):
        assert name not in self.collections
        self.creates.append((name, token, on_disk_payload))
        if self.entered:
            self.entered.set()
            assert self.release.wait(5)
        self.collections[name] = {"token": token, "count": 0}
        if self.fail == "lost_response":
            self.fail = None
            raise vector_store.VectorStoreError("Response lost after creation")

    def index_creation_token(self, name):
        return self.collections[name]["token"]

    def get_stats(self, name):
        return {"numberOfDocuments": self.collections[name]["count"]}

    def ensure_owned_index(self, name, token, **kwargs):
        assert self.index_creation_token(name) == token
        self.ensures.append(name)
        if self.fail == "schema":
            self.fail = None
            raise vector_store.VectorStoreError("Payload index verification failed")


@pytest.fixture
def setup(db_connection, monkeypatch):
    db = db_connection
    monkeypatch.setenv("VECTOR_STORE_BACKEND", "qdrant")
    monkeypatch.setenv("QDRANT_INDEX_MAP", "")
    monkeypatch.setenv("QDRANT_INDEX_SUFFIX", "")
    db.create_tenant("a", display_name="Tenant A")
    db.create_tenant("b", display_name="Tenant B")
    db.create_index_row("a", "default", "sentinel", is_default=True)
    store = Creator()
    monkeypatch.setattr(vector_store, "get_vector_store", lambda: store)
    return db, store, member("a", "admin")


def payload(**changes):
    return creation.CreateIndex(**{
        "instance": "a", "name": "testing", "display_name": "Retrieval tests",
        "purpose": "Disposable experiments", "request_key": str(uuid4()), **changes,
    })


def test_create_registers_verified_empty_collection_without_touching_defaults(setup):
    db, store, user = setup
    seed_document(db, "existing", instance="a", chunks=["Keep this"])
    old_default = db.get_default_index("a")
    result = creation.create(payload(), user)
    row = db.get_index("a", "testing")
    assert result["status"] == "completed"
    assert row["marqo_index"] == result["physical_index"]
    assert row["creation_id"] == result["id"]
    assert row["display_name"] == "Retrieval tests" and row["purpose"] == "Disposable experiments"
    assert not row["is_default"]
    assert db.get_default_index("a") == old_default
    assert db.get_document("existing")["index"] is None
    assert db.get_chunks("existing")[0]["original_text"] == "Keep this"
    assert store.collections["sentinel"] == {"token": None, "count": 7}
    assert "private-password" not in json.dumps(result)
    with db.get_connection() as conn:
        audit = conn.execute("SELECT metadata FROM audit_logs WHERE action_type = 'index_create'").fetchall()
    assert len(audit) == 1
    assert json.loads(audit[0]["metadata"])["actor"] == user.user_id


def test_first_additional_index_does_not_implicitly_change_default(setup):
    db, store, user = setup
    result = creation.create(payload(instance="b"), member("b", "content_curator"))
    assert result["status"] == "completed"
    assert db.get_default_index("b") is None


def test_same_request_is_idempotent_and_changed_inputs_are_rejected(setup):
    db, store, user = setup
    request = payload()
    first = creation.create(request, user)
    assert creation.create(request, user) == first
    assert len(store.creates) == 1
    changed = request.model_copy(update={"purpose": "Different intent"})
    assert http_status(lambda: creation.create(changed, user)) == 409
    assert http_status(lambda: creation.create(payload(), user)) == 409
    assert len(store.creates) == 1


@pytest.mark.parametrize("fault", ["unavailable", "lost_response", "schema"])
def test_backend_failures_recover_the_same_saved_collection(setup, fault):
    db, store, user = setup
    request = payload()
    store.fail = fault
    first = creation.create(request, user)
    assert first["status"] == "needs_retry"
    assert db.get_index("a", "testing") is None
    assert creation.recent(user)[0]["id"] == first["id"]
    recovered = creation.resume(first["id"], user)
    assert recovered["status"] == "completed"
    assert recovered["id"] == first["id"] and recovered["physical_index"] == first["physical_index"]
    assert len(store.creates) == 1
    assert creation.create(request, user)["id"] == first["id"]


@pytest.mark.parametrize("committed", [False, True])
def test_registration_failure_and_lost_success_response_are_recoverable(setup, monkeypatch, committed):
    db, store, user = setup
    register = state.register
    def fail(record):
        if committed:
            register(record)
        raise RuntimeError("Injected SQL / response failure")
    monkeypatch.setattr(state, "register", fail)
    result = creation.create(payload(), user)
    assert result["status"] == ("completed" if committed else "needs_retry")
    monkeypatch.setattr(state, "register", register)
    assert creation.resume(result["id"], user)["status"] == "completed"
    assert len(store.creates) == 1
    with db.get_connection() as conn:
        assert conn.execute("SELECT COUNT(*) FROM audit_logs WHERE action_type = 'index_create'").fetchone()[0] == 1


@pytest.mark.parametrize("drift", ["backend", "connection", "model", "mapping", "embedding_url"])
def test_retry_refuses_configuration_drift(setup, monkeypatch, drift):
    db, store, user = setup
    store.fail = "unavailable"
    result = creation.create(payload(), user)
    if drift == "backend": monkeypatch.setenv("VECTOR_STORE_BACKEND", "marqo")
    if drift == "connection": store.url = "http://different.invalid:6333"
    if drift == "model": monkeypatch.setenv("EMBEDDING_MODEL", "different-model")
    if drift == "embedding_url": monkeypatch.setenv("EMBEDDING_URL", "http://different-embedding.invalid")
    if drift == "mapping": monkeypatch.setenv("QDRANT_INDEX_MAP", f"{result['physical_index']}=sentinel")
    assert creation.resume(result["id"], user)["status"] == "blocked"
    assert not store.creates and not store.ensures
    assert db.get_index("a", "testing") is None


@pytest.mark.parametrize("conflict", ["foreign", "alias", "nonempty", "registry", "registered_alias"])
def test_existing_targets_are_not_adopted_or_modified(setup, conflict):
    db, store, user = setup
    store.fail = "unavailable"
    result = creation.create(payload(), user)
    name, token = result["physical_index"], result["id"]
    if conflict == "foreign": store.collections[name] = {"token": "someone-else", "count": 0}
    if conflict == "alias": store.aliases[name] = "sentinel"
    if conflict == "nonempty": store.collections[name] = {"token": token, "count": 1}
    if conflict == "registry": db.create_index_row("b", "other", name)
    if conflict == "registered_alias":
        store.aliases["other-alias"] = name
        db.create_index_row("b", "other", "other-alias")
    before = json.dumps(store.collections, sort_keys=True)
    assert creation.resume(token, user)["status"] == "blocked"
    assert json.dumps(store.collections, sort_keys=True) == before
    assert not store.creates and not store.ensures


def test_registration_conflict_after_backend_creation_is_not_overwritten(setup, monkeypatch):
    db, store, user = setup
    ensure = store.ensure_owned_index
    def race(name, token, **kwargs):
        ensure(name, token, **kwargs)
        db.create_index_row("a", "testing", "some-other-target")
    monkeypatch.setattr(store, "ensure_owned_index", race)
    result = creation.create(payload(), user)
    assert result["status"] == "blocked"
    assert db.get_index("a", "testing")["marqo_index"] == "some-other-target"
    assert len(store.creates) == 1


def test_tenant_suspended_during_creation_cannot_publish_registration(setup, monkeypatch):
    db, store, user = setup
    ensure = store.ensure_owned_index
    def race(name, token, **kwargs):
        ensure(name, token, **kwargs)
        db.set_tenant_status("a", "suspended")
    monkeypatch.setattr(store, "ensure_owned_index", race)
    assert creation.create(payload(), user)["status"] == "blocked"
    assert db.get_index("a", "testing") is None


def test_concurrent_replays_and_names_do_not_create_twice(setup):
    db, store, user = setup
    store.entered, store.release = Event(), Event()
    request = payload()
    with ThreadPoolExecutor(max_workers=2) as pool:
        first = pool.submit(creation.create, request, user)
        assert store.entered.wait(5)
        try:
            assert http_status(lambda: creation.create(request, user)) == 409
            assert http_status(lambda: creation.create(payload(), user)) == 409
        finally:
            store.release.set()
        assert first.result(timeout=5)["status"] == "completed"
    assert len(store.creates) == 1


def test_process_crash_releases_creation_lock_for_recovery(setup):
    db, store, user = setup
    store.fail = "unavailable"
    receipt = creation.create(payload(), user)
    code = "import os,sys; from pipeline.index_creation_state import operation_lock\nwith operation_lock(sys.argv[1]): os._exit(17)"
    child = subprocess.run([sys.executable, "-c", code, receipt["id"]], timeout=10, capture_output=True)
    assert child.returncode == 17, child.stderr.decode()
    assert creation.resume(receipt["id"], user)["status"] == "completed"
    assert len(store.creates) == 1


def test_access_is_per_tenant_and_suspended_tenants_cannot_create(setup):
    db, store, user = setup
    mixed = member({"a": ["viewer"], "b": ["content_curator"]})
    assert creation.options(mixed)["tenants"] == [{"instance": "b", "display_name": "Tenant B"}]
    assert http_status(lambda: creation.create(payload(), mixed)) == 403
    assert http_status(lambda: creation.create(payload(instance="b"), user)) == 404
    assert http_status(lambda: creation.create(payload(), master_admin())) == 403
    db.set_tenant_status("a", "suspended")
    assert creation.options(user)["tenants"] == []
    assert http_status(lambda: creation.create(payload(), user)) == 409
    assert not store.creates


def test_foreign_receipts_are_hidden_and_revoked_roles_cannot_retry(setup):
    db, store, user = setup
    result = creation.create(payload(), user)
    assert http_status(lambda: creation.visible(result["id"], member("b", "admin"))) == 404
    assert http_status(lambda: creation.resume(result["id"], member("a", "viewer"))) == 403
    assert creation.recent(member("b", "admin")) == []


def test_http_validation_permissions_and_receipts(setup, test_client, monkeypatch):
    db, store, user = setup
    monkeypatch.setenv("AUTH_DISABLED", "false")
    users = {"admin": user, "curator": member("a", "content_curator"),
             "viewer": member("a", "viewer"), "root": master_admin()}
    monkeypatch.setattr(deps, "decode_and_validate_token", lambda token, config: users[token])
    assert test_client.get("/indexes/create-options").status_code == 401
    request = payload().model_dump(mode="json")
    for role in ["viewer", "root"]:
        test_client.headers["Authorization"] = f"Bearer {role}"
        assert test_client.get("/indexes/create-options").status_code == 403
        assert test_client.post("/indexes", json=request).status_code == 403
    test_client.headers["Authorization"] = "Bearer curator"
    assert test_client.get("/indexes/create-options").json()["tenants"][0]["instance"] == "a"
    for changes in [{"name": "../escape"}, {"instance": "   "}, {"request_key": "invalid"}, {"on_disk_payload": "false"},
                    {"embedding_model": "unapproved"}, {"backend_url": "http://elsewhere"}, {"purpose": "x" * 1001}]:
        assert test_client.post("/indexes", json={**request, **changes}).status_code == 422
    assert not store.creates
    result = test_client.post("/indexes", json=request)
    assert result.status_code == 201 and result.json()["status"] == "completed"
    assert test_client.post("/indexes", json=request).json()["id"] == result.json()["id"]
    assert test_client.get("/indexes/creations").json()[0]["id"] == result.json()["id"]
    assert test_client.get(f"/indexes/creations/{result.json()['id']}").json()["status"] == "completed"
    assert "private-password" not in result.text


def test_uncertain_backend_creation_is_202_not_false_success(setup, test_client):
    db, store, user = setup
    store.fail = "lost_response"
    result = test_client.post("/indexes", json=payload().model_dump(mode="json"))
    assert result.status_code == 202
    assert result.json()["status"] == "needs_retry"
    assert db.get_index("a", "testing") is None


def test_legacy_backend_is_not_silently_used(setup, monkeypatch):
    db, store, user = setup
    monkeypatch.setenv("VECTOR_STORE_BACKEND", "marqo")
    assert creation.options(user)["enabled"] is False
    assert http_status(lambda: creation.create(payload(), user)) == 409
    assert not store.creates


def test_retired_name_cannot_publish_a_previously_reserved_creation(setup):
    db,store,user=setup
    store.fail="lost_response"
    request=payload()
    saved=creation.create(request,user)
    assert saved["status"]=="needs_retry"
    with db.get_connection() as c,c:
        c.execute("INSERT INTO index_retired_bindings VALUES ('a','testing','other-operation')")
    assert creation.resume(saved["id"],user)["status"]=="blocked"
    assert db.get_index("a","testing") is None
    assert http_status(lambda:creation.create(payload(),user))==409
