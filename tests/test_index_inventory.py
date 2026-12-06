"""Inventory truthfulness, alias deduplication, isolation and read-only contracts."""

import json

import pytest

from pipeline import vector_store
from pipeline.auth import deps
from pipeline.auth.models import local_bypass_user
from pipeline.services.index_inventory import read_inventory
from tests.helpers import http_status, master_admin, member, seed_document


class ReadOnlyStore:
    """Any unexpected adapter operation fails, including every write method."""

    def __init__(self):
        self.names = {"final", "empty", "unregistered", "foreign"}
        self.aliases = {}
        self.reads = []
        self.down = False
        self.metadata_down = False
        self.untracked_records = False

    def list_indexes(self):
        if self.down:
            raise vector_store.VectorStoreError("secret://user:password@internal")
        return [{"indexName": name} for name in self.names]

    def list_index_aliases(self):
        return self.aliases

    def get_stats(self, name):
        self.reads.append(("stats", name))
        if self.metadata_down:
            raise vector_store.VectorStoreError("credential=do-not-return")
        return {"numberOfDocuments": 0 if name == "empty" else 123}

    def get_readonly_settings(self, name):
        self.reads.append(("settings", name))
        return {"type": "structured", "dense": {"size": 4, "distance": "Cosine"},
                "api_key": "do-not-return", "allFields": [{"name": "instance"}, {"name": "text"}]}

    def scoped_record_count(self,name,instances):
        self.reads.append(("scope",name))
        if self.metadata_down:
            raise vector_store.VectorStoreError("credential=do-not-return")
        return None if self.untracked_records else 0 if name=="empty" else 123


@pytest.fixture
def inventory(db_connection, monkeypatch):
    db = db_connection
    monkeypatch.setenv("VECTOR_STORE_BACKEND", "qdrant")
    monkeypatch.setenv("QDRANT_INDEX_NAME", "seeded-default")
    monkeypatch.setenv("QDRANT_INDEX_SUFFIX", "")
    monkeypatch.setenv("QDRANT_INDEX_MAP", "old-a=final,old-b=final")
    monkeypatch.setenv("CHUNK_IMPORT_DEPLOYMENT", "dev")
    monkeypatch.setenv("CHUNK_IMPORT_DEV_TARGETS", '{"tenant-a":"vet"}')
    db.create_index_row("tenant-a", "vet", "old-a", is_default=True)
    db.create_index_row("tenant-a", "other", "old-b")
    db.create_index_row("tenant-a", "empty", "empty")
    db.create_index_row("tenant-b", "vet", "foreign", is_default=True)
    seed_document(db, "one", instance="tenant-a", filename="Water.pdf", chunks=["water", "milk"])
    seed_document(db, "two", instance="tenant-a", filename="Milk.pdf", index="other", chunks=["milk"])
    seed_document(db, "secret", instance="tenant-b", filename="SECRET.pdf", chunks=["secret"])
    for alias, count, date in [("old-a", 10, "2026-11-01"), ("old-b", 2, "2026-12-01")]:
        db.upsert_document_index_status("one", alias, chunk_count_indexed=count, last_indexed_at=date, status="indexed")
    store = ReadOnlyStore()
    monkeypatch.setattr(vector_store, "get_vector_store", lambda: store)
    return db, store, member("tenant-a", "admin")


def test_aliases_and_assignments_are_deduplicated(inventory):
    db, store, user = inventory
    data = read_inventory(user)
    assert [r["physical_index"] for r in data["indexes"]] == ["empty", "final"]
    final = data["indexes"][1]
    assert final["aliases"] == ["old-a", "old-b"]
    assert final["pipeline"] == {
        "documents": 2, "assigned_documents": 2, "documents_with_receipts": 1,
        "sql_chunks": 3, "excluded_chunks": 0, "recorded_chunks": 2,
        "stale_documents": 0, "last_indexed_at": "2026-12-01",
    }
    assert final["live_records"] == 123
    assert "prepared-chunk DEV import target" in " ".join(final["usage"])
    assert data["indexes"][0]["pipeline"]["documents"] == 0
    assert data["indexes"][0]["live_records"] == 0
    assert "SECRET" not in json.dumps(data)
    assert "foreign" not in json.dumps(data)
    assert "unregistered" not in [r["physical_index"] for r in data["indexes"]]
    assert sorted(store.reads) == [("scope", "empty"), ("scope", "final")]


def test_detail_pagination_filter_and_credential_projection(inventory):
    db, store, user = inventory
    detail = read_inventory(user, target="final", limit=1)["index"]
    assert detail["document_total"] == 2
    assert detail["documents"][0]["filename"] == "Milk.pdf"
    assert detail["settings"]["dense"]["size"] == 4
    assert "do-not-return" not in json.dumps(detail)
    second = read_inventory(user, target="final", limit=1, offset=1)["index"]
    assert second["documents"][0]["filename"] == "Water.pdf"
    assert second["documents"][0]["recorded_chunks"] == 2
    filtered = read_inventory(user, target="final", query="WATER")["index"]
    assert filtered["document_total"] == 1
    assert filtered["pipeline"]["documents"] == 2
    assert read_inventory(user, target="final", query="' OR 1=1 --")["index"]["document_total"] == 0


def test_global_configured_usage_is_visible_without_revealing_other_targets(inventory,monkeypatch):
    db,store,user=inventory
    monkeypatch.setenv("QDRANT_INDEX_NAME","final")
    db.update_search_settings({"indexName":"old-a"})
    row=read_inventory(user,target="final")["index"]
    assert "Configured backend default" in row["usage"] and "Configured physical search target" in row["usage"]


def test_history_only_is_not_current_ownership(inventory):
    db, store, user = inventory
    db.upsert_document_index_status("one", "unregistered", chunk_count_indexed=4)
    detail = read_inventory(user, target="unregistered")["index"]
    assert detail["ownership"] == "history_only"
    assert detail["live_state"] == "present"
    assert detail["live_records"] is None and detail["settings"] is None
    assert detail["documents"][0]["assigned"] is False
    assert store.reads == []


def test_untracked_or_unstamped_backend_content_withholds_whole_metadata(inventory):
    db,store,user=inventory
    store.untracked_records=True
    row=read_inventory(user,target="final")["index"]
    assert row["live_scope"]=="withheld" and row["live_records"] is None and row["settings"] is None
    assert store.reads==[("scope","final")]


def test_shared_collection_does_not_leak_global_totals_or_ownership(inventory, monkeypatch):
    db, store, user = inventory
    monkeypatch.setenv("QDRANT_INDEX_MAP", "old-a=final,old-b=final,foreign=final")
    detail = read_inventory(user, target="final")["index"]
    assert detail["live_scope"] == "withheld"
    assert detail["live_records"] is None and detail["settings"] is None
    assert detail["pipeline"]["documents"] == 2
    assert "tenant-b" not in json.dumps(detail)
    assert "foreign" not in json.dumps(detail)
    assert store.reads == []


def test_foreign_historical_owner_also_blocks_global_totals(inventory):
    db, store, user = inventory
    db.upsert_document_index_status("secret", "old-a", chunk_count_indexed=999)
    assert read_inventory(user, target="final")["index"]["live_records"] is None
    assert store.reads == []


def test_native_alias_and_configured_alias_resolve_once(inventory, monkeypatch):
    db, store, user = inventory
    monkeypatch.setenv("QDRANT_INDEX_MAP", "old-a=native,old-b=final")
    store.aliases = {"native": "final", "private-alias": "final"}
    data = read_inventory(user)
    final = next(r for r in data["indexes"] if r["physical_index"] == "final")
    assert final["pipeline"]["documents"] == 2
    assert final["live_state"] == "present"
    assert "private-alias" not in json.dumps(data)
    assert all(name != "native" for _, name in store.reads)


def test_unrestricted_operator_can_discover_backend_only_and_empty_indexes(inventory):
    db, store, user = inventory
    result = read_inventory(local_bypass_user())
    orphan = next(r for r in result["indexes"] if r["physical_index"] == "unregistered")
    assert result["scope"] == "all_backend_collections"
    assert orphan["ownership"] == "unregistered"
    assert orphan["pipeline"]["documents"] == 0
    assert orphan["live_records"] == 123
    assert read_inventory(local_bypass_user(), target="unregistered")["index"]["settings"]


@pytest.mark.parametrize("target", ["foreign", "unregistered", "does-not-exist", "old-a"])
def test_detail_404_hides_unowned_or_noncanonical_names(inventory, target):
    db, store, user = inventory
    assert http_status(lambda: read_inventory(user, target=target)) == 404
    assert store.reads == []


def test_backend_failure_is_unknown_not_missing_and_never_returns_credentials(inventory):
    db, store, user = inventory
    store.down = True
    data = read_inventory(user)
    assert data["discovery_error"]
    assert all(r["live_state"] == "unavailable" and r["live_records"] is None for r in data["indexes"])
    assert "password" not in json.dumps(data)
    assert http_status(lambda: read_inventory(local_bypass_user(), target="unknown")) == 503


def test_missing_and_metadata_failure_are_separate(inventory):
    db, store, user = inventory
    store.names.remove("empty")
    assert read_inventory(user, target="empty")["index"]["live_state"] == "missing"
    assert store.reads == []
    store.metadata_down = True
    row = read_inventory(user, target="final")["index"]
    assert row["live_state"] == "unavailable" and row["live_records"] is None
    assert "do-not-return" not in json.dumps(row)


def test_disabled_demo_and_excluded_records_are_explicitly_counted(inventory):
    db, store, user = inventory
    with db.get_connection() as conn:
        conn.execute("UPDATE documents SET is_disabled=1, is_demo=1, reindex_required=1 WHERE workflow_id='one'")
        conn.execute("UPDATE chunks SET is_excluded=1 WHERE workflow_id='one' AND chunk_number=1")
        conn.commit()
    row = read_inventory(user, target="final")["index"]
    assert row["pipeline"]["stale_documents"] == 1
    assert row["pipeline"]["excluded_chunks"] == 1
    doc = next(d for d in row["documents"] if d["workflow_id"] == "one")
    assert doc["is_disabled"] == doc["is_demo"] == 1


def test_permission_is_per_tenant_not_flat_union(inventory):
    db, store, user = inventory
    mixed = member({"tenant-a": ["uploader"], "tenant-b": ["admin"]})
    result = read_inventory(mixed)
    assert [r["physical_index"] for r in result["indexes"]] == ["foreign"]
    assert "old-a" not in json.dumps(result)
    assert read_inventory(master_admin())["indexes"] == []


def test_reads_leave_all_sql_tables_identical(inventory):
    db, store, user = inventory
    def dump():
        with db.get_connection() as conn:
            return list(conn.iterdump())
    before = dump()
    read_inventory(user)
    read_inventory(user, target="final")
    read_inventory(local_bypass_user())
    assert dump() == before


def test_http_auth_validation_and_scope(inventory, test_client, monkeypatch):
    db, store, user = inventory
    monkeypatch.setenv("AUTH_DISABLED", "false")
    assert test_client.get("/indexes").status_code == 401
    assert test_client.get("/indexes/detail", params={"name": "final"}).status_code == 401
    users = {"root": master_admin(), "member": user}
    monkeypatch.setattr(deps, "decode_and_validate_token", lambda token, config: users[token])
    test_client.headers["Authorization"] = "Bearer root"
    assert test_client.get("/indexes").status_code == 403
    test_client.headers["Authorization"] = "Bearer member"
    assert test_client.get("/indexes").status_code == 200
    assert test_client.get("/indexes/detail", params={"name": "foreign"}).status_code == 404
    for params in [{"name": ""}, {"name": "final", "offset": -1}, {"name": "final", "limit": 101}]:
        assert test_client.get("/indexes/detail", params=params).status_code == 422
    assert test_client.get("/indexes/detail", params={"name": "final", "q": "water"}).json()["index"]["document_total"] == 1


def test_search_target_drift_is_rejected_before_retrieval(inventory, test_client, monkeypatch):
    from unittest.mock import Mock
    from pipeline.services import indexes, search

    db, store, user = inventory
    monkeypatch.setenv("AUTH_DISABLED", "false")
    monkeypatch.setattr(deps, "decode_and_validate_token", lambda token, config: user)
    test_client.headers["Authorization"] = "Bearer member"
    run = Mock(return_value={"hits": []})
    monkeypatch.setattr(search, "run_search", run)
    monkeypatch.setattr(indexes, "marqo_instance_filter", lambda *args: None)
    monkeypatch.setattr(vector_store, "index_has_instance_field", lambda *args: True)
    payload = {"instance": "tenant-a", "index": "vet", "query": "water", "expected_physical_index": "final"}
    assert test_client.post("/marqo/search", json=payload).status_code == 200
    run.assert_called_once()
    run.reset_mock()
    monkeypatch.setenv("QDRANT_INDEX_MAP", "old-a=replacement,old-b=final")
    assert test_client.post("/marqo/search", json=payload).status_code == 409
    run.assert_not_called()
    store.aliases["replacement"] = "final"
    assert test_client.post("/marqo/search", json=payload).status_code == 200
    assert run.call_args.kwargs["index_name"] == "final"
    run.reset_mock()
    # A formerly physical name can itself become an alias after deletion.
    monkeypatch.setenv("QDRANT_INDEX_MAP", "old-a=final,old-b=final")
    store.aliases={"final":"foreign"}
    assert test_client.post("/marqo/search",json=payload).status_code==409
    run.assert_not_called()
    payload["expected_physical_index"] = {"invalid": True}
    assert test_client.post("/marqo/search", json=payload).status_code == 400
    run.assert_not_called()
