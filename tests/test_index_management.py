"""Lifecycle safety: exact previews, default coverage, recovery and write fences."""

from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from copy import deepcopy
from datetime import datetime,timezone,timedelta
from dataclasses import replace
import json
from threading import Event

import pytest

from pipeline import db, index_locks, index_operation_state as state, vector_store
from pipeline.auth import deps
from pipeline.ingestion_records import prepare_ingestion_records
from pipeline.services import index_management as management
from tests.helpers import http_status, master_admin, member, seed_document


class Store:
    url = "http://user:do-not-leak@qdrant.invalid:6333"

    def __init__(self):
        self.collections = {name:{"token":token,"records":{},"config":{"params":{"on_disk_payload":True}}}
                            for name,token in [("source","source-owner"),("target","target-owner"),("global",None)]}
        self.aliases = {}
        self.fail = None
        self.deleted = []
        self.updated = []
        self.entered = self.release = None

    def list_index_aliases(self): return dict(self.aliases)
    def index_exists(self,name):
        if self.fail == "unavailable": raise vector_store.VectorStoreError("do-not-leak")
        return name in self.collections
    def list_indexes(self): return [{"indexName":name} for name in self.collections]
    def index_creation_token(self,name): return self.collections[name]["token"]
    def inspect_collection(self,name,instance):
        c = self.collections[name]
        records = list(c["records"].values())
        workflows = {}
        for r in records:
            if r.get("instance") == instance:
                workflows[r.get("workflow_id","")] = workflows.get(r.get("workflow_id",""),0)+1
        return {"config":deepcopy(c["config"]),"records":len(records),
                "own_records":sum(r.get("instance")==instance for r in records),"workflows":workflows,
                "payload_hash":management.digest(c["records"])}
    def get_documents(self,name,ids): return [deepcopy(self.collections[name]["records"][key]) for key in ids if key in self.collections[name]["records"]]
    def describe_index(self,name): return vector_store.IndexSchemaReport(exists=True,tensor_fields={"text_for_embedding"})
    def get_stats(self,name): return {"numberOfDocuments":len(self.collections[name]["records"])}
    def get_readonly_settings(self,name): return {"on_disk_payload":self.collections[name]["config"]["params"]["on_disk_payload"],"allFields":[]}
    def update_owned_storage(self,name,token,on_disk_payload):
        assert self.index_creation_token(name)==token
        self.collections[name]["config"]["params"]["on_disk_payload"] = on_disk_payload
        self.updated.append(name)
        if self.fail == "storage_reply":
            self.fail=None
            raise vector_store.VectorStoreError("Response lost")
    def delete_owned_index(self,name,token):
        assert self.index_creation_token(name)==token
        if self.entered:
            self.entered.set(); assert self.release.wait(5)
        if self.fail == "delete_before":
            self.fail=None
            raise vector_store.VectorStoreError("Connection failed")
        del self.collections[name]
        self.deleted.append(name)
        if self.fail == "delete_after":
            self.fail=None
            raise vector_store.VectorStoreError("Response lost")
    def add_documents(self,name,records,**kwargs):
        self.collections.setdefault(name,{"token":None,"config":{"params":{"on_disk_payload":True}},"records":{}})
        self.collections[name]["records"].update({r["_id"]:deepcopy(r) for r in records})
    def create_index(self,name,settings): self.collections[name]={"token":None,"config":{},"records":{}}
    def delete_document(self,document_id,index,**kwargs):
        raise AssertionError("A retired, confirmed-absent collection must not receive a backend purge")


@pytest.fixture
def setup(db_connection,monkeypatch):
    monkeypatch.setenv("VECTOR_STORE_BACKEND","qdrant")
    monkeypatch.setenv("QDRANT_INDEX_NAME","global")
    monkeypatch.setenv("QDRANT_INDEX_MAP","")
    monkeypatch.setenv("QDRANT_INDEX_SUFFIX","")
    monkeypatch.setenv("CHUNK_IMPORT_DEPLOYMENT","")
    monkeypatch.setenv("CHUNK_IMPORT_DEV_TARGETS","{}")
    db.create_tenant("a");db.create_tenant("b")
    db.create_index_row("a","old","source",is_default=True)
    db.create_index_row("a","new","target")
    with db.get_connection() as c,c:
        c.execute("UPDATE tenant_indexes SET creation_id='target-owner' WHERE instance='a' AND name='new'")
        c.execute("UPDATE tenant_indexes SET creation_id='source-owner' WHERE instance='a' AND name='old'")
    store = Store()
    monkeypatch.setattr(vector_store,"get_vector_store",lambda:store)
    return db,store,member("a","admin")


def preview(user,action,**fields):
    return management.preview("a","new",management.Change(action=action,**fields),user)


def apply(user,receipt):
    return management.execute(receipt["id"],management.Confirm(
        confirmation=receipt["physical_index"] if receipt["action"]=="delete" else receipt["name"],external_usage_checked=True),user)


def record_doc(store,workflow,*,index=None,disabled=False,excluded=False):
    seed_document(db,workflow,instance="a",index=index,stage="completed",filename=workflow+".pdf",chunks=[
        {"chunk_number":1,"original_text":"A current chunk","is_excluded":excluded},
    ])
    if disabled:
        with db.get_connection() as c,c:c.execute("UPDATE documents SET is_disabled=1,query_enabled=0 WHERE workflow_id=?",(workflow,))
    records = prepare_ingestion_records("doc-"+workflow,workflow+".pdf",db.get_chunks(workflow,include_excluded=True),workflow_id=workflow,instance="a")
    if not disabled:
        records=[{**r,"query_enabled":True} for r in records]
        store.collections["target"]["records"].update({r["_id"]:r for r in records})
    return records


def test_metadata_edit_is_previewed_atomic_and_model_is_not_editable(setup):
    db,store,user=setup
    before=deepcopy(store.collections)
    p=preview(user,"edit",display_name="  Research  ",purpose="Testing")
    assert p["status"]=="preview" and p["impact"]["changes"]=={"display_name":"Research","purpose":"Testing"}
    assert db.get_index("a","new")["display_name"] is None
    assert apply(user,p)["status"]=="completed"
    assert db.get_index("a","new")["display_name"]=="Research"
    assert apply(user,p)["status"]=="completed"
    assert store.collections==before
    with pytest.raises(ValueError): management.Change(action="edit",embedding_model="pretend-new-model")


def test_storage_update_verifies_and_recovers_lost_response(setup):
    db,store,user=setup
    p=preview(user,"edit",on_disk_payload=False,display_name="New label")
    store.fail="storage_reply"
    assert apply(user,p)["status"]=="needs_retry"
    assert db.get_index("a","new")["display_name"] is None
    assert apply(user,p)["status"]=="completed"
    assert store.collections["target"]["config"]["params"]["on_disk_payload"] is False
    assert db.get_index("a","new")["display_name"]=="New label"


def test_default_switch_counts_and_moves_null_and_explicit_old_default(setup):
    db,store,user=setup
    record_doc(store,"null")
    record_doc(store,"explicit",index="old")
    record_doc(store,"hidden",disabled=True)
    record_doc(store,"excluded",excluded=True)
    seed_document(db,"other",instance="b",stage="completed",chunks=["foreign"])
    before=deepcopy(store.collections)
    p=preview(user,"set_default")
    assert p["status"]=="preview",json.dumps(p)
    assert p["impact"]["affected_documents"]==4 and p["impact"]["unset_index_documents"]==3
    assert db.get_default_index("a")["name"]=="old"
    assert apply(user,p)["status"]=="completed"
    assert db.get_default_index("a")["name"]=="new"
    assert all(db.get_document(w)["index"]=="new" for w in ["null","explicit","hidden","excluded"])
    assert db.get_document("other")["instance"]=="b"
    assert store.collections==before
    targets=management.search_targets(member("a","viewer"))["targets"]
    assert [t["index"] for t in targets if t["is_default"]]==["new"]


def test_first_default_includes_preexisting_null_documents(setup):
    db,store,user=setup
    with db.get_connection() as c,c:c.execute("UPDATE tenant_indexes SET is_default=0 WHERE instance='a'")
    record_doc(store,"null")
    p=preview(user,"set_default")
    assert p["impact"]["unset_index_documents"]==1
    assert apply(user,p)["status"]=="completed"
    assert db.get_document("null")["index"]=="new"


def test_legacy_provisioning_cannot_replace_or_silently_select_qdrant_default(setup,monkeypatch):
    from pipeline.services import tenants
    db,store,user=setup
    assert db.ensure_tenant_default_index("a")=="source"
    db.ensure_tenant_default_index("a","default")
    assert db.get_default_index("a")["name"]=="old"
    with db.get_connection() as c,c:c.execute("UPDATE tenant_indexes SET is_default=0 WHERE instance='a'")
    with pytest.raises(db.IndexUnavailable):db.resolve_ingest_index_name("a")
    monkeypatch.setattr(tenants,"provision_tenant_identity",lambda *a:(None,None))
    adopted=tenants.adopt_existing_tenant("a",None,None)
    assert adopted["default_index"] is None and "promote a verified" in adopted["warning"]
    assert db.get_default_index("a") is None


@pytest.mark.parametrize("fault",["missing","text","reference","visibility","extra","excluded","tags"])
def test_default_refuses_missing_stale_hidden_or_extra_chunks(setup,fault):
    db,store,user=setup
    records=record_doc(store,"wf")
    record=store.collections["target"]["records"][records[0]["_id"]]
    if fault=="missing":store.collections["target"]["records"].clear()
    if fault=="text":record["text"]="Old text"
    if fault=="reference":record["is_reference"]=not record["is_reference"]
    if fault=="visibility":record.pop("query_enabled")
    if fault=="extra":store.collections["target"]["records"]["extra"]={**record,"_id":"extra"}
    if fault=="excluded":
        with db.get_connection() as c,c:c.execute("UPDATE chunks SET is_excluded=1 WHERE workflow_id='wf'")
    if fault=="tags":record["domain_tags"]="species:wrong"
    p=preview(user,"set_default")
    assert p["status"]=="blocked"
    assert db.get_default_index("a")["name"]=="old"
    assert http_status(lambda:apply(user,p))==409


def test_default_refuses_unfinished_jobs_and_pinned_import_routing(setup,monkeypatch):
    db,store,user=setup
    record_doc(store,"wf")
    db.update_document_fields("wf",stage="ingesting")
    assert preview(user,"set_default")["status"]=="blocked"
    db.update_document_fields("wf",stage="completed")
    monkeypatch.setenv("CHUNK_IMPORT_DEPLOYMENT","dev")
    monkeypatch.setenv("CHUNK_IMPORT_DEV_TARGETS",'{"a":"old"}')
    assert preview(user,"set_default")["status"]=="blocked"


def test_default_refuses_a_known_different_embedding_model(setup):
    db,store,user=setup
    with db.get_connection() as c,c:
        c.execute("UPDATE tenant_indexes SET embedding_model='different-model' WHERE instance='a' AND name='new'")
    p=preview(user,"set_default")
    assert p["status"]=="blocked" and any("embedding model differs" in s for s in p["impact"]["blockers"])


def test_new_documents_or_chunk_edits_make_default_preview_stale(setup):
    db,store,user=setup
    record_doc(store,"wf")
    p=preview(user,"set_default")
    with db.get_connection() as c,c:c.execute("UPDATE chunks SET edited_text='Changed' WHERE workflow_id='wf'")
    assert apply(user,p)["status"]=="blocked"
    assert db.get_default_index("a")["name"]=="old"
    assert db.get_document("wf")["index"] is None


def test_unregister_retains_backend_data_and_retires_only_logical_binding(setup):
    db,store,user=setup
    store.collections["target"]["records"]["one"]={"instance":"a","workflow_id":"manual"}
    before=deepcopy(store.collections)
    p=preview(user,"unregister")
    assert p["status"]=="preview"
    assert apply(user,p)["status"]=="completed"
    assert db.get_index("a","new") is None and store.collections==before
    with pytest.raises(db.IndexUnavailable):db.ensure_tenant_default_index("a","new")
    with pytest.raises(db.IndexUnavailable):seed_document(db,"later",instance="a",index="new")


def test_delete_owned_retired_collection_retains_sql_and_marks_history_removed(setup):
    db,store,user=setup
    records=record_doc(store,"wf",index="old")
    db.upsert_document_index_status("wf","target",chunk_count_indexed=1,status="indexed")
    chunks=db.get_chunks("wf")
    p=preview(user,"delete")
    assert p["status"]=="preview",p
    assert p["impact"]["affected_documents"]==1 and p["impact"]["live_records"]==1
    assert apply(user,p)["status"]=="completed"
    assert "target" not in store.collections and db.get_index("a","new") is None
    assert db.get_chunks("wf")==chunks and db.get_document("wf")["index"]=="old"
    assert db.get_document_index_status("wf","target")["status"]=="removed"
    assert apply(user,p)["status"]=="completed" and store.deleted==["target"]


@pytest.mark.parametrize("fault",["delete_before","delete_after","sql_commit"])
def test_delete_failure_keeps_registration_and_fence_until_confirmed(setup,monkeypatch,fault):
    db,store,user=setup
    p=preview(user,"delete")
    commit=state.commit
    if fault=="sql_commit":monkeypatch.setattr(state,"commit",lambda *a,**kw:(_ for _ in ()).throw(RuntimeError("Lost commit")))
    else:store.fail=fault
    failed=apply(user,p)
    assert failed["status"]=="needs_retry"
    assert db.get_index("a","new")["status"]=="deleting"
    with pytest.raises(db.IndexUnavailable):index_locks.guard_store(store).add_documents("target",[{"_id":"stale"}])
    with pytest.raises(db.IndexUnavailable):db.resolve_ingest_index_name("a","new")
    monkeypatch.setattr(state,"commit",commit)
    assert apply(user,p)["status"]=="completed"
    assert store.deleted==["target"]


def test_recheck_finishes_missing_backend_after_sql_state_changed(setup):
    db,store,user=setup
    p=preview(user,"delete")
    store.fail="delete_after"
    assert apply(user,p)["status"]=="needs_retry"
    seed_document(db,"new-other-doc",instance="a",index="old")
    assert apply(user,p)["status"]=="blocked"
    refreshed=management.recheck(p["id"],user)
    assert refreshed["status"]=="preview" and refreshed["impact"]["backend_already_deleted"]
    assert apply(user,refreshed)["status"]=="completed"
    assert store.deleted==["target"]


def test_deleted_name_cannot_be_resurrected_through_mapping_or_backend_alias(setup,monkeypatch):
    db,store,user=setup
    p=preview(user,"delete");apply(user,p)
    for kind in ["plain","mapping","alias"]:
        monkeypatch.setenv("QDRANT_INDEX_MAP","target=source" if kind=="mapping" else "")
        store.aliases={"target":"source"} if kind=="alias" else {}
        with pytest.raises(db.IndexUnavailable):index_locks.guard_store(store).create_index("target",{})
    assert "target" not in store.collections


def test_worker_write_path_cannot_recreate_a_retired_collection(setup):
    from pipeline.temporal.document_tasks import _write_records
    db,store,user=setup
    apply(user,preview(user,"delete"))
    with pytest.raises(db.IndexUnavailable):
        _write_records(store,"target",[{"_id":"stale","text":"Old queued write"}],
                       vector_store.IndexSchemaReport(exists=False),set())
    assert "target" not in store.collections


def test_historical_document_purge_skips_only_confirmed_absent_retired_backend(setup,monkeypatch):
    from pipeline.services import indexes
    db,store,user=setup
    apply(user,preview(user,"delete"))
    assert indexes.delete_chunks_from_marqo("doc-old",index_name="target")=={"deleted":0}
    with pytest.raises(db.IndexUnavailable):index_locks.guard_store(store).add_documents("target",[])
    # A remapping or an out-of-band recreation cannot turn the no-op into a
    # purge of another/new collection, or bypass the persistent write fence.
    monkeypatch.setenv("QDRANT_INDEX_MAP","target=source")
    with pytest.raises(db.IndexUnavailable):indexes.delete_chunks_from_marqo("doc-old",index_name="target")
    monkeypatch.setenv("QDRANT_INDEX_MAP","")
    store.create_index("target",{})
    with pytest.raises(db.IndexUnavailable):indexes.delete_chunks_from_marqo("doc-old",index_name="target")


def test_expired_preview_and_post_preview_suspension_do_not_write(setup):
    db,store,user=setup
    p=preview(user,"delete")
    with db.get_connection() as c,c:
        c.execute("UPDATE index_operations SET updated_at=? WHERE id=?",((datetime.now(timezone.utc)-timedelta(hours=1)).isoformat(),p["id"]))
    assert http_status(lambda:apply(user,p))==409
    p=management.recheck(p["id"],user)
    assert p["status"]=="preview"
    db.set_tenant_status("a","suspended")
    assert apply(user,p)["status"]=="blocked" and not store.deleted


def test_metadata_sql_failure_does_not_claim_saved_or_duplicate_audit(setup,monkeypatch):
    db,store,user=setup
    p=preview(user,"edit",purpose="New purpose")
    commit=state.commit
    monkeypatch.setattr(state,"commit",lambda *a,**k:(_ for _ in ()).throw(RuntimeError("SQL failure")))
    assert apply(user,p)["status"]=="needs_retry"
    assert db.get_index("a","new")["purpose"] is None
    monkeypatch.setattr(state,"commit",commit)
    assert apply(user,p)["status"]=="completed"
    assert db.get_index("a","new")["purpose"]=="New purpose"
    with db.get_connection() as c:
        assert c.execute("SELECT COUNT(*) FROM audit_logs WHERE action_type='index_edit'").fetchone()[0]==1


def test_canonical_names_and_recovering_admin_are_recorded_correctly(setup):
    db,store,user=setup
    p=management.preview("A","NEW",management.Change(action="edit",purpose="Canonical"),user)
    assert p["status"]=="preview" and p["name"]=="new"
    recovery=replace(user,user_id="recovering-admin")
    assert apply(recovery,p)["status"]=="completed"
    assert management.controls("A","NEW",user)["operations"][0]["id"]==p["id"]
    with db.get_connection() as c:
        audit=json.loads(c.execute("SELECT metadata FROM audit_logs WHERE action_type='index_edit'").fetchone()[0])
    assert audit["actor"]=="recovering-admin" and audit["requested_by"]==user.user_id


@pytest.mark.parametrize("failure",["delete_before","delete_after"])
def test_database_restart_preserves_deletion_recovery_fence(setup,failure):
    db,store,user=setup
    p=preview(user,"delete");store.fail=failure
    assert apply(user,p)["status"]=="needs_retry"
    db.init_db()
    assert db.get_index("a","new")["status"]=="deleting"
    with pytest.raises(db.IndexUnavailable):index_locks.guard_store(store).create_index("target",{})
    assert apply(user,p)["status"]=="completed"
    assert store.deleted==["target"]


def test_restart_does_not_bootstrap_a_deliberately_retired_empty_registry(setup):
    db,store,user=setup
    with db.get_connection() as c,c:
        c.execute("DELETE FROM tenant_indexes")
        c.execute("INSERT INTO index_retired_bindings VALUES ('a','new','retired-operation')")
    db.init_db()
    with db.get_connection() as c:
        assert c.execute("SELECT COUNT(*) FROM tenant_indexes").fetchone()[0]==0


def test_import_deployment_parsing_matches_the_import_writer(setup,monkeypatch):
    db,store,user=setup
    monkeypatch.setenv("CHUNK_IMPORT_DEPLOYMENT"," DEV ")
    monkeypatch.setenv("CHUNK_IMPORT_DEV_TARGETS",'{"a":"new"}')
    p=preview(user,"delete")
    assert p["status"]=="blocked" and "Configured prepared-import target" in p["impact"]["known_consumers"]


@pytest.mark.parametrize("reason",["assigned","shared","alias","foreign_payload","unowned","default","import_route","foreign_history"])
def test_delete_blocks_protected_or_ambiguous_targets(setup,monkeypatch,reason):
    db,store,user=setup
    if reason=="assigned":record_doc(store,"wf",index="new")
    if reason=="shared":
        db.create_index_row("b","also","other-physical")
        monkeypatch.setenv("QDRANT_INDEX_MAP","other-physical=target")
    if reason=="alias":store.aliases["active"]="target"
    if reason=="foreign_payload":store.collections["target"]["records"]["foreign"]={"instance":"b"}
    if reason=="unowned":store.collections["target"]["token"]=None
    if reason=="default":
        with db.get_connection() as c,c:
            c.execute("UPDATE tenant_indexes SET is_default=0 WHERE instance='a'")
            c.execute("UPDATE tenant_indexes SET is_default=1 WHERE instance='a' AND name='new'")
    if reason=="import_route":
        monkeypatch.setenv("CHUNK_IMPORT_DEPLOYMENT","dev");monkeypatch.setenv("CHUNK_IMPORT_DEV_TARGETS",'{"a":"new"}')
    if reason=="foreign_history":
        seed_document(db,"foreign",instance="b");db.upsert_document_index_status("foreign","target",status="indexed")
    before=deepcopy(store.collections)
    p=preview(user,"delete")
    assert p["status"]=="blocked",p
    assert store.collections==before and not store.deleted
    assert "do-not-leak" not in json.dumps(p)


def test_content_and_config_changes_after_preview_do_not_delete(setup):
    db,store,user=setup
    p=preview(user,"delete")
    store.collections["target"]["records"]["new-point"]={"instance":"a"}
    assert apply(user,p)["status"]=="blocked"
    assert not store.deleted and db.get_index("a","new")["status"]=="active"
    rechecked=management.recheck(p["id"],user)
    assert rechecked["status"]=="preview"
    store.url="http://different.invalid"
    assert http_status(lambda:apply(user,rechecked))==409
    assert not store.deleted


def test_confirmation_and_external_usage_ack_are_required(setup):
    db,store,user=setup
    p=preview(user,"delete")
    assert http_status(lambda:management.execute(p["id"],management.Confirm(),user))==400
    assert http_status(lambda:management.execute(p["id"],management.Confirm(confirmation="target"),user))==400
    assert not store.deleted


def test_two_confirms_cannot_delete_twice(setup):
    db,store,user=setup
    p=preview(user,"delete")
    store.entered,store.release=Event(),Event()
    with ThreadPoolExecutor(max_workers=2) as pool:
        first=pool.submit(apply,user,p)
        assert store.entered.wait(5)
        try:assert http_status(lambda:apply(user,p))==409
        finally:store.release.set()
        assert first.result(timeout=5)["status"]=="completed"
    assert store.deleted==["target"]


def test_writers_can_share_collection_lock_but_management_cannot_overlap(setup):
    db,store,user=setup
    with index_locks.collection_lock("qdrant",store.url,"target",shared=True):
        with index_locks.collection_lock("qdrant",store.url,"target",shared=True):
            with pytest.raises(db.IndexUnavailable):
                with index_locks.collection_lock("qdrant",store.url,"target"): pass


def test_confirm_reloads_receipt_after_acquiring_collection_lock(setup,monkeypatch):
    db,store,user=setup
    p=preview(user,"edit",on_disk_payload=False)
    lock=management.collection_lock
    race=[True]

    @contextmanager
    def concurrent_completion(*args):
        if race[0]:
            race[0]=False
            assert apply(user,p)["status"]=="completed"
        with lock(*args): yield

    monkeypatch.setattr(management,"collection_lock",concurrent_completion)
    assert apply(user,p)["status"]=="completed"
    assert store.updated==["target"]
    with db.get_connection() as c:
        assert c.execute("SELECT COUNT(*) FROM audit_logs WHERE action_type='index_edit'").fetchone()[0]==1


def test_role_scope_and_read_only_controls(setup):
    db,store,user=setup
    viewer=member("a","viewer");curator=member("a","content_curator")
    assert management.controls("a","new",viewer)["can_edit"] is False
    assert management.controls("a","new",curator)["can_admin"] is False
    assert preview(curator,"edit",purpose="Curator can edit")["status"]=="preview"
    for action in ["delete","unregister","set_default"]:assert http_status(lambda:preview(curator,action))==403
    assert http_status(lambda:preview(member("b","admin"),"delete"))==404
    assert http_status(lambda:preview(master_admin(),"delete"))==403
    mixed=member({"a":["viewer"],"b":["admin"]})
    assert http_status(lambda:preview(mixed,"edit",purpose="No"))==403
    assert {t["instance"] for t in management.search_targets(mixed)["targets"]}=={"a"}


def test_http_guards_and_legacy_force_paths_cannot_bypass_lifecycle(setup,test_client,monkeypatch):
    db,store,user=setup
    monkeypatch.setenv("AUTH_DISABLED","false")
    users={"admin":user,"viewer":member("a","viewer"),"root":master_admin()}
    monkeypatch.setattr(deps,"decode_and_validate_token",lambda token,config:users[token])
    path="/tenants/a/indexes/new/management/preview"
    assert test_client.post(path,json={"action":"delete"}).status_code==401
    test_client.headers["Authorization"]="Bearer viewer"
    assert test_client.post(path,json={"action":"delete"}).status_code==403
    assert test_client.get("/tenants/a/indexes/new/management").json()["can_edit"] is False
    test_client.headers["Authorization"]="Bearer admin"
    assert test_client.delete("/tenants/a/indexes/new?force=true").status_code==409
    assert test_client.post(path,json={"action":"edit","embedding_model":"fake"}).status_code==422
    test_client.headers["Authorization"]="Bearer root"
    assert test_client.delete("/tenants/a?confirm=true").status_code==409
    assert test_client.post("/admin/index/create?index_name=target&recreate_if_exists=true").status_code==409
    assert not store.deleted and db.get_index("a","new")


@pytest.mark.parametrize("actor,expected",[
    (None,401),
    (member("a","viewer"),403),
    (member("a","content_curator"),403),
    (member("b","admin"),404),
    (member({"a":["viewer"],"b":["admin"]}),403),
    (master_admin(),403),
    (member("a"),403),
])
def test_http_delete_permission_is_rechecked_for_every_destructive_step(setup,test_client,monkeypatch,actor,expected):
    db,store,admin=setup
    receipt=preview(admin,"delete")
    assert receipt["status"]=="preview"
    before=deepcopy(store.collections)
    monkeypatch.setenv("AUTH_DISABLED","false")
    monkeypatch.setattr(deps,"decode_and_validate_token",lambda token,config:actor)
    if actor: test_client.headers["Authorization"]="Bearer principal"
    requests=[
        ("/tenants/a/indexes/new/management/preview",{"action":"delete"}),
        (f"/indexes/operations/{receipt['id']}/confirm",{"confirmation":"target","external_usage_checked":True}),
        (f"/indexes/operations/{receipt['id']}/refresh-preview",None),
    ]
    for url,body in requests:
        response=test_client.post(url,json=body)
        assert response.status_code==expected,(url,response.text)
    assert state.get(receipt["id"])["status"]=="preview"
    assert store.collections==before and not store.deleted
    assert db.get_index("a","new")["status"]=="active"


@pytest.mark.parametrize("body",[
    {},
    {"confirmation":"wrong","external_usage_checked":True},
    {"confirmation":"source","external_usage_checked":True},
    {"confirmation":"target"},
    {"confirmation":"target","external_usage_checked":False},
    {"confirmation":"target","external_usage_checked":"true"},
    {"confirmation":"target","external_usage_checked":1},
    {"confirmation":"target","external_usage_checked":True,"instance":"b"},
    {"confirmation":"target","external_usage_checked":True,"physical_index":"source"},
    {"confirmation":"target","external_usage_checked":True,"action":"delete"},
])
def test_http_delete_cannot_skip_or_retarget_exact_confirmation(setup,test_client,monkeypatch,body):
    db,store,admin=setup
    receipt=preview(admin,"delete")
    before=deepcopy(store.collections)
    monkeypatch.setenv("AUTH_DISABLED","false")
    monkeypatch.setattr(deps,"decode_and_validate_token",lambda token,config:admin)
    test_client.headers["Authorization"]="Bearer admin"
    response=test_client.post(f"/indexes/operations/{receipt['id']}/confirm",json=body)
    assert response.status_code in {400,422},response.text
    assert store.collections==before and not store.deleted
    assert state.get(receipt["id"])["status"]=="preview"


def test_role_revocation_prevents_resuming_an_interrupted_delete(setup):
    db,store,admin=setup
    receipt=preview(admin,"delete")
    store.fail="delete_before"
    assert apply(admin,receipt)["status"]=="needs_retry"
    revoked=member("a","viewer",sub=admin.user_id)
    assert http_status(lambda:apply(revoked,receipt))==403
    assert http_status(lambda:management.recheck(receipt["id"],revoked))==403
    assert not store.deleted and "target" in store.collections
    assert state.get(receipt["id"])["status"]=="needs_retry"


def test_disabled_auth_cannot_grant_destructive_index_controls(setup,test_client):
    from pipeline.auth.models import local_bypass_user
    db,store,admin=setup
    bypass=local_bypass_user()
    assert not management.controls("a","new",bypass)["can_admin"]
    for action in ["delete","unregister","set_default"]:
        assert http_status(lambda:preview(bypass,action))==403
        receipt=preview(admin,action)
        if receipt["status"]=="preview":
            assert http_status(lambda:apply(bypass,receipt))==403
            assert http_status(lambda:management.recheck(receipt["id"],bypass))==403
    assert test_client.post("/tenants/a/indexes/new/management/preview",json={"action":"delete"}).status_code==403
    assert not store.deleted and db.get_index("a","new")["status"]=="active"
