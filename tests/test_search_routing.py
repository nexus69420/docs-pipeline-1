"""Consumer isolation, real gateway/health handshakes and durable DEV switches."""

from copy import deepcopy
from contextlib import contextmanager
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime,timezone,timedelta
import json
from threading import Event

from fastapi.testclient import TestClient
import httpx
import pytest

from pipeline import db, search_consumers as consumers, search_gateway, vector_store
from pipeline.auth import deps
from pipeline.search_query import Match, all_of
from pipeline.services import search_routing as routing, index_management as management
from tests.helpers import http_status, master_admin, member
from tests.test_index_management import Store


class GatewayStore(Store):
    def __init__(self):
        super().__init__();self.searches=[]
        for name in ['source','target']:
            self.collections[name]['records'][name]={'_id':name,'instance':'a','workflow_id':name,
                'text':name+' veterinary','query_enabled':True,'is_reference':False}

    def scoped_record_count(self,name,instances):
        records=list(self.collections[name]['records'].values())
        return len(records) if all(r.get('instance') in instances for r in records) else None

    def search(self,name,query):
        self.searches.append((name,query))
        return {'hits':list(self.collections[name]['records'].values())}


@pytest.fixture
def configured(db_connection,monkeypatch):
    monkeypatch.setenv('VECTOR_STORE_BACKEND','qdrant')
    monkeypatch.setenv('QDRANT_INDEX_NAME','global')
    monkeypatch.setenv('QDRANT_INDEX_MAP','');monkeypatch.setenv('QDRANT_INDEX_SUFFIX','')
    monkeypatch.setenv('CHUNK_IMPORT_DEPLOYMENT','');monkeypatch.setenv('CHUNK_IMPORT_DEV_TARGETS','{}')
    entries=[{'id':'dev-vet','label':'DEV veterinary','instance':'a','environment':'dev','kind':'managed',
              'url':'http://managed.invalid','token_env':'TEST_DEV_ROUTE_TOKEN'},
             {'id':'prod-doctor','label':'PROD doctor','instance':'a','environment':'prod','kind':'observed',
              'url':'http://prod.invalid','token_env':'TEST_PROD_ROUTE_TOKEN','protected_collection':'source'},
             {'id':'foreign-prod','label':'Foreign private','instance':'b','environment':'prod','kind':'observed',
              'url':'http://foreign.invalid','token_env':'TEST_PROD_ROUTE_TOKEN','protected_collection':'foreign'}]
    monkeypatch.setenv('SEARCH_CONSUMERS_JSON',json.dumps(entries))
    monkeypatch.setenv('SEARCH_GATEWAY_CONSUMER_ID','dev-vet')
    monkeypatch.setenv('TEST_DEV_ROUTE_TOKEN','d'*40);monkeypatch.setenv('TEST_PROD_ROUTE_TOKEN','p'*40)
    db.create_tenant('a');db.create_tenant('b')
    db.create_index_row('a','old','source',is_default=True);db.create_index_row('a','new','target')
    with db.get_connection() as c,c:
        c.execute("UPDATE tenant_indexes SET creation_id='target-owner' WHERE instance='a' AND name='new'")
    store=GatewayStore();monkeypatch.setattr(vector_store,'get_vector_store',lambda:store)
    gateway=TestClient(search_gateway.app)
    calls=[];faults={'readback':False,'prod_down':False,'prod_target':'source','prod_uses_dev':False,
                    'foreign_down':False,'foreign_target':'foreign','foreign_uses_dev':False}
    def transport(request):
        calls.append((request.method,request.url.host))
        if request.url.host=='managed.invalid':
            if faults['readback'] and consumers.route('dev-vet'):
                return httpx.Response(503,json={'secret':'do-not-return'})
            response=gateway.get('/health',headers={'Authorization':request.headers.get('Authorization','')})
            return httpx.Response(response.status_code,json=response.json())
        if request.url.host=='foreign.invalid':
            if faults['foreign_down']: return httpx.Response(503,json={})
            return httpx.Response(200,json={'backend':'qdrant','tenant':'b','collection':faults['foreign_target'],
                                 **({'consumer_id':'dev-vet','environment':'dev'} if faults['foreign_uses_dev'] else {})})
        if faults['prod_down']: return httpx.Response(500,text='private upstream key=do-not-return')
        return httpx.Response(200,json={'backend':'qdrant','tenant':'a','collection':faults['prod_target'],
                             **({'consumer_id':'dev-vet','environment':'dev'} if faults['prod_uses_dev'] else {})})
    monkeypatch.setattr(consumers,'health_client',lambda:httpx.Client(transport=httpx.MockTransport(transport),follow_redirects=False,trust_env=False))
    yield store,member('a','admin'),gateway,calls,faults,entries
    gateway.close()


def preview(user,index='new'):
    return routing.preview('dev-vet',routing.Selection(index=index),user)


def apply(user,op):
    return routing.confirm(op['id'],routing.Confirmation(confirmation=op['physical_index']),user)


def test_dev_switch_changes_gateway_search_without_changing_ingestion_or_prod(configured):
    store,user,gateway,calls,faults,entries=configured
    before=deepcopy(store.collections);default=db.get_default_index('a')
    p=preview(user)
    assert p['status']=='preview' and consumers.route('dev-vet') is None
    assert apply(user,p)['status']=='completed'
    saved=consumers.route('dev-vet')
    assert saved['physical_index']=='target' and saved['verified_at']
    response=gateway.post('/search',headers={'Authorization':'Bearer '+'d'*40},json={'q':'query: veterinary','limit':120,'exclude_reference':True})
    assert response.status_code==200 and response.json()['collection']=='target'
    target,query=store.searches[-1]
    assert target=='target' and query.filters==all_of(Match('instance','a'),Match('query_enabled',True),Match('is_reference',False))
    rows=routing.list_consumers(user)['services']
    dev=next(r for r in rows if r['id']=='dev-vet');prod=next(r for r in rows if r['id']=='prod-doctor')
    assert dev['state']=='verified' and dev['observed_target']=='target'
    assert prod['observed_target']=='source' and not prod['can_switch'] and prod['choices']==[]
    assert all(method=='GET' for method,host in calls)
    assert store.collections==before and db.get_default_index('a')==default
    assert 'do-not-leak' not in json.dumps(rows) and 'd'*40 not in json.dumps(rows)
    assert apply(user,p)['status']=='completed'
    with db.get_connection() as c: assert c.execute("SELECT COUNT(*) FROM audit_logs WHERE action_type='dev_search_switch'").fetchone()[0]==1
    # Explicit rollback is another previewed DEV switch; production is untouched.
    assert apply(user,preview(user,'old'))['status']=='completed'
    assert consumers.route('dev-vet')['physical_index']=='source'


def test_prod_is_read_only_even_for_admin_and_bypass(configured):
    from pipeline.auth.models import local_bypass_user
    store,user,gateway,calls,faults,entries=configured
    before=deepcopy(store.collections)
    for actor in [user,local_bypass_user()]:
        assert http_status(lambda:routing.preview('prod-doctor',routing.Selection(index='new'),actor))==403
    assert calls==[] and consumers.route('prod-doctor') is None and store.collections==before
    assert http_status(lambda:preview(member('a','content_curator')))==403
    assert http_status(lambda:preview(member('b','admin')))==404
    assert http_status(lambda:preview(master_admin()))==403
    assert http_status(lambda:preview(member({'a':['viewer'],'b':['admin']})))==403
    assert routing.list_consumers(master_admin())['services']==[]
    rows=routing.list_consumers(member('a','viewer'))['services']
    assert all(not r['can_switch'] and not r['choices'] and not r['operations'] for r in rows)
    assert 'foreign.invalid' not in [host for _,host in calls]


@pytest.mark.parametrize('fault',['protected','observed','unknown'])
def test_other_tenant_external_usage_blocks_physical_deletion_without_disclosure(configured,monkeypatch,fault):
    store,user,gateway,calls,faults,entries=configured
    if fault=='protected': entries[2]['protected_collection']='target'
    if fault=='observed': faults['foreign_target']='target'
    if fault=='unknown': faults['foreign_down']=True
    monkeypatch.setenv('SEARCH_CONSUMERS_JSON',json.dumps(entries))
    before=deepcopy(store.collections)
    p=management.preview('a','new',management.Change(action='delete'),user)
    assert p['status']=='blocked'
    assert 'Foreign private' not in json.dumps(p)
    assert 'foreign-prod' not in json.dumps(p)
    assert store.collections==before and not store.deleted


@pytest.mark.parametrize('fault',['unknown','shared_gateway'])
def test_other_tenant_prod_must_be_isolated_before_dev_switch(configured,fault):
    store,user,gateway,calls,faults,entries=configured
    if fault=='unknown': faults['foreign_down']=True
    else: faults['foreign_uses_dev']=True
    assert http_status(lambda:preview(user))==409
    assert consumers.route('dev-vet') is None and not store.deleted


def test_other_tenant_usage_change_invalidates_existing_delete_confirmation(configured):
    store,user,gateway,calls,faults,entries=configured
    p=management.preview('a','new',management.Change(action='delete'),user)
    assert p['status']=='preview'
    faults['foreign_target']='target'
    result=management.execute(p['id'],management.Confirm(confirmation='target',external_usage_checked=True),user)
    assert result['status']=='blocked' and not store.deleted


def test_disabled_auth_cannot_grant_dev_switch_controls(configured,test_client):
    from pipeline.auth.models import local_bypass_user
    store,user,gateway,calls,faults,entries=configured
    bypass=local_bypass_user()
    receipt=preview(user)
    assert http_status(lambda:preview(bypass))==403
    assert http_status(lambda:apply(bypass,receipt))==403
    assert http_status(lambda:routing.visible(receipt['id'],bypass))==403
    assert all(not row['can_switch'] for row in routing.list_consumers(bypass)['services'])
    assert test_client.post('/indexes/search-services/dev-vet/preview',json={'index':'new'}).status_code==403
    assert consumers.route('dev-vet') is None and not store.deleted


@pytest.mark.parametrize('fault',['missing','empty','mixed','model','registration','alias_drift','config_drift','content_drift','expired'])
def test_invalid_or_changed_targets_never_publish(configured,monkeypatch,fault):
    store,user,gateway,calls,faults,entries=configured
    if fault=='missing': del store.collections['target']
    if fault=='empty': store.collections['target']['records'].clear()
    if fault=='mixed': store.collections['target']['records']['foreign']={'instance':'b'}
    if fault=='model':
        with db.get_connection() as c,c:c.execute("UPDATE tenant_indexes SET embedding_model='different' WHERE name='new'")
    if fault=='registration':
        with db.get_connection() as c,c:c.execute("UPDATE tenant_indexes SET status='deleting' WHERE name='new'")
    if fault in {'missing','empty','mixed','model','registration'}:
        assert http_status(lambda:preview(user))==409
    else:
        p=preview(user)
        if fault=='alias_drift':store.aliases['target']='source'
        if fault=='config_drift':monkeypatch.setenv('QDRANT_INDEX_MAP','target=source')
        if fault=='content_drift':store.collections['target']['records']['extra']={'instance':'a'}
        if fault=='expired':
            with db.get_connection() as c,c:c.execute("UPDATE search_route_operations SET created_at=? WHERE id=?",((datetime.now(timezone.utc)-timedelta(hours=1)).isoformat(),p['id']))
        assert http_status(lambda:apply(user,p))==409
    assert consumers.route('dev-vet') is None


def test_lost_readback_survives_restart_and_recovers_same_operation(configured):
    store,user,gateway,calls,faults,entries=configured
    p=preview(user);faults['readback']=True
    result=apply(user,p)
    assert result['status']=='needs_retry' and consumers.route('dev-vet')['verified_at'] is None
    assert http_status(lambda:preview(user,'old'))==409
    db.init_db();faults['readback']=False
    assert apply(user,p)['status']=='completed'
    assert consumers.route('dev-vet')['operation_id']==p['id']
    with db.get_connection() as c: assert c.execute("SELECT COUNT(*) FROM audit_logs WHERE action_type='dev_search_switch'").fetchone()[0]==1


def test_active_dev_and_observed_prod_targets_protect_collection_management(configured):
    store,user,gateway,calls,faults,entries=configured
    apply(user,preview(user))
    for action in ['delete','unregister']:
        p=management.preview('a','new',management.Change(action=action),user)
        assert p['status']=='blocked' and any('DEV' in reason for reason in p['impact']['known_consumers']+p['impact']['blockers'])
    # Even an unknown configured production observation fails closed for deletion.
    faults['prod_down']=True
    p=management.preview('a','new',management.Change(action='delete'),user)
    assert p['status']=='blocked' and any('external search' in reason for reason in p['impact']['blockers'])
    assert not store.deleted


def test_readonly_gateway_auth_inputs_and_config_drift(configured,monkeypatch):
    store,user,gateway,calls,faults,entries=configured
    assert gateway.get('/health').status_code==401
    assert gateway.get('/health',headers={'Authorization':'Bearer '+('x'*40)}).status_code==401
    headers={'Authorization':'Bearer '+'d'*40}
    assert gateway.get('/health',headers=headers).status_code==503
    assert gateway.post('/search',headers=headers,json={'q':'veterinary'}).status_code==503
    apply(user,preview(user))
    for body in [{'q':'query: '},{'q':' '},{'q':'vet','collection':'source'},{'q':'vet','instance':'b'},{'q':'vet','limit':201}]:
        assert gateway.post('/search',headers=headers,json=body).status_code==422
    assert gateway.post('/search',headers=headers,content='x'*33000).status_code==413
    assert gateway.post('/indexes/search-routing/anything/confirm',headers=headers,json={}).status_code==404
    monkeypatch.setenv('QDRANT_INDEX_MAP','target=source')
    assert gateway.post('/search',headers=headers,json={'q':'vet'}).status_code==503
    assert store.searches==[]


def test_config_cannot_make_prod_managed_and_bad_upstreams_hide_secrets(configured,monkeypatch):
    store,user,gateway,calls,faults,entries=configured
    entries[1]['kind']='managed';monkeypatch.setenv('SEARCH_CONSUMERS_JSON',json.dumps(entries))
    assert http_status(lambda:routing.list_consumers(user))==503
    entries[1]['kind']='observed';monkeypatch.setenv('SEARCH_CONSUMERS_JSON',json.dumps(entries))
    faults['prod_down']=True
    rows=routing.list_consumers(user)['services']
    assert next(r for r in rows if r['id']=='prod-doctor')['state']=='unavailable'
    assert 'do-not-return' not in json.dumps(rows)
    entries[0]['url']='http://user:secret@host.invalid'
    monkeypatch.setenv('SEARCH_CONSUMERS_JSON',json.dumps(entries))
    assert http_status(lambda:preview(user))==503


def test_http_route_permissions_and_extra_fields(configured,test_client,monkeypatch):
    store,user,gateway,calls,faults,entries=configured
    monkeypatch.setenv('AUTH_DISABLED','false')
    users={'admin':user,'viewer':member('a','viewer')}
    monkeypatch.setattr(deps,'decode_and_validate_token',lambda token,config:users[token])
    assert test_client.get('/indexes/search-services').status_code==401
    test_client.headers['Authorization']='Bearer viewer'
    assert test_client.get('/indexes/search-services').status_code==200
    assert test_client.post('/indexes/search-services/dev-vet/preview',json={'index':'new'}).status_code==403
    test_client.headers['Authorization']='Bearer admin'
    assert test_client.post('/indexes/search-services/prod-doctor/preview',json={'index':'new'}).status_code==403
    assert test_client.post('/indexes/search-services/dev-vet/preview',json={'index':'new','environment':'prod'}).status_code==422
    p=test_client.post('/indexes/search-services/dev-vet/preview',json={'index':'new'}).json()
    assert test_client.post('/indexes/search-routing/'+p['id']+'/confirm',json={'confirmation':'wrong'}).status_code==400
    assert test_client.post('/indexes/search-routing/'+p['id']+'/confirm',json={'confirmation':'target'}).json()['status']=='completed'


def test_prod_gateway_sharing_or_unknown_status_blocks_dev_switch(configured,monkeypatch):
    store,user,gateway,calls,faults,entries=configured
    faults['prod_uses_dev']=True
    assert http_status(lambda:preview(user))==409
    faults['prod_uses_dev']=False;faults['prod_down']=True
    assert http_status(lambda:preview(user))==409
    faults['prod_down']=False
    p=preview(user);faults['prod_uses_dev']=True
    assert http_status(lambda:apply(user,p))==409
    assert consumers.route('dev-vet') is None
    entries[1]['url']=entries[0]['url'];monkeypatch.setenv('SEARCH_CONSUMERS_JSON',json.dumps(entries))
    assert http_status(lambda:preview(user))==503


def test_pending_applied_operation_stays_visible_beyond_recent_preview_limit(configured):
    store,user,gateway,calls,faults,entries=configured
    first=preview(user)
    for _ in range(12):preview(user)
    faults['readback']=True
    assert apply(user,first)['status']=='needs_retry'
    row=next(r for r in routing.list_consumers(user)['services'] if r['id']=='dev-vet')
    assert row['recovery_required'] and any(op['id']==first['id'] for op in row['operations'])


def test_explicit_reverification_can_recover_after_embedding_endpoint_reconfiguration(configured,monkeypatch):
    store,user,gateway,calls,faults,entries=configured
    apply(user,preview(user))
    previous=consumers.route('dev-vet')['profile_hash']
    monkeypatch.setenv('EMBEDDING_URL','http://replacement-model.invalid/v1')
    response=gateway.get('/health',headers={'Authorization':'Bearer '+'d'*40})
    assert response.status_code==503 and response.json()['configured_collection']=='target'
    assert apply(user,preview(user))['status']=='completed'
    assert consumers.route('dev-vet')['profile_hash']!=previous


def test_lost_sql_commit_acknowledgement_recovers_without_duplicate_switch(configured,monkeypatch):
    store,user,gateway,calls,faults,entries=configured
    p=preview(user);original=routing.transaction
    @contextmanager
    def commit_then_lose_response():
        with original() as conn: yield conn
        raise RuntimeError('Injected lost SQL acknowledgement')
    monkeypatch.setattr(routing,'transaction',commit_then_lose_response)
    with pytest.raises(RuntimeError):apply(user,p)
    assert consumers.route('dev-vet')['operation_id']==p['id']
    assert routing.get_operation(p['id'])['status']=='verifying'
    monkeypatch.setattr(routing,'transaction',original)
    assert apply(user,p)['status']=='completed'
    with db.get_connection() as c: assert c.execute("SELECT COUNT(*) FROM audit_logs WHERE action_type='dev_search_switch'").fetchone()[0]==1


def test_concurrent_confirms_cannot_publish_twice(configured,monkeypatch):
    store,user,gateway,calls,faults,entries=configured
    p=preview(user);entered,release=Event(),Event();original=routing.gateway_matches
    def pause(*args):
        entered.set();assert release.wait(5);return original(*args)
    monkeypatch.setattr(routing,'gateway_matches',pause)
    with ThreadPoolExecutor(max_workers=2) as pool:
        first=pool.submit(apply,user,p);assert entered.wait(5)
        try:assert http_status(lambda:apply(user,p))==409
        finally:release.set()
        assert first.result(timeout=10)['status']=='completed'
    with db.get_connection() as c: assert c.execute("SELECT COUNT(*) FROM audit_logs WHERE action_type='dev_search_switch'").fetchone()[0]==1


def test_switch_invalidates_an_older_delete_preview(configured):
    store,user,gateway,calls,faults,entries=configured
    deletion=management.preview('a','new',management.Change(action='delete'),user)
    assert deletion['status']=='preview'
    apply(user,preview(user))
    result=management.execute(deletion['id'],management.Confirm(confirmation='target',external_usage_checked=True),user)
    assert result['status']=='blocked' and not store.deleted


def test_deletion_invalidates_an_older_dev_switch_preview(configured):
    store,user,gateway,calls,faults,entries=configured
    switching=preview(user)
    deletion=management.preview('a','new',management.Change(action='delete'),user)
    assert management.execute(deletion['id'],management.Confirm(confirmation='target',external_usage_checked=True),user)['status']=='completed'
    assert http_status(lambda:apply(user,switching))==409
    assert consumers.route('dev-vet') is None


def test_gateway_reads_do_not_initialize_or_create_sql_state(configured,monkeypatch,tmp_path):
    store,user,gateway,calls,faults,entries=configured
    headers={'Authorization':'Bearer '+'d'*40}
    missing=tmp_path/'must-not-be-created.db'
    monkeypatch.setattr(db,'DB_PATH',str(missing))
    assert gateway.get('/health',headers=headers).status_code==503
    assert gateway.post('/search',headers=headers,json={'q':'veterinary'}).status_code==503
    assert not missing.exists()
