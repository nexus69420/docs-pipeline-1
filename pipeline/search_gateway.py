"""DEV-only machine search gateway; routing control lives in the authenticated API.

Run separately with ``python -m pipeline.search_gateway`` after configuring the
same consumer definition, SQLite volume and embedding/backend profile as API.
No production gateway or machine-callable routing write endpoint is provided.
"""

import os
import secrets
import sqlite3
from pathlib import Path
from urllib.parse import quote

from fastapi import Depends, FastAPI, Header, HTTPException
from pydantic import BaseModel, ConfigDict, Field, StrictBool, StrictInt, field_validator
from starlette.responses import JSONResponse

from . import db, search_consumers as consumers, vector_store
from .embedding import strip_e5_prefix
from .index_locks import collection_lock
from .search_query import Match, SearchQuery, all_of
from .services import indexes


def configuration():
    try: c=consumers.definition(os.environ.get("SEARCH_GATEWAY_CONSUMER_ID",""))
    except ValueError as exc: raise HTTPException(503,"Managed search service is not configured") from exc
    if not c or c.kind!="managed" or c.environment!="dev": raise HTTPException(503,"Only a managed DEV service may run here")
    return c


def authenticate(authorization: str | None = Header(None)):
    c=configuration();token=os.environ.get(c.token_env,"").strip()
    if len(token)<32: raise HTTPException(503,"Search credentials are not configured")
    if not secrets.compare_digest((authorization or "").encode(),("Bearer "+token).encode()): raise HTTPException(401,"Authentication required")
    return c


class Question(BaseModel):
    model_config=ConfigDict(extra="forbid")
    q: str = Field(min_length=1,max_length=8000)
    limit: StrictInt = Field(120,ge=1,le=200)
    alpha: float = Field(.6,ge=0,le=1)
    rrf_k: StrictInt = Field(60,ge=1,le=1000)
    exclude_reference: StrictBool = False

    @field_validator("q")
    @classmethod
    def real_question(cls,value):
        if not strip_e5_prefix(value).strip(): raise ValueError("A nonempty search question is required")
        return value.strip()


app=FastAPI(title="Managed DEV retrieval",docs_url=None,redoc_url=None,openapi_url=None)


@app.middleware("http")
async def limit_body(request,call_next):
    if request.method=="POST":
        total=0;body=bytearray()
        async for chunk in request.stream():
            total+=len(chunk)
            if total>32768: return JSONResponse(status_code=413,content={"detail":"Search request is too large"})
            body.extend(chunk)
        # Starlette caches the bounded body for the downstream JSON parser.
        request._body=bytes(body)
    return await call_next(request)


def snapshot(c):
    # A search token must not create a missing SQLite file or change journaling
    # settings. API owns schema/state writes; this process opens SQL read-only.
    conn=sqlite3.connect("file:"+quote(str(Path(db.DB_PATH).resolve()),safe="/")+"?mode=ro",uri=True,timeout=3)
    conn.row_factory=sqlite3.Row
    try:
        conn.execute("BEGIN")
        saved=consumers.route(c.id,conn)
        tenant=conn.execute("SELECT status FROM tenants WHERE id=?",(c.instance,)).fetchone()
        row=conn.execute("SELECT * FROM tenant_indexes WHERE instance=? AND name=?",(c.instance,saved["logical_index"])).fetchone() if saved else None
        fenced=bool(saved and conn.execute("SELECT 1 FROM index_tombstones WHERE backend='qdrant' AND backend_url=? AND physical_index=?",
                                          (saved["backend_url"],saved["physical_index"])).fetchone())
        return saved,dict(tenant) if tenant else None,dict(row) if row else None,fenced
    finally: conn.close()


def selected(c,store,state=None):
    saved,tenant,row,fenced=state if state is not None else snapshot(c)
    if not saved: return None
    if (saved["instance"]!=c.instance or vector_store.vector_store_backend()!="qdrant" or saved["backend_url"]!=store.url
            or saved["config_hash"]!=consumers.config_hash(c) or saved["profile_hash"]!=consumers.profile_hash()):
        raise ValueError("Service configuration differs from the approved route")
    if not tenant or tenant["status"]!="active" or not row or row["status"]!="active": raise ValueError("Routing registration is not active")
    mapped=indexes.physical_for_backend(row["marqo_index"]) or row["marqo_index"]
    aliases=store.list_index_aliases()
    if aliases.get(mapped,mapped)!=saved["physical_index"] or saved["physical_index"] in aliases:
        raise ValueError("Collection mapping changed")
    if fenced: raise ValueError("The collection is retired or awaiting deletion recovery")
    return saved


@app.get("/health")
def health(c=Depends(authenticate)):
    store=vector_store.get_vector_store()
    info={"backend":"qdrant","tenant":c.instance,"consumer_id":c.id,"environment":"dev",
          "config_hash":consumers.config_hash(c),"profile_hash":consumers.profile_hash(),
          "connection_hash":consumers.connection_hash(),"collection":None,"revision":None}
    try:
        state=snapshot(c);configured=state[0]
        info.update(configured_collection=configured["physical_index"] if configured and configured["instance"]==c.instance else None,
                    configured_revision=configured["revision"] if configured and configured["instance"]==c.instance else None)
        saved=selected(c,store,state)
        if not saved: return JSONResponse(status_code=503,content={**info,"status":"unconfigured"})
        info.update(collection=saved["physical_index"],revision=saved["revision"])
        if not store.index_exists(saved["physical_index"]): raise ValueError()
        report=store.describe_index(saved["physical_index"])
        if not report.has_passage_tensor or report.missing_core: raise ValueError()
        if store.scoped_record_count(saved["physical_index"],[c.instance]) is None: raise ValueError()
        return {**info,"status":"ok"}
    except (ValueError,sqlite3.Error,vector_store.VectorStoreError):
        return JSONResponse(status_code=503,content={**info,"status":"unavailable"})


@app.post("/search")
def search(body:Question,c=Depends(authenticate)):
    store=vector_store.get_vector_store()
    try:
        saved=selected(c,store)
        if not saved: raise ValueError()
        target=saved["physical_index"]
        with collection_lock("qdrant",store.url,target,shared=True):
            if selected(c,store)!=saved: raise ValueError()
            filters=all_of(Match("instance",c.instance),Match("query_enabled",True),
                           Match("is_reference",False) if body.exclude_reference else None)
            result=store.search(target,SearchQuery(text=body.q,mode="HYBRID",limit=body.limit,
                               alpha=body.alpha,rrf_k=body.rrf_k,ranking_method="rrf",filters=filters))
            return {**result,"collection":target,"backend":"qdrant","route_revision":saved["revision"]}
    except (ValueError,OSError,sqlite3.Error,vector_store.VectorStoreError) as exc:
        raise HTTPException(503,"DEV retrieval target could not be verified; retry after service recovery") from exc


if __name__=="__main__":
    import uvicorn
    uvicorn.run(app,host=os.environ.get("SEARCH_GATEWAY_BIND_HOST","127.0.0.1"),port=int(os.environ.get("SEARCH_GATEWAY_PORT","8027")))
