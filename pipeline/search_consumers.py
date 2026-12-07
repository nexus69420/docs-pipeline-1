"""Server-owned search-service definitions and credential-free observations.

Only managed DEV gateways can switch. External services (including PROD) are
observed through authenticated health reads; no control request is sent to them.
"""

import hashlib
import json
import os
import time
from typing import Literal
from urllib.parse import urlsplit

import httpx
from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from . import db, vector_store
from .instances import normalize_instance
from .services import index_creation


def digest(value):
    return hashlib.sha256(json.dumps(value,sort_keys=True,ensure_ascii=False).encode()).hexdigest()


class Consumer(BaseModel):
    model_config = ConfigDict(extra="forbid")
    id: str = Field(pattern=r"^[a-z0-9_\-]{1,60}$")
    label: str = Field(min_length=1,max_length=100)
    instance: str = Field(min_length=1,max_length=100)
    environment: Literal["dev","prod"]
    kind: Literal["managed","observed"]
    url: str = Field(min_length=1,max_length=500)
    token_env: str = Field(pattern=r"^[A-Z][A-Z0-9_]{0,99}$")
    protected_collection: str | None = Field(None,min_length=1,max_length=255)

    @field_validator("url")
    @classmethod
    def endpoint(cls,value):
        parsed=urlsplit(value)
        if parsed.scheme not in {"http","https"} or not parsed.hostname or parsed.username or parsed.password or parsed.query or parsed.fragment:
            raise ValueError("Use a server-owned HTTP(S) endpoint without credentials/query/fragment")
        return str(httpx.URL(value)).rstrip("/")

    @field_validator("instance")
    @classmethod
    def tenant(cls,value): return normalize_instance(value)

    @model_validator(mode="after")
    def policy(self):
        if self.environment=="prod" and (self.kind!="observed" or not self.protected_collection):
            raise ValueError("PROD is observation-only and requires a protected collection")
        return self


def definitions():
    try:
        raw=json.loads(os.environ.get("SEARCH_CONSUMERS_JSON","[]"))
        if not isinstance(raw,list) or len(raw)>8: raise ValueError()
        entries=[Consumer.model_validate(value) for value in raw]
        if len({c.id for c in entries})!=len(entries): raise ValueError()
        managed={c.url for c in entries if c.kind=="managed"}
        if any(c.url in managed for c in entries if c.environment=="prod"): raise ValueError()
        return entries
    except (ValueError,TypeError) as exc:
        raise ValueError("Search-service configuration is invalid; ask an operator to review it") from exc


def definition(consumer_id):
    return next((c for c in definitions() if c.id==consumer_id),None)


def config_hash(consumer): return digest(consumer.model_dump())
def profile_hash(): return digest(index_creation.profile())
def connection_hash(): return digest(vector_store.get_vector_store().url)


def route(consumer_id,conn=None):
    if conn is None:
        with db.get_connection() as connection: return route(consumer_id,connection)
    row=conn.execute("SELECT * FROM search_consumer_routes WHERE consumer_id=?",(consumer_id,)).fetchone()
    return dict(row) if row else None


def health_client():
    return httpx.Client(timeout=3,trust_env=False,follow_redirects=False)


def probe(consumer):
    """Fixed server URL, no redirects/proxy env, bounded response and no raw errors."""
    token=os.environ.get(consumer.token_env,"").strip()
    if len(token)<32: return {"state":"unavailable","reason":"Search-service credentials are not configured"}
    try:
        started=time.monotonic()
        with health_client() as client:
            with client.stream("GET",consumer.url+"/health",headers={"Authorization":"Bearer "+token}) as response:
                if response.status_code not in {200,503}: raise ValueError()
                body=bytearray()
                for part in response.iter_bytes():
                    body.extend(part)
                    if len(body)>16384 or time.monotonic()-started>4: raise ValueError()
                data=json.loads(body)
        if not isinstance(data,dict) or data.get("backend")!="qdrant" or data.get("tenant")!=consumer.instance: raise ValueError()
        collection=data.get("collection")
        if collection is not None and (not isinstance(collection,str) or not collection or len(collection)>255): raise ValueError()
        if collection and token in collection: raise ValueError()
        result={"state":"reported" if response.status_code==200 and collection else "unavailable",
                "collection":collection,"reason":None if response.status_code==200 else "Search service is not ready"}
        for key in ("consumer_id","environment"):
            if data.get(key) is not None:
                if not isinstance(data[key],str) or len(data[key])>60: raise ValueError()
                result["reported_"+key]=data[key]
        if consumer.kind=="managed":
            expected={"consumer_id":consumer.id,"environment":"dev","config_hash":config_hash(consumer),
                      "profile_hash":profile_hash(),"connection_hash":connection_hash()}
            if any(data.get(key)!=value for key,value in expected.items()): raise ValueError()
            if data.get("status") not in {"ok","unconfigured","unavailable"}: raise ValueError()
            result["gateway_status"]=data["status"]
            revision=data.get("revision")
            if revision is not None and (not isinstance(revision,str) or len(revision)>64): raise ValueError()
            result.update(identity_verified=True,revision=revision)
            for key,limit in (("configured_collection",255),("configured_revision",64)):
                value=data.get(key)
                if value is not None and (not isinstance(value,str) or not value or len(value)>limit or token in value): raise ValueError()
                result[key]=value
        return result
    except (httpx.HTTPError,ValueError,TypeError):
        return {"state":"unavailable","reason":"Search-service response could not be verified"}


def protections(instance):
    """Global external usage evidence; physical deletion crosses tenant scope.

    A service's owning tenant does not prove which physical collection it
    consumes. Check every configured observation and hide foreign identities.
    Called outside SQL transactions.
    """
    rows=[]
    for consumer in definitions():
        if consumer.kind!="observed": continue
        observed=probe(consumer)
        rows.append({"id":consumer.id,"label":consumer.label if consumer.instance==instance else "Other tenant search service",
                     "protected_collection":consumer.protected_collection,
                     "collection":observed.get("collection"),"state":observed["state"]})
    return rows
