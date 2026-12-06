"""Tenant-scoped, recoverable creation of additional Qdrant collections."""

import json
import logging
import os
from uuid import UUID, uuid4

from fastapi import HTTPException
from pydantic import BaseModel, ConfigDict, Field, StrictBool, field_validator

from .. import db, index_creation_state as state, vector_store
from ..auth.permissions import Permission
from . import access, indexes

_log = logging.getLogger(__name__)


class CreateIndex(BaseModel):
    model_config = ConfigDict(extra="forbid")
    instance: str = Field(min_length=1, max_length=100)
    name: str = Field(min_length=1, max_length=40)
    display_name: str = Field(default="", max_length=120)
    purpose: str = Field(default="", max_length=1000)
    on_disk_payload: StrictBool = True
    request_key: UUID

    @field_validator("instance")
    @classmethod
    def clean_instance(cls, value):
        value = value.strip().lower()
        if not value:
            raise ValueError("An explicit tenant is required")
        return value

    @field_validator("name")
    @classmethod
    def clean_name(cls, value):
        value = value.strip().lower()
        if not vector_store.is_valid_logical_index_name(value):
            raise ValueError("Use 1–40 lowercase letters, digits or underscores")
        return value

    @field_validator("display_name", "purpose")
    @classmethod
    def clean_text(cls, value):
        return value.strip()


def profile():
    return {
        "embedding_backend": os.environ.get("EMBEDDING_BACKEND", "fastembed").strip().lower(),
        "model": os.environ.get("EMBEDDING_MODEL", "intfloat/multilingual-e5-large").strip(),
        "embedding_url": os.environ.get("EMBEDDING_URL", "").strip(),
        "dimension_config": os.environ.get("EMBEDDING_DIM", "1024").strip(),
        "normalize": os.environ.get("EMBEDDING_NORMALIZE", "false").strip().lower() not in {"0", "false", "no", "off"},
        "sparse_model": os.environ.get("SPARSE_EMBEDDING_MODEL", "Qdrant/bm25").strip(),
    }


def managed_tenants(user):
    scope = access.instance_scope_for_user(user)
    return [row for row in db.list_tenants() if (
        (scope is None or row["id"] in scope)
        and bool(user.permissions_in(row["id"]) & {Permission.PIPELINE, Permission.ADMIN})
    )]


def options(user):
    return {
        "enabled": vector_store.vector_store_backend() == "qdrant",
        "backend": vector_store.vector_store_backend(), "embedding_model": profile()["model"],
        "tenants": [{"instance": row["id"], "display_name": row["display_name"] or row["id"]}
                    for row in managed_tenants(user) if row["status"] == "active"],
    }


def public(record):
    return {key: record[key] for key in (
        "id", "instance", "name", "display_name", "purpose", "physical_index",
        "backend", "status", "error_message", "created_at", "updated_at",
    )} | {"on_disk_payload": bool(record["on_disk_payload"]), "embedding_model": json.loads(record["profile_json"])["model"],
          "registration_active":record.get("registration_status") == "active"}


def visible(operation_id, user):
    record = state.get(operation_id)
    if not record:
        raise HTTPException(404, "Creation request not found")
    access.assert_can_manage_indexes(user, record["instance"])
    return record


def recent(user):
    return [public(row) for row in state.recent([row["id"] for row in managed_tenants(user)])]


def _assert_active(user, instance):
    tenant = access.assert_can_manage_indexes(user, instance)
    row = db.get_tenant(tenant)
    if not row:
        raise HTTPException(404, "Tenant not found")
    if row["status"] != "active":
        raise HTTPException(409, "Index creation requires an active tenant")
    return tenant


def create(payload: CreateIndex, user):
    tenant = _assert_active(user, payload.instance)
    request_key = str(payload.request_key)
    previous = state.for_key(tenant, request_key)
    if previous:
        if any(previous[key] != value for key, value in {
            "name": payload.name, "display_name": payload.display_name,
            "purpose": payload.purpose, "on_disk_payload": int(payload.on_disk_payload),
        }.items()):
            raise HTTPException(409, "This request key belongs to different inputs; check recent creation requests")
        return resume(previous["id"], user)
    if vector_store.vector_store_backend() != "qdrant":
        raise HTTPException(409, "Managed creation is available for the Qdrant backend")
    store = vector_store.get_vector_store()
    operation_id = uuid4().hex
    # Unpredictable operation suffix avoids reusing a historical/unregistered
    # collection whose name happens to resemble the tenant's logical name.
    physical = indexes.physical_for_backend(f"{indexes.new_marqo_index_name(tenant, payload.name)}-{operation_id}")
    if not physical or len(physical) > 255 or any(char in physical for char in ("/", "\x00")):
        raise HTTPException(409, "The configured collection namespace cannot produce a valid target")
    record = {
        "id": operation_id, "instance": tenant, "name": payload.name,
        "display_name": payload.display_name, "purpose": payload.purpose,
        "request_key": request_key, "requested_by": user.user_id,
        "backend": "qdrant", "backend_url": store.url, "physical_index": physical,
        "profile_json": json.dumps(profile(), sort_keys=True),
        "on_disk_payload": int(payload.on_disk_payload),
        "created_at": state.stamp(), "updated_at": state.stamp(),
    }
    try:
        state.reserve(record)
    except ValueError as exc:
        # A concurrent replay may have reserved the same idempotency key.
        if state.for_key(tenant, request_key):
            return create(payload, user)
        raise HTTPException(409, str(exc)) from exc
    return resume(operation_id, user)


def resume(operation_id, user):
    record = visible(operation_id, user)
    _assert_active(user, record["instance"])
    try:
        with state.operation_lock(operation_id):
            record = state.get(operation_id)
            if record["status"] == "completed":
                return public(record)
            if vector_store.vector_store_backend() != record["backend"]:
                raise ValueError("Pipeline backend changed; creation was not redirected")
            store = vector_store.get_vector_store()
            if store.url != record["backend_url"] or profile() != json.loads(record["profile_json"]):
                raise ValueError("Pipeline connection or embedding setup changed; operator review is required")
            # A mapping change must not redirect either creation or its future
            # logical-index reads to an existing collection.
            if indexes.physical_for_backend(record["physical_index"]) != record["physical_index"]:
                raise ValueError("Collection mapping changed; creation was not redirected")
            state.set_status(operation_id, "creating")
            aliases = store.list_index_aliases()
            for row in db.index_inventory_snapshot([])["registry"]:
                mapped = indexes.physical_for_backend(row["marqo_index"])
                if aliases.get(mapped, mapped) == record["physical_index"]:
                    if row.get("creation_id") != operation_id:
                        raise ValueError("The target is already registered; operator review is required")
            if record["physical_index"] in aliases:
                raise ValueError("The target name is already a backend alias; refusing to adopt it")
            exists = store.index_exists(record["physical_index"])
            if exists:
                if store.index_creation_token(record["physical_index"]) != operation_id:
                    raise ValueError("The existing collection does not belong to this request; refusing to adopt it")
            else:
                store.create_owned_index(record["physical_index"], operation_id, on_disk_payload=bool(record["on_disk_payload"]))
            if store.get_stats(record["physical_index"]).get("numberOfDocuments") != 0:
                raise ValueError("The unregistered collection contains records; operator review is required")
            store.ensure_owned_index(record["physical_index"], operation_id, on_disk_payload=bool(record["on_disk_payload"]))
            return public(state.register(record))
    except state.CreationBusy as exc:
        raise HTTPException(409, str(exc)) from exc
    except ValueError as exc:
        # Ownership/config conflicts are explicit blocks, never an invitation
        # to delete, overwrite, adopt, or route around the conflicting target.
        state.set_status(operation_id, "blocked", str(exc))
    except vector_store.VectorStoreError:
        state.set_status(operation_id, "needs_retry", "Backend creation or verification was not confirmed. Retry this saved request; do not create a replacement.")
    except Exception as exc:
        # SQL commit/response failures can occur after backend creation. Keep
        # the receipt and marked collection for idempotent recovery, not cleanup.
        _log.error("Index creation %s registration not confirmed (%s)", operation_id, type(exc).__name__)
        state.set_status(operation_id, "needs_retry", "Registration was not confirmed. Retry this saved request to check its outcome.")
    return public(state.get(operation_id))
