# Document Ingestion Pipeline — API Contracts

HTTP contracts for APIs used in the **document ingestion pipeline** control
plane (`pipeline/app.py`, `pipeline/routers/`, and `pipeline/services/`). Base
URL in local compose is typically
`http://localhost:8001`. The operator UI calls the same routes via same-origin
`/api`.

Interactive OpenAPI is also available from the running API at `/docs`
(Swagger) and `/redoc`.

**Core ingest sections:** §§3–9 and §13 (upload → review → ingest → soft-delete).  
**Adjacent ops:** §§10–12 (search settings, Marqo admin, ops queue).

Flow design: [`ingestion-pipeline-design.md`](ingestion-pipeline-design.md).  
Pydantic models: `pipeline/models.py`.

---

## 1. Conventions

### Auth

| Mode | Behavior |
|---|---|
| `AUTH_DISABLED=true` (default) | No Bearer token required; synthetic local admin |
| Auth enabled | `Authorization: Bearer <access_token>` (Keycloak JWT) |

Permissions used below (when auth is on):

| Permission | Typical roles |
|---|---|
| `upload` | content_curator, admin, master_admin |
| `review` | content_curator, admin, master_admin |
| `pipeline` | content_curator, admin, master_admin |
| `search` | viewer and above |
| `admin` | admin, master_admin |
| `manage_users` | admin, master_admin |

### Path identity

Almost all document routes use **`workflow_id`** (Temporal / SQLite primary
key), **not** `document_id`. Clients should store `workflow_id` from upload /
register responses.

### Common response: `DocumentSummary`

```json
{
  "document_id": "md5-content-hash",
  "canonical_document_id": "md5-content-hash",
  "workflow_id": "…",
  "filename": "report.pdf",
  "display_name": null,
  "source_filename": "report.pdf",
  "source_manifest_name": null,
  "source_file_fingerprint": "md5-content-hash",
  "authoritative": false,
  "instance": "default",
  "stage": "registered",
  "page_count": 0,
  "chunk_count": 0,
  "error_message": null,
  "created_at": "2026-07-22T10:00:00",
  "updated_at": "2026-07-22T10:00:00",
  "reindex_required": false,
  "reindex_reason": null,
  "available_actions": ["approve_ocr"]
}
```

### Stages (`stage` enum)

`registered` · `ocr_processing` · `ocr_review` · `translation_processing` ·
`translation_review` · `chunking` · `chunk_review` · `ready_for_ingestion` ·
`ingesting` · `completed` · `failed`

### Errors

| Status | Meaning |
|---:|---|
| 400 | Bad input / invalid state for action |
| 401 / 403 | Auth / permission / tenant scope |
| 404 | Document or chunk not found |
| 429 | Rate limit (uploads / batch) |

---

## 2. Health

### `GET /health`

No auth.

```json
{ "status": "ok", "temporal_connected": true }
```

### `GET /auth/me`

Current caller (or synthetic admin when auth disabled).

```json
{
  "user_id": "…",
  "username": "…",
  "email": "…",
  "roles": ["master_admin"],
  "permissions": ["upload", "review", "pipeline", "search", "admin", "manage_users"],
  "instances": [],
  "envs": [],
  "auth_disabled": true
}
```

---

## 3. Start ingestion

### `POST /upload`

Upload a file and start `DocumentPipelineWorkflow`.

- **Permission:** `upload`
- **Content-Type:** `multipart/form-data`
- **Rate limit:** upload limiter (default 10/min/IP)

| Field | In | Type | Default | Notes |
|---|---|---|---|---|
| `file` | form | file | required | Allowed extensions (pdf, images, office, sheets, …) |
| `auto_approve` | query | bool | `false` | Skip review waits |
| `stop_after_ocr` | query | bool | `false` | Temporal ends at `ocr_review` (no approve wait) |
| `chunk_size` | query | int | `450` | Chunking hint |
| `chunk_overlap` | query | int | `128` | |
| `min_tokens` | query | int | `100` | |
| `index_name` | query | string | `documents-index` | Target Marqo index name |
| `instance` | query | string | `""` | Tenant; resolved from token / defaults when empty |

**PDF validation (`.pdf` only, before MinIO / workflow start):**

1. Magic bytes must start with `%PDF-` → else `400`  
   (`Invalid PDF file: file does not have valid PDF header`)
2. File must be structurally readable by `pypdf` → else `400`  
   (`Invalid PDF file: file is not a structurally readable PDF`)

Non-PDF uploads are extension-checked only (unchanged).

**Response:** `DocumentSummary`

#### Ingest dedup (shared with `POST /documents`)

Both ingest doors use the same helper (`services.documents.dedup_or_none`).
They are **not** merged into one HTTP endpoint.

| Situation | HTTP | Body |
|---|---|---|
| Same path-derived ``workflow_id`` already has a live SQLite row **and** a queryable Temporal workflow | **200** | `DocumentSummary` with **`duplicate: true`** (existing run; no new Temporal start) |
| Same tenant + same content hash (``document_id`` / ``source_file_fingerprint``) on a **live** (not soft-deleted) row, even with a different filename/path | **200** | `DocumentSummary` with **`duplicate: true`** for that existing ``workflow_id`` (SQLite is enough; Temporal overlay is optional). Prefer ``completed`` if several live rows share the hash. No new Temporal start. Concurrent first-time uploads of the same bytes are serialized by ``document_live_fingerprints`` (a unique reservation independent of historical ``documents`` duplicates). The losing INSERT returns this same duplicate envelope for the winning row. Soft-deleted rows release their reservation so a fresh ingest can claim the hash. |
| Soft-deleted row with the same hash **or** the same path-derived ``workflow_id`` | **200** | new `DocumentSummary` with `duplicate: false` (fresh ingest, new ``*-rerun-*`` id). Soft-deleted is never a duplicate hit, even if Temporal still answers. |
| Same hash in a **different** tenant | **200** | new `DocumentSummary` with `duplicate: false` |
| No SQLite row and Temporal does not answer for that id | **200** | new `DocumentSummary` with `duplicate: false` (stable workflow id) |
| No SQLite row but Temporal still answers (orphan after SQLite purge) | **200** | new `DocumentSummary` with `duplicate: false` (fresh `*-rerun-*` id) |

Source identity is **two keys**, checked in order, on both ingest doors:

1. Path-derived ``workflow_id`` (``POST /upload``: tenant + content hash + filename in the MinIO object path; ``POST /documents``: allowed filepath).
2. Content fingerprint: same tenant + same file bytes (`source_file_fingerprint` / `document_id`).

``POST /upload`` claims the live fingerprint in SQLite **before** writing to MinIO so a hit (including a lost concurrent race) does not store a second object.

---

### `POST /documents`

Register a **server-side filepath** and start the pipeline.

- **Permission:** `upload`
- **Body:**

```json
{ "filepath": "/allowed/path/to/file.pdf" }
```

Same query params as upload (except `file`): `auto_approve`, `stop_after_ocr`,
`chunk_size`, `chunk_overlap`, `min_tokens`, `index_name`, `instance`.

Path must be under `ALLOWED_FILE_PATHS`.

**Response:** `DocumentSummary`

Dedup contract: same as [`POST /upload`](#post-upload) (`200` +
`duplicate: true` on a live hit).

---

### `POST /documents/batch`

Start a workflow for each supported file in a **server directory**.

- **Permission:** `upload`
- **Rate limit:** `5/minute`
- **Body:**

```json
{ "directory": "/allowed/path/to/folder" }
```

Same query flags as register (`auto_approve`, `stop_after_ocr`, chunk params,
`instance`).

**Response:** `DocumentSummary[]`

---

## 4. List & inspect documents

### `GET /documents`

- **Auth:** any authenticated user (`CurrentUser`); results scoped by caller
  `instances` when auth is on
- **Query:**

| Param | Type | Default |
|---|---|---|
| `stage` | stage enum | omit = all |
| `limit` | int | `100` (max `500`) |
| `offset` | int | `0` |

- **Headers (optional):**
  - `X-Include-Demo: true`
  - `X-Include-Disabled: true`

**Response:** `{ items: DocumentSummary[], total, limit, offset }`

### `GET /documents/summary` · `GET /documents/cohorts`

Cohort / summary counts for ops dashboards. Auth: `CurrentUser`.

### `GET /documents/{workflow_id}`

Full detail (`DocumentDetail`). Auth: document access for caller.

### Other inspect routes

| Method | Path | Notes |
|---|---|---|
| `GET` | `/documents/{workflow_id}/runtime` | SQLite + Temporal snapshot. Additive `progress` (see below). |
| `GET` | `/documents/{workflow_id}/artifacts` | Artifact metadata list |
| `GET` | `/documents/{workflow_id}/artifacts/{artifact_id}` | Single artifact metadata |
| `GET` | `/documents/{workflow_id}/artifacts/{artifact_id}/content` | Stream bytes |
| `GET` | `/documents/{workflow_id}/jobs` | Job history |
| `GET` | `/documents/{workflow_id}/stage-io` | Stage I/O for ops UI |
| `GET` | `/documents/{workflow_id}/allowed-actions` | Stage actions for caller |
| `GET` | `/documents/{workflow_id}/graph` | `DocumentGraph` |
| `GET` | `/documents/{workflow_id}/error-details` | Failure details |
| `GET` | `/documents/{workflow_id}/pdf` | PDF preview stream. Prefers a live (not `purged_at`) `normalized_pdf`; otherwise the original file when it is already a PDF. |
| `GET` | `/pipeline/stages` | Static `PIPELINE_STAGES` list |

`GET /documents/{workflow_id}/runtime` always includes `progress`. The value is `null` when `LIVE_PROGRESS_UI_ENABLED` is off (default), Temporal is down, `describe()` fails, or the document is in a review/terminal stage. When set, it is assembled from SQLite finished-work counters plus the pending-activity heartbeat already returned by Temporal `describe()` — the UI must not call Temporal, and `GET /documents` must not `describe()` per row.

```json
{
  "progress": {
    "phase": "ocr",
    "done": 120,
    "total": 500,
    "unit": "pages",
    "last_updated_at": "2026-08-27T12:00:00",
    "source": "sqlite|heartbeat|mixed",
    "stale": false
  }
}
```

`total` may be omitted/`null` when unknown (do not treat that as 100%). `chunking_progress` on the same payload is unchanged.

---

## 5. Review gates (approvals)

All single-document approvals **signal** the running Temporal workflow.
Permission: `review`. **No request body.**

| Method | Path | Signal | Expected stage | Response |
|---|---|---|---|---|
| `POST` | `/documents/{workflow_id}/approve-ocr` | `approve_ocr` | `ocr_review` | `{"approved":"ocr","workflow_id":"…"}` |
| `POST` | `/documents/{workflow_id}/approve-translation` | `approve_translation` | `translation_review` | `{"approved":"translation","workflow_id":"…"}` |
| `POST` | `/documents/{workflow_id}/approve-chunks` | `approve_chunks` | `chunk_review` | `{"approved":"chunks","workflow_id":"…"}` |
| `POST` | `/documents/{workflow_id}/approve-ingestion` | `approve_ingestion` | `ready_for_ingestion` | `{"approved":"ingestion","workflow_id":"…"}` |

There is **no** `bulk/approve-ingestion`.

### Bulk

| Method | Path | Permission |
|---|---|---|
| `POST` | `/documents/bulk/approve-ocr` | `review` |
| `POST` | `/documents/bulk/approve-translation` | `review` |
| `POST` | `/documents/bulk/approve-chunks` | `review` |
| `POST` | `/documents/bulk/reindex` | `pipeline` |

**Body (`BulkWorkflowActionRequest`)**

```json
{
  "workflow_ids": ["wf-1", "wf-2"],
  "dry_run": false
}
```

**Response (`BulkWorkflowActionResponse`)**

```json
{
  "action": "approve_ocr",
  "dry_run": false,
  "requested": 2,
  "succeeded": 1,
  "failed": 1,
  "results": [
    { "workflow_id": "wf-1", "ok": true, "action": "approve_ocr", "message": "…" },
    { "workflow_id": "wf-2", "ok": false, "action": "approve_ocr", "message": "…" }
  ]
}
```

---

## 6. Pages (OCR / translation review)

### `GET /documents/{workflow_id}/pages`

List pages.

### `GET /documents/{workflow_id}/pages/{page_num}`

Single page (`page_num` 1-indexed).

### `PATCH /documents/{workflow_id}/pages/{page_num}`

Permission: `review`.

**Body (`PageUpdate`) — all optional**

```json
{
  "edited_markdown": "…",
  "is_reviewed": true,
  "reviewer_notes": "…",
  "edited_translation": "…",
  "translation_reviewed": true,
  "translation_notes": "…"
}
```

### `POST /documents/{workflow_id}/pages/{page_num}/reset`

Reset page edits toward original OCR/translation. Permission: `review`.

### `GET /documents/{workflow_id}/export/markdown`

Export reviewed markdown.

---

## 7. Chunks (chunk review)

### `GET /documents/{workflow_id}/chunks`

| Query | Type | Default |
|---|---|---|
| `include_excluded` | bool | `false` |

### `GET /documents/{workflow_id}/chunks/{chunk_num}`

Single chunk (1-indexed).

### `PATCH /documents/{workflow_id}/chunks/{chunk_num}`

Permission: `review`.

**Body (`ChunkUpdate`) — all optional**

```json
{
  "edited_text": "…",
  "is_reviewed": true,
  "is_excluded": false,
  "reviewer_notes": "…",
  "domain_tags": ["crop:wheat", "topic:irrigation"]
}
```

**Exclude semantics**

- Setting `is_excluded: true` when the document `stage` is `completed` also
  removes that chunk from Marqo
- Marks reindex / dirty as needed for later republish

### `PUT /documents/{workflow_id}/chunks/{chunk_num}/tags`

```json
{ "tags": ["crop:wheat", "region:gujarat"] }
```

### `POST /documents/{workflow_id}/chunks/{chunk_num}/reset`

Reset chunk text/review flags toward original.

### `POST /documents/{workflow_id}/auto-tag-chunks`

Re-run automatic domain tagging. Permission: `review`.

### `GET /documents/{workflow_id}/export/chunks`

Export chunks (optional `include_excluded`).

### `GET /chunks/search`

SQLite-first chunk search across documents. Permission: `search`.

### `GET /taxonomy/domain-tags`

Taxonomy for tag editors.

### `GET /provenance/chunk`

Resolve chunk provenance (query params — see OpenAPI).

---

## 8. Retry, reingest, reconcile

Permission: `pipeline` unless noted.

| Method | Path | Effect / notes |
|---|---|---|
| `POST` | `/documents/{workflow_id}/retry-ocr` | Starts `OcrOnlyWorkflow`. Query: `force` (bool, default false), `discard_edits` (bool, default false; requires `force=true`). **Resume** (`force=false`): skip pages already in SQLite. **Force** (`force=true`): clear pages, re-OCR, keep prior MinIO `ocr_pages_json`; preserve page edits unless `discard_edits=true`. Audited as `force_ocr` (resume as `retry_ocr`) with `actor` and `scope`. Force invalidates chunk/index state up front, so reingest is refused with `409` until chunking rebuilds the chunk set. |
| `POST` | `/documents/{workflow_id}/retry-translation` | Starts `TranslationOnlyWorkflow`; query: `force_retranslate` (default `false`, skips pages that already have `translated_markdown`) |
| `POST` | `/documents/{workflow_id}/retry-chunking` | Starts `ChunkingOnlyWorkflow`; query: `chunk_size`, `chunk_overlap`, `min_tokens` |
| `POST` | `/documents/{workflow_id}/reingest` | Starts `ReingestionWorkflow`; query: `index_name` |
| `POST` | `/documents/{workflow_id}/retry-ingestion` | Alias of reingest |
| `POST` | `/documents/{workflow_id}/mark-reindex-required` | Body: `{ "reason": "…" }` optional |
| `POST` | `/documents/{workflow_id}/clear-reindex-required` | Clears dirty flag |
| `POST` | `/documents/{workflow_id}/reconcile` | Materialized + Temporal sync. Does **not** mark `failed` when Temporal is missing or unqueryable. |
| `POST` | `/documents/reconcile` | Bulk reconcile (same guard). Returns `checked` plus `updated` / `still_running` / `skipped` / `errors`; every checked document lands in exactly one bucket, so the four always sum to `checked`. `skipped` covers Temporal missing, unqueryable or unreachable. |

**Bulk reconcile response**

```json
{
  "checked": 4,
  "updated": 1,
  "still_running": 1,
  "skipped": 1,
  "errors": 1,
  "details": [
    {"workflow_id": "wf-a", "action": "materialized_state_reconciled", "to": "chunk_review"},
    {"workflow_id": "wf-b", "action": "no_change", "stage": "chunking"},
    {"workflow_id": "wf-c", "action": "temporal_not_found", "reason": "workflow_not_found"},
    {"workflow_id": "wf-d", "action": "error", "reason": "..."}
  ]
}
```

`updated` covers `materialized_state_reconciled` and `stage_synced`. `skipped` covers `temporal_not_found` and `temporal_unavailable`. Unknown actions count as `errors`. The per-document route returns one of those `details` objects, not the summary.

**Typical retry response**

```json
{
  "workflow_id": "original-wf-id",
  "status": "started",
  "retry_workflow_id": "original-wf-id-retry-ocr-1710000000",
  "force": false,
  "discard_edits": false,
  "force_retranslate": false
}
```

(`force` / `discard_edits` are present on OCR retry responses; `force_retranslate` on translation retry. Other retry endpoints omit them.)

**Reingest response**

```json
{
  "workflow_id": "original-wf-id",
  "reingest_workflow_id": "original-wf-id-reingest-1710000000",
  "chunk_count": 12,
  "status": "started"
}
```

Requires at least one non-excluded chunk in SQLite (else `400`).

---

## 9. Document soft-delete / restore / demo

### `DELETE /documents/{workflow_id}`

Soft-delete document. Permission: `admin`.

| Query | Type | Default | Notes |
|---|---|---|---|
| `remove_from_search` | bool | `true` | Remove all chunks from Marqo |
| `purge_artifacts` | bool | `false` | Delete listed MinIO objects after disable. Default keeps blobs so restore still has sources. |

**Effects**

1. Cancel running Temporal workflow if possible
2. Optionally remove chunks from Marqo (fail-closed: disable is not flipped if this fails). Every recorded `document_index_status` index is purged, not only the currently resolved physical index; a row is marked `removed` only after that index's purge succeeds.
3. Set `is_disabled=true` in SQLite, turn queries off, exclude chunks
4. Report artifact GC plan; apply MinIO deletes only if `purge_artifacts=true`

SQLite history is retained. MinIO objects are retained unless `purge_artifacts=true`.
There is no HTTP hard-delete. `db.delete_document` refuses a documents-row-only
delete; pass `cascade=True` to drop child SQLite rows after MinIO artifacts
have `purged_at` (unpurged `minio://` objects refuse the cascade).

**Response** includes `artifact_purge` (`apply`, `would_purge` / `purged`,
`retained`, `already_purged`, `errors`, plus `*_count` fields).

---

### `POST /documents/{workflow_id}/purge-artifacts`

Artifact GC for a **soft-deleted** document. Permission: `admin`.

| Query | Type | Default | Notes |
|---|---|---|---|
| `apply` | bool | `false` | Dry-run unless true. Destructive apply is explicit. |

Live (not disabled) documents return HTTP 400. Non-MinIO URIs are retained.
Already-purged rows are skipped (idempotent). SQLite artifact metadata stays
with `purged_at` set. CLI equivalent: `scripts/purge_document_artifacts.py`
(`--apply` to delete). Orphan inventory (read-only): `scripts/report_sqlite_orphans.py`.

---

### `POST /documents/{workflow_id}/restore`

Clear `is_disabled` only. Does **not** automatically re-index Marqo — use
reingest. Permission: `admin`.

```json
{
  "workflow_id": "…",
  "restored": true
}
```

---

### `POST /documents/{workflow_id}/demo`

Mark / unmark demo document. Permission: `admin`.

| Query | Type | Default |
|---|---|---|
| `is_demo` | bool | `true` |

```json
{ "workflow_id": "…", "is_demo": true }
```

---

## 10. Marqo / search (adjacent)

| Method | Path | Notes |
|---|---|---|
| `GET` | `/documents/{workflow_id}/marqo` | Live search status vs SQLite. **Read-only** (does not upsert `document_index_status`). Pages until empty; HTTP 502 if Marqo's offset cap would truncate. Adds `pipeline_stage` and `search_available` (independent of `stage`). Prefers recorded `marqo_doc_id` from index status. Uses the same restricted tenant filter as search (fail-closed on indexes without `instance`). |
| `GET` | `/documents/{workflow_id}/marqo/chunks` | Same retrieval as status; returns `hits` only |
| `POST` | `/marqo/search` | Search index; permission `search`. Restricted callers are tenant-filtered when the index has `instance`. If it does not, search is **fail-closed** (empty hits, `effective_config.tenant_scope=blocked_legacy_index`) unless `ALLOW_UNSCOPED_LEGACY_SEARCH=true`. |
| `GET` | `/marqo/indexes/summary` · `…/settings` · `…/stats` | Index introspection |
| `GET` | `/indexes` | Backend-neutral collection inventory; permission `search`, filtered again to search-enabled tenant memberships. Combines empty registrations, assigned SQL documents, historical receipts and backend discovery. Groups configured mappings and native Qdrant aliases by physical collection. |
| `GET` | `/indexes/detail?name=…&limit=50&offset=0&q=…` | Canonical physical name from inventory; same access boundary, 404 for unowned targets. Includes paginated pipeline document metadata and a credential-free live schema view. `limit` 1–100, nonnegative `offset`, optional filename/title/workflow filter. |
| `GET` | `/admin/index/schema` | Admin schema check |
| `POST` | `/admin/index/create` | Admin create helper |
| `GET` | `/admin/ingest-info` | Ingest config snapshot |

Prefer live OpenAPI for `POST /marqo/search` body keys; server merges search
settings defaults.

The inventory reports SQL assignments, current chunks, cached indexing receipts
and live backend record totals separately. Duplicate workflow receipts across
aliases use the latest indexed receipt, not their sum. SQL counts include demo
and disabled documents; they are not a content parity check. Backend failure is
unknown/unavailable, not zero. Whole-collection totals and settings are withheld
when a restricted caller's exclusive ownership cannot be established. Only the
existing data-unrestricted local operator can discover unregistered collections;
a realm `master_admin` does not acquire tenant data access. This covers the
configured backend connection, not every external backend or chat/voice consumer.
For restricted Qdrant callers, a live tenant-stamp check also rejects untracked
foreign or unstamped records before exposing collection metadata. Returned counts
use the authorised tenant filter, so a concurrent foreign insert cannot leak
through a later global count. Legacy backends without this proof withhold global
metadata. Configured physical search/backend defaults are labelled alongside
tenant and prepared-import defaults.

Collection detail search uses the existing `/marqo/search` endpoint with an
explicit authorised `instance`/logical `index` and optional
`expected_physical_index`. When supplied, the server resolves native aliases,
rejects routing drift with 409 before retrieval, and queries the verified
physical collection. Existing search requests without this field are unchanged.
Metadata inspection does not load embedding models or modify index settings.
Alias resolution is rechecked even when the stored name matches the expected
physical name: a deleted collection name may have been reused as an alias. The
workbench disables search when a registered destination cannot be verified.

The Indexes page also shows per-service DEV/PROD retrieval targets. PROD is
observation-only; managed DEV switching uses separate admin-only, previewed
operations and a gateway that shares approved SQL routing state. It does not
change ingestion defaults. See [the routing contract and deployment boundary](SEARCH_ROUTING.md).

### Managed index creation (Qdrant)

`/indexes/new` creates an **additional empty collection**, with optional display
name/purpose and a supported metadata-storage choice. It uses the configured
embedding model and passage schema. It does not copy/ingest documents, change
defaults, or change prepared-import/chat/voice routing. Changing the tenant
default uses the separate verified management flow below.

| Method | Path | Notes |
|---|---|---|
| `GET` | `/indexes/create-options` | Current backend/model and active tenants where the caller has `pipeline`/`admin`. |
| `POST` | `/indexes` | Body: `{instance, name, display_name?, purpose?, on_disk_payload?, request_key}`. Explicit tenant, logical name `[a-z0-9_]{1,40}`, and a client-generated UUID request key. Extra fields, arbitrary URLs/models/settings and non-boolean storage flags are rejected. |
| `GET` | `/indexes/creations` | Up to 50 recent persisted requests for tenants the caller can manage. |
| `GET` | `/indexes/creations/{id}` | Tenant-scoped receipt; private connection/profile fields are never returned. |
| `POST` | `/indexes/creations/{id}/retry` | Recheck and finish the same saved operation. Concurrent execution returns 409; completed requests are idempotent. |

These routes require `pipeline`, checked again in the acting tenant. Curators and
tenant admins can create; viewers and platform-only `master_admin` accounts
cannot. The tenant must remain active through registration. Creation is currently
Qdrant-only; fresh-tenant bootstrap remains separate, and existing-tenant default
selection uses the verified management flow below.

The server reserves a durable request and an unpredictable physical name before
backend work. Qdrant collection creation atomically saves an operation marker
(requires collection metadata support, tested on Qdrant 1.19.1). Retries can finish
only that marked collection; unowned, nonempty or already registered targets and
native aliases are blocked. Required payload indexes, vector schema and the
chosen storage setting must pass readback before SQL publishes a registration.
Registration, a success receipt and an audit record commit together, without
changing any existing default or document assignment.

`201` with `status=completed` confirms publication. An uncertain backend/SQL
outcome returns `202` with a saved `needs_retry` or `blocked` receipt, not an active
index. A marked backend collection may remain while registration is unconfirmed;
the UI shows it in recent requests and offers recovery. It never silently deletes
or adopts collections to recover. Reuse the same request key after an ambiguous
response; changing inputs for that key returns 409. Backend URL/model/mapping
drift blocks retries rather than redirecting them. Credentials stay server-side.

`index_creations` and index display/purpose/creation-ID fields are additive SQLite
state. API instances must share the existing SQLite volume and its POSIX lock
directory (`.<database-name>-index-locks`); no SQL writer transaction is held over
a backend call. Listing receipts is read-only and never retries operations.

Creation receipts remain historical after removal. `registration_active=false`
means the original creation completed but its registration is no longer active;
retrying that completed request does not recreate it.

### Previewed index editing and removal (Qdrant)

The collection detail page manages an explicit tenant/logical registration.
Display name and purpose are editable; the supported physical setting is
`on_disk_payload`. Embedding models, vector layouts, backend URLs and physical
names cannot be changed here. A different model requires a separately rebuilt
and verified collection.

| Method | Path | Notes |
|---|---|---|
| `GET` | `/indexes/search-targets` | Search-enabled tenant registrations and their verified physical destinations. The workbench initially selects a tenant default; only the existing unrestricted operator can enter a custom physical target. |
| `GET` | `/tenants/{instance}/indexes/{name}/management` | Exact acting-tenant edit/admin capabilities and up to 25 saved operation receipts. Viewers receive read-only controls. |
| `POST` | `/tenants/{instance}/indexes/{name}/management/preview` | Body: `{action, display_name?, purpose?, on_disk_payload?}`. Actions: `edit`, `set_default`, `unregister`, `delete`. Edit fields cannot be combined with another action. Extra fields and non-boolean storage flags are rejected. |
| `GET` | `/indexes/operations/{id}` | Tenant-scoped persisted receipt, impact and blockers; no private connection settings. |
| `POST` | `/indexes/operations/{id}/confirm` | Body: `{confirmation, external_usage_checked?}`. Exact logical name for default/unregister; exact physical name for deletion. Removal also requires explicit confirmation that external consumers were checked. Edit does not need typed confirmation. |
| `POST` | `/indexes/operations/{id}/refresh-preview` | Reverify an existing operation against current SQL/backend evidence, retaining any deletion fence. Requires a fresh confirmation before applying. |

Edits require `pipeline`/`admin` in the acting tenant. Default changes and both
removal actions require tenant `admin`. A role in another tenant or platform-only
`master_admin` grants no additional tenant-data access. Legacy Marqo operations
retain their existing behavior; these new managed actions are Qdrant-only.

Every action starts with a saved preview. Physical changes verify live payloads,
ownership, aliases, registrations and known pipeline consumers. Confirm rechecks
the evidence and blocks drift; previews expire after 15 minutes. Storage changes
and physical deletion require an exclusive, matching pipeline creation marker.
Unmarked legacy/unregistered collections cannot be physically deleted here.

`set_default` is a promotion of an already populated destination, not a copy or
rebuild. It checks exact current SQL chunk IDs/text/tags/reference flags and
visibility in the destination, including documents with an unset index and
documents explicitly assigned to the old default. Missing/stale/excluded or
unexpected document records, unfinished work and conflicting pinned prepared
imports block promotion. All affected document assignments and default flags
then commit together. Existing source vectors are retained. This changes
pipeline ingestion and the workbench's default selection; external chat/voice
routes and environment-pinned prepared-import destinations are not changed.

`unregister` removes only the logical registration and retains backend contents.
`delete` removes the physical collection only after assigned documents and
active/default/shared/aliased/known-consumer references have been reconciled.
SQL documents and chunks are retained. External consumers cannot be discovered
automatically; the confirmation is an operator check, not a claim of complete
network-wide discovery. The old Qdrant force-delete, tenant cascade-delete and
admin recreate paths cannot bypass this flow.

Existing Qdrant tenant adoption and additional-index creation do not implicitly
select a default. Ingestion respects the selected default and cannot replace it
by auto-provisioning a logical `default` index. If registrations exist without a
default, choose an explicit index or have a tenant admin promote one. Fresh
tenant bootstrap remains supported. Historical document purges treat a
confirmed-deleted, still-absent collection as already purged; all recreation
remains fenced.

Receipts use `checking`, `preview`, `blocked`, `running`, `needs_retry` and
`completed`. A successful HTTP response alone does not prove completion: inspect
`status`. Only verified backend deletion removes the SQL registration. A lost
response retains the registration and a durable collection/logical-name fence;
reload the detail page and recover the saved operation. Recheck can finish SQL
cleanup after backend deletion has already succeeded. Completed confirms are
idempotent. Unregister/delete permanently retire the logical name to prevent
old jobs from recreating it; create a new logical name for a new destination.
Restart preserves these fences and does not bootstrap a deliberately emptied,
retired registry. Recovery audit records identify both the requesting user and
the admin who completed the action.

`index_operations`, `index_tombstones` and `index_retired_bindings` are additive
SQLite state. Deploy the API and **all Qdrant-writing workers together**, sharing
the SQLite volume and its POSIX collection-lock directory
(`.<database-name>-collection-locks`). These writers reject durable physical
deletion fences before writes or automatic recreation. Older independent
writers/direct Qdrant clients do not participate in these protections and must
be stopped or reconciled before physical deletion. No SQL write transaction is
held while calling Qdrant.

---

## 11. Audit & settings (adjacent)

| Method | Path | Permission |
|---|---|---|
| `GET` | `/documents/{workflow_id}/audit` · `/audit` | as enforced by route deps |
| `GET` | `/settings/search` | `search` |
| `PUT` | `/settings/search` | `admin` |
| `GET` | `/settings/search/audit` | `admin` |
| `POST` | `/settings/search/reset` | `admin` |

---

## 12. Operations queue & runs (adjacent)

| Method | Path |
|---|---|
| `GET` | `/operations/queue` |
| `GET` | `/runs` |
| `GET` | `/runs/{job_id}` |

---

## 13. Quick integration sequence

Typical reviewed ingest from a client:

1. `POST /upload` → save `workflow_id`
2. Poll `GET /documents/{workflow_id}` until `stage=ocr_review`
3. Optionally `PATCH …/pages/{n}` then `POST …/approve-ocr` (empty body)
4. Wait for `translation_review` → edit/approve
5. Wait for `chunk_review` → edit/exclude/tags → `POST …/approve-chunks`
6. Wait for `ready_for_ingestion` → `POST …/approve-ingestion`
7. Wait for `stage=completed`
8. Verify with `GET …/marqo` or `POST /marqo/search`

Trusted backfill: `POST /upload?auto_approve=true` and poll until `completed`.

---

## 14. Related docs

| Doc | Contents |
|---|---|
| [`ingestion-pipeline-design.md`](ingestion-pipeline-design.md) | Stage flow design |
| [`DESIGN.md`](DESIGN.md) | Full architecture |
| [`../README.md`](../README.md) | Runbook / compose |
| Live OpenAPI | `GET /docs` on the API process |
