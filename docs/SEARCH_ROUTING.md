# DEV routing controls and PROD visibility

The Indexes page shows search targets **per configured service/persona**. There
is no assumption that every DEV/PROD chat and voice path uses one collection.
The pipeline ingestion default remains separate from these retrieval targets.

PROD definitions are observation-only. The API sends only authenticated health
GETs to them and rejects every PROD switch, including requests from local bypass
or tenant admins. Unknown application bindings remain unknown: a gateway health
report proves its own collection, not which chat/voice applications call it.

## Configuration and deployment

The [environment example](../deploy/search-consumers.env.example) contains no
credentials. `SEARCH_CONSUMERS_JSON` is operator-owned; browsers cannot set URLs,
tokens, environments or arbitrary physical targets. Up to eight services may be
configured. Tokens are referenced by environment-variable name and stay private.
Observed health responses must report `backend=qdrant`, the matching `tenant`
and a `collection`. Unavailable/malformed responses are shown as unverified.
Each PROD definition requires its protected collection even during an outage.

The existing H100 DEV gateway hard-codes its collection and cannot use these
controls. Deploy the additional maintained gateway with:

```bash
python -m pipeline.search_gateway
```

Run it on a private interface with an independently generated token of at least
32 characters. It exposes authenticated `/health` and `/search` only. Its
`SEARCH_GATEWAY_CONSUMER_ID` must identify a managed **DEV** definition. Share
the API's real SQLite volume/path, that definition, Qdrant connection and exact
embedding profile. Reuse the existing authenticated HTTP embedding provider on
H100; do not accidentally start an extra local CPU model. The API must initialize
the additive tables before the gateway is used. The gateway never initializes
or modifies SQL state itself: it opens SQLite with `mode=ro`, including on a
misconfigured/missing path. Give it access to the shared collection-lock
directory under the same permitted OS identity as the API/worker.

Initial rollout, after the PRs are merged:

1. Deploy matching API/UI/gateway code and configure DEV/PROD monitors privately.
   An unconfigured gateway reports 503 with its verifiable identity.
   Replace every index-management API sharing that backend/database; an older
   API would not know about the new active-consumer deletion protections.
2. From Indexes, preview and confirm the currently intended DEV collection.
   Verify the new gateway's health and a BPP-shaped `/search` request.
3. Change **only the DEV application's/BPP's search URL and credential** to this
   gateway, following that service's deployment process. Verify an actual DEV
   request traverses it. Keep PROD on its existing services and credentials.
4. Future DEV collection changes use the website; no gateway restart or endpoint
   rewrite is required. Search reads the approved physical target per request.

This PR performs no live cutover. Existing H100 services, production routes and
embedding services are left in place. A retained legacy DEV gateway can continue
serving embeddings while DEV retrieval moves to the new gateway. Its eventual
retirement requires checking those embedding consumers separately.

## Switch and recovery contract

`GET /indexes/search-services` requires search permission in each displayed
tenant. It separates the stored target from observed target, verification state
and last check. PROD has no controls. Managed DEV previews/confirmations and
saved-operation reads require admin **in the acting tenant**.
DEV switching and destructive index controls (delete, unregister and changing
the ingestion default) reject the local authentication bypass. Deploy with
`AUTH_DISABLED=false` and the configured identity provider; tenant viewers,
curators and platform-only admins cannot acquire those controls through another
tenant's admin role.

- `POST /indexes/search-services/{id}/preview`, body `{"index":"logical_name"}`.
- `GET /indexes/search-routing/{operation_id}`.
- `POST /indexes/search-routing/{operation_id}/confirm`, body
  `{"confirmation":"exact_physical_collection"}`.

The destination must be active, nonempty, tenant-owned and compatible with the
configured embedding/vector schema. Unknown/mixed payload ownership, retired
targets, stale previews and configuration/mapping drift are blocked. This is a
DEV dataset selection, not a claim of full-corpus parity or a document copy.
The preview shows the destination record count. Ingestion defaults and PROD
routes do not change.

The gateway's identity, connection, profile and saved revision are checked.
All configured PROD monitors, including other tenants' services, must be available
and must not report a managed DEV gateway, including under another URL. A managed DEV URL cannot also be declared
as a PROD endpoint. Unregistered outside consumers still require deployment
review; the website cannot discover arbitrary clients.

Confirmation publishes the route, audit and durable operation in one SQL
transaction, then verifies gateway readback outside the transaction. Only
`status=completed` means readback succeeded. Lost responses leave `needs_retry`:
the target may already be saved/served. Recover that same operation after reload;
do not submit a replacement. Even an older pending operation remains visible
past the recent-history limit. Other switches are blocked until it is verified.
An explicit switch back to a previous index follows the same preview process;
there is no automatic rollback that could overwrite a newer route.

API and gateway must share the SQLite/collection-lock directory. An in-flight
search holds a shared lock; switches/deletion take the corresponding exclusive
locks. Active managed routes protect their registrations and physical targets.
Configured/reported PROD targets and unknown configured external usage protect
physical deletion, even if an operator ticks the manual external-consumer box.
These checks cover every configured external service, regardless of its owning
tenant; foreign service identities are hidden from tenant operators. An outage
can therefore block deletion until an operator verifies the dependency.
Connection/definition drift during an unresolved switch requires operator
reconciliation/restoring the approved configuration, not silent redirection.

The gateway accepts the existing BPP candidate contract (`q`, `limit`, `alpha`,
`rrf_k`, `exclude_reference`) and returns raw hits, collection and route revision.
It uses the pipeline Qdrant adapter and enforces tenant/query visibility filters.
BPP reranking/diversity and the final LLM answer stay in their existing services.
The machine search token grants no routing, ingestion, indexing or deletion API.
