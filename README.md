# Sierra Vista ACN — ingest & merge service

**Live service:** https://sierra-vista-acn.onrender.com
> **The first request may be slow, so please be patient.** The service sleeps when idle, and the
> first request wakes it up, which can take up to about a minute. Later requests are fast.
> If the first call times out, wait a moment and retry.


Ingests Lumenfield Health exports into **tenant-scoped golden member records** and serves an
**explainable, prioritised CBP / COL-E worklist** per care manager. Snapshot date `2026-12-16`.

## Choices
| Area | Choice | Why |
|---|---|---|
| Language | Python 3.12 + FastAPI | fast to build, typed request validation |
| Store | SQLite (WAL) for the slice; Postgres + RLS in prod | zero-ops, transactional; same schema ports to RDS |
| Auth | API key → (tenant, user, role) | tenant comes from the credential, never the request. Prod: OIDC with shift-length sessions |
| Hosting | Render via the Dockerfile (synthetic data only) | prod PHI → AWS under a BAA (RDS + Fargate) |

## Run
```bash
python -m venv .venv && . .venv/bin/activate && pip install -r requirements.txt
pytest -q                                   # 26 tests
uvicorn app.main:app --port 8000            # loads data/*.json at startup (idempotent)
# or
docker build -t sv-acn . && docker run -p 8000:8000 sv-acn
```
Demo keys (send `X-API-Key`): `demo-admin-key` (admin), `demo-cm-key` (care manager "Dube N."),
`demo-other-tenant-key` (a second, empty tenant for isolation checks). Override with `SV_API_KEYS`.

Auth key: `X-API-Key: <key>` (or `Authorization: Bearer <key>`). Missing/unknown key → 401; non-admin key on an admin route → 403.

| Endpoint | Required headers | Purpose |
|---|---|---|
| `GET /healthz`, `GET /readyz` | none | liveness; readiness + data freshness |
| `GET /v1/members/{golden_id}` | `X-API-Key` (any role) | lookup by opaque ID, with field lineage and outcomes |
| `GET /v1/members?care_manager=&gap=` | `X-API-Key` (any role) | filter (no names in URLs) |
| `POST /v1/members/search` `{"name": "..."}` | `X-API-Key` (any role), `Content-Type: application/json` | name search in the body so PHI stays out of URLs and logs |
| `GET /v1/worklist?care_manager=` | `X-API-Key` (any role) | ranked list with a `why` on every row; care managers only see their own |
| `POST /v1/members/{id}/outcomes` | `X-API-Key` (any role), `Content-Type: application/json`; optional `Idempotency-Key` (≤100 chars) | durable, attributed outcome; same `Idempotency-Key` returns the original instead of a duplicate. Body (JSON): `outcome` (required: `reached` \| `voicemail` \| `no_answer` \| `wrong_number` \| `refused`), `contacted_at` (optional ISO-8601, defaults to now, stored UTC), `notes` (optional, ≤1000 chars). `logged_by` comes from the API key |
| `POST /v1/admin/ingest/{members\|claims}?file_name=` | `X-API-Key` (admin), `Content-Type: application/json` | ingest one export page |
| `GET /v1/admin/status` | `X-API-Key` (admin) | runs, counts, issues, rejected rows as JSON (no PHI) |
| `GET /admin` | `X-API-Key` (admin); `?key=` fallback for browsers only | HTML status page: runs, counts, issues, rejected rows (no PHI) |
| `GET /metrics` | none | basic counters |

### Logging a contact outcome
`POST /v1/members/{golden_id}/outcomes` records a care-manager call. It is durable and attributed.

```bash
curl -X POST "$HOST/v1/members/<golden_id>/outcomes" \
  -H "X-API-Key: demo-cm-key" -H "Idempotency-Key: <uuid>" -H "Content-Type: application/json" \
  -d '{"outcome":"voicemail","contacted_at":"2026-12-16T14:30:00Z","notes":"left message"}'
```

| Field | Required | Rules |
|---|---|---|
| `outcome` | yes | `reached`, `voicemail`, `no_answer`, `wrong_number`, `refused` |
| `contacted_at` | no | ISO-8601, defaults to now, stored in UTC |
| `notes` | no | ≤1000 chars |

- **Attribution:** `logged_by` comes from the API key and is never taken from the body. `logged_at` is set by the server.
- **Persistence:** the outcome row and an `outcome.create` audit entry are written in one transaction to SQLite on disk.
- **Idempotent retries:** a repeated `Idempotency-Key` returns the original outcome with `replayed: true` and writes nothing new.
- **Suppressed members:** outcomes for deceased or opted-out members are still saved for audit, and the response includes a `warning`.
- **Worklist effect (immediate):**
  - `no_answer` or `voicemail` defers the member 7 days.
  - `reached` or `refused` defers the member 30 days.
  - `wrong_number` removes the member and flags contact repair.
- **Responses:** `201` when created, `404` for an unknown member or another tenant's member, `422` for a bad outcome value.

## How it works
- **Raw layer, append-only:** rows are deduplicated on `(tenant, source, member_id, content_hash)`.
- **Golden layer:** each golden record is a *pure function of the set* of raw rows. Ingest only adds
  to that set, so replaying any file in any order produces byte-identical golden records (tested
  across permutations and replays).
- **Atomic files:** each file is one transaction. If a file fails, nothing from it becomes visible
  and the last good state keeps serving. Bad rows go to the `rejected_row` dead letter and don't
  block the rest of the file.

### Merge rules
- Fields are resolved one at a time. For each field, the newest non-null value by **event time**
  wins, never arrival time. Event time is the page's `snapshot_date`, because rows carry no
  `updated_at`. Ties are broken by content hash so the result is deterministic.
- Every field records its source and event time in `lineage`.
- **`do_not_contact` and `deceased_date` are sticky.** If any version sets them, they win.
  Missing or invalid `contact_prefs` are treated as opted out (fail safe).
- **Claims close gaps** when all of these hold:
  - `note == closes_gap`
  - the code matches an open gap
  - `service_date` falls between 2026-01-01 and the as-of date

  Exception: a snapshot taken *after* the claim was received that still lists the gap open wins.
  This covers an uncontrolled BP reading.
- **Logged outcomes overlay `last_contact_*`** when their contact time is newer.

### Priority rule (proposed, pending sign-off from Priya and the care-ops lead)
`score = 100·open_gaps + 10·risk_tier + min(days_since_contact, 90)/3`

**Excluded:**
- deceased
- do_not_contact
- no open gap
- no usable phone
- last outcome was `wrong_number` (sent to contact repair)

**Deferred** (moved to the bottom, shown only with `include_deferred=true`):
- 7 days after voicemail or no answer
- 30 days after reached or refused

Six care managers make about 930 calls a week, so a 7-day cool-off still leaves time for a
retry before 12/31.

## Assumptions
- `member_id` is stable within Lumenfield. The golden ID is `uuid5(tenant|source|member_id)`:
  opaque, stable and bookmarkable. Cross-feed matching (exact MBI+DOB, anything uncertain sent to
  review) is designed but not built, because these exports have no MBI or DOB.
- Vendor `open_gaps` is the measure engine's verdict. I don't recompute measure logic, because the
  export has no BP values or screening types. The rules I proposed at kickoff (CBP <140/90, COL-E
  lookbacks) need confirmation from the quality team against the spec.
- **Clock:** the worklist uses a fixed clock of `2026-12-16`, so its output is reproducible.
- **Claims for unknown members** are stored. They take effect once demographics arrive, so
  results don't depend on file order.

## Data issues found and how they're handled
| Issue | Count | Handling |
|---|---|---|
| Bad phones (`N/A`, empty, `000-000-0000`, 7 digits, truncated) | 5 | normalised to null, flagged in `data_issue`, member excluded from the worklist for contact repair |
| Opted out (`do_not_contact`) | 5 | suppressed, including one with `phone: true` |
| Deceased | 3 | suppressed |
| Claims after the export (2026-12-10 snapshot) | 8 | 4 close gaps (CBP ×1, COL-E ×3). AWV and FLU are informational and ignored |
| Last outcome `wrong_number` | 17 | excluded, needs repair |
| Inconsistent gap order (`[COL-E, CBP]`) | n/a | normalised to a sorted set |
| Export snapshot (12-10) older than the as-of date (12-16) | n/a | freshness is exposed on every list response |
| Age vs. measure denominators | n/a | ages are 47–84. COL-E's upper bound is 75, but gaps are taken from the vendor. Flagged for the quality team |

## Cut (deliberately)
- Postgres/RLS (the schema is RLS-ready)
- the live paginated API client (designed: 50 rows per page, 10 rps, honours 429 `Retry-After`)
- review queue and cross-feed matching
- an OIDC/session timeout
- a background job queue
- p95 load testing (local lookups take about 1–3 ms)
- a worklist UI (out of scope)
- outcome ownership check: any care manager in the tenant can log an outcome for any member (the worklist itself is scoped)
- `Idempotency-Key` is scoped per tenant, not per member, so callers should send a UUID