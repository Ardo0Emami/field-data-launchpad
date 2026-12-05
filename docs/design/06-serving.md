# 06 - Serving
Status: Design. Owner of: API contract, auth and RLS use, cursors, score preview and scorer Lambda, React UI, Kubernetes serving. Binding inputs: [01-architecture](01-architecture.md) (modes, ports, DB roles, IDs, invariants), spec §6 (Local identity, Cloud security, Isolation, Observability, Performance), §7 (Serving slice), A11. DDL, state machines and reader resolution SQL are owned by [05-control-plane-and-release](05-control-plane-and-release.md); this doc states what serving needs from it (section 2.3).
Scope rule (YAGNI): two UI pages, five API operations plus two probes, one Lambda. Nothing else.

## 1. Auth
### 1.1 Token format
Compact JWS (JWT), algorithm **ES256** in every mode (one verification code path). The allowlist is exactly `["ES256"]`; `alg: none`, HS*, and any `jwk`/`jku`/`x5u` header are rejected. The header must carry `kid`.

| Claim | Type | Rule |
|---|---|---|
| `iss` | string | Must equal `LAUNCHPAD_JWT_ISSUER` (demo/test: `launchpad-demo`; prod: external issuer URL) |
| `aud` | string | Must equal `LAUNCHPAD_JWT_AUDIENCE` (`launchpad-api`) |
| `exp`, `iat` | int (epoch s) | Both required. Leeway 30 s. `iat` in the future beyond leeway is rejected. In demo/test also reject `exp - iat > 3600` |
| `sub` | string | Opaque user id (`demo-reviewer-1`); logged, never used for authorization |
| `tenant` | string | Must exist in `tenant` and be active. The single source of tenant identity |
| `role` | `operator` or `reviewer` | Any other value is rejected |
| `brands` | string[] | Permitted brands. Literal `["*"]` = all brands of the tenant. `[]` = no access |
| `territories` | string[] | Same rules as `brands` |

Example payload: `{"iss":"launchpad-demo","aud":"launchpad-api","exp":1794000900,"iat":1794000000,"sub":"demo-reviewer-1","tenant":"alder","role":"reviewer","brands":["A"],"territories":["EAST","WEST"]}`

### 1.2 Keys per mode
| Mode | Signing key (issuer) | Verification key (API) |
|---|---|---|
| demo | Fixture EC P-256 private key in `.env` (`LAUNCHPAD_TOKEN_SIGNING_KEY_PEM`, value prefix `fixture-` in a comment line, kid `fixture-1`) read only by the CLI | Fixture public key in `LAUNCHPAD_JWT_PUBLIC_KEYS` (JSON `{kid: PEM}`) |
| test | Separate test key in `.env.test`, kid `test-1` | Same variable, test value |
| prod | External issuer only. No private key exists in this system | `LAUNCHPAD_JWT_PUBLIC_KEYS` injected from Secrets Manager (up to 2 kids for rotation). Unknown `kid` = 401 |

`launchpad.settings` already refuses fixture-prefixed credentials in prod (01 §4); the API additionally refuses to start in prod if the key set contains a kid starting `fixture-` or `test-`. The API never holds a private key.

### 1.3 Verification and request context
Dependency `auth_context` runs on every `/v1` route and returns an immutable `Principal(tenant, role, brands, territories, sub)`.
1. Header `Authorization: Bearer <jwt>`; missing, malformed or any verification failure gives 401 `unauthenticated` with a single generic message (no reason leak; the reason goes to the log as `auth_fail_reason`, never the token).
2. Tenant is taken from the claim only. The API has no tenant parameter anywhere (URL, query, body, header). A request that carries `tenant` in any of those is ignored for authorization (and tested).
3. Tokens are never logged, never placed in cursors, errors or metrics.

### 1.4 `launchpad token mint` (demo/test only)
`launchpad token mint --tenant alder --role reviewer --brands A --territories EAST,WEST [--ttl 15m] [--kid fixture-1]` prints the JWT and nothing else to stdout (so it pipes into the clipboard). Defaults: TTL 15 min, max 60 min (larger = exit 2). `--brands`/`--territories` default to `*`. Refuses in prod (exit 2, 01 §4). Tenant must exist in configs. Operator tokens for the demo: `--role operator`.

### 1.5 Demo and test login (users and credentials from `.env`)
`POST /v1/auth/login` exists **only in demo and test** (404 in prod, like the preview flag). Body `{"username": "...", "password": "..."}`; response `{"access_token": "<jwt>", "expires_at": "...Z"}`; any failure is the generic 401 envelope, never "unknown user" vs "wrong password". The API signs the token with the same fixture key and claims as `token mint` (TTL 15 min).

- **Who exists** (non-secret): `configs/users.yml` maps each username to `tenant`, `role`, `brands`, `territories`. Default set: `alder-reviewer`, `alder-operator`, `birch-reviewer`, `birch-operator`, plus `alder-east-reviewer` (brands `A`, territory `EAST`) for scope tests.
- **Secrets** (in `.env` / `.env.test` only): `LP_USER_PASSWORD__<USERNAME_UPPER_SNAKE>` per user. Comparison uses `hmac.compare_digest` over SHA-256 digests. A user without a password variable cannot log in.
- `launchpad token mint` stays for tests, benchmarks and the kind smoke.

UI rules: the token lives only in a module-scoped variable (never `localStorage`, `sessionStorage`, cookies, URL or Playwright screenshots). A reload shows the login form again. The UI decodes the payload only to show tenant, role and expiry in the top bar (no verification client-side). A 401 from any call clears the token and shows "Session expired. Sign in again." Production login (an external OIDC issuer minting the same claims) is documented only; the UI contract is "a bearer token arrives in memory" (README Q3).

## 2. Per-request database access
### 2.1 Pool and transaction
`psycopg_pool.AsyncConnectionPool`, role `lp_api` (01 §10: read-only, `NOBYPASSRLS`, no raw/staging access), min 2, max 10, `max_idle` 60 s, `check` on checkout. Every `/v1` data request:
```text
async with pool.connection() as conn, conn.transaction():   # READ ONLY, default isolation
    SELECT set_config('app.tenant',      %s, true),          -- is_local = true  == SET LOCAL
           set_config('app.brands',      %s, true),          -- comma-separated codes, e.g. 'A,B', or '*' for all (05 §1.2)
           set_config('app.territories', %s, true),
           set_config('statement_timeout', '2000', true);
    ... queries ...
```

Rules: `set_config(..., true)` is used (not string-formatted `SET LOCAL`) so values are bound parameters. Context is set as the first statement of the transaction and is discarded at commit/rollback, so a reused pooled connection never carries a previous caller's scope. Autocommit mode is never used for data queries. All SQL is parameterized (`%s` placeholders, `psycopg.sql.Identifier` only for fixed column names chosen from an allowlist, never from input). No endpoint accepts SQL, paths or column names.

### 2.2 RLS contract (policies live in 05)
The base tables/views read by `lp_api` carry policies equivalent to: `tenant = current_setting('app.tenant', true)`; on serving rows additionally `app_allows('app.brands', brand)` and the same for `territory` (comma-separated list or `*`, function in 05 §1.2). A missing setting must evaluate to no rows (`current_setting(..., true)` returns NULL, the comparison is false). The API still adds explicit `WHERE` predicates for tenant and the resolved filters (defence in depth and index use); RLS is the backstop. Required test (A11 / spec §6): two concurrent callers with different tenants on a pool of size 1 never see each other's rows, and a connection used without context returns zero rows.

### 2.3 What serving needs from 05 (interface, not DDL)
| Need | Shape |
|---|---|
| `serving_hcp_weekly` | One row per (tenant, release_id, brand, hcp_id): `week_start, territory, engagement_count, rx_count NULL, allowed_channels text[], eligible_channel_count, score NULL, reason_codes text[], channel_status text[] ('CHANNEL:STATUS'), evidence_refs text[]`. Rows of superseded releases are kept (01 inv. 4), so pinned cursors keep working |
| Index | `serving_keyset (tenant, release_id, brand, territory, score DESC NULLS LAST, hcp_id)` and PK `(tenant, release_id, brand, hcp_id)` (05 §1) |
| Reader resolution | Function `resolve_release(p_week, p_now)` (05 §6) returning `status, freshness, week_start, release_id, generation, row_count, expected_week, stale_reason, published_at`; `p_now` from the API `Clock`. Week state, due time and issues come from the granted `delivery_work` columns |
| Release lookup | `release` (05 §1; `as_of` = `cutoff_utc`) readable by `lp_api` under RLS |

(Aligned with 05.)

## 3. API contract (`/v1`)
### 3.1 Conventions
- JSON only, UTF-8. Timestamps UTC ISO-8601 with `Z`; `week_start` is a date `YYYY-MM-DD` (Monday). `tenant_timezone` is returned where a due time is shown so the UI formats locally.
- **Error envelope** for every non-2xx (including FastAPI validation and unhandled): `{"code": "...", "message": "...", "correlation_id": "..."}`. FastAPI's default 422 body is replaced by a handler that emits the envelope with `code: "validation_error"` and `message` listing offending field names only (never echoing values).
- `correlation_id`: accepted from header `X-Correlation-ID` if it matches `^cor_[a-z2-7]{20,32}$`, else minted as `cor_` + UUIDv7 body ([07](07-security-ops-performance.md) §3.3). Always returned in the response header `X-Correlation-ID` and in every log line.

| Status | `code` | When |
|---|---|---|
| 401 | `unauthenticated` | Missing/invalid/expired token (`WWW-Authenticate: Bearer`) |
| 404 | `not_found` | Unknown OR inaccessible release, brand, territory, HCP; score preview flag off. Identical body for every cause (message `"Not found."`) |
| 422 | `validation_error` / `invalid_cursor` | Bad field types/ranges; cursor malformed, tampered, expired or not matching the request |
| 503 | `scorer_unavailable` / `dependency_unavailable` | Scorer timeout/error; PG pool or query unavailable |
| 500 | `internal_error` | Anything else. Message generic |

There is no 403: role only changes which fields appear. Request metrics label only `route_template` and `status`.

### 3.2 `GET /v1/deliveries?week_start=`
`week_start` optional (date, must be a Monday, else 422); default is the expected week now (API `Clock` port; `DemoClock` in demo). Tenant from token. Reviewer and operator both get this response; `diagnostics` is operator-only (omitted for reviewer).

```json
{
  "tenant": "alder", "tenant_timezone": "America/Toronto",
  "expected_week": "2026-11-16", "due_at": "2026-11-25T14:00:00Z",
  "week_state": "held",
  "freshness": {"state": "stale", "expected_week": "2026-11-16", "release_week": "2026-11-09"},
  "last_good": {"release_id": "rel_01jc...", "week_start": "2026-11-09", "generation": 1,
                "published_at": "2026-11-18T11:04:11Z", "as_of": "2026-11-18T11:00:00Z"},
  "current_generation": 1,
  "issues": [{"code": "DQ_RECONCILIATION", "summary": "Row totals did not reconcile with the source. This week is on hold."}],
  "checks": [
    {"key": "package", "label": "Package received", "state": "pass"},
    {"key": "contract", "label": "Files match the contract", "state": "pass"},
    {"key": "capture", "label": "CRM activity captured", "state": "pass"},
    {"key": "reconciliation", "label": "Totals reconcile", "state": "fail"},
    {"key": "freshness", "label": "Candidate is current", "state": "pending"},
    {"key": "publish", "label": "Release published", "state": "pending"}
  ],
  "diagnostics": {"run_id": "run_...", "attempt_id": "att_...", "run_key": "9f2c...", "gate_results": [{"gate": "reconcile.row_count", "status": "fail", "expected": 5000, "actual": 4981}]}
}
```

Enums: `week_state` = `not_due | in_progress | held | published | missed`; `freshness.state` = `current | stale | no_data` (current: expected week is published; stale: serving an older week; no_data: nothing ever published, `last_good` is `null`). `checks` is derived server-side from `issue_codes`: `MISSING_PACKAGE`->package, `CONTRACT_HEADER`->contract, `CAPTURE_INCOMPLETE`->capture, `DQ_RECONCILIATION`->reconciliation, `STALE_CANDIDATE`->freshness, `PUBLISH_DEPENDENCY`->publish; state is `fail` if the code is present, `pass` if its stage is behind a published/passed stage or the week is published, else `pending`. `issues[].summary` is fixed redacted text per code (no counts, no file names, no payloads). A published week returns `issues: []`.

### 3.3 `GET /v1/field-plan?week_start=&brand=&territory=&cursor=&limit=`
- `limit` default 50, 1..100 (else 422). `brand`, `territory` optional exact strings.
- No `week_start`: resolve the latest published week for the caller's scope (first page only). With `week_start`: only that week's active release; a week without one returns `status: "no_release"`.
- A `brand` or `territory` outside the token scope, or unknown in this release, is 404 (same body as everything else), not an empty list. (When the release itself is absent, filters cannot be checked; the answer is `no_release` with an empty list.)
- Only rows with `score IS NOT NULL` are returned (plan membership, spec line 100).
- Order: `brand ASC, territory ASC, score DESC, hcp_id ASC`.

```json
{
  "status": "ok",
  "release_id": "rel_01jc...", "week_start": "2026-11-09", "generation": 1,
  "as_of": "2026-11-18T11:00:00Z", "published_at": "2026-11-18T11:04:11Z",
  "freshness": {"state": "stale", "expected_week": "2026-11-16", "release_week": "2026-11-09"},
  "pinned": false, "superseded": false,
  "items": [
    {"brand": "A", "territory": "EAST", "hcp_id": "H0042", "score": 26,
     "engagement_count": 6, "rx_count": 8, "allowed_channels": ["EMAIL", "REP_CALL"],
     "reason_codes": ["ENGAGEMENT_SIGNAL", "RX_SIGNAL"]}
  ],
  "next_cursor": "eyJ2IjoxLC4uLn0.q1w2...",
  "facets": {"brands": ["A"], "territories": ["EAST", "WEST"]}
}
```

- `next_cursor` is `null` on the last page. `facets` (distinct brands and territories in scope for the release, from the same index) appear on first pages only (no `cursor` in the request); the UI keeps them.
- `pinned`: true when the page was served from a cursor. `superseded`: true when the pinned release is no longer the active release (a correction was activated); the UI offers "Load latest".
- No release: `{"status":"no_release","release_id":null,"week_start":null,"generation":null,"as_of":null,"freshness":{"state":"no_data","expected_week":"2026-11-16","release_week":null},"pinned":false,"superseded":false,"items":[],"next_cursor":null,"facets":{"brands":[],"territories":[]}}` (200).
- A successful empty week stays `status: "ok"`, `freshness.state: "current"`, `items: []`.

Paging across a correction:
```mermaid
sequenceDiagram
    participant U as UI
    participant A as API
    participant P as PostgreSQL (RLS)
    participant O as Operator (CLI)
    U->>A: GET /field-plan (no cursor)
    A->>P: resolve active release (rel_A, gen 1) + page 1
    A-->>U: items[0..49], cursor{rel_A, pos}
    O->>P: correct week: activate rel_B (gen 2)
    U->>A: GET /field-plan?cursor=...
    A->>A: verify HMAC, bind (tenant, scope, filters), rel_A
    A->>P: page 2 WHERE release_id = rel_A (still readable)
    A-->>U: pinned=true, superseded=true, release_id rel_A
    U->>A: Refresh (no cursor)
    A->>P: resolve active (rel_B, gen 2)
    A-->>U: pinned=false, release_id rel_B, generation 2
```

### 3.4 Cursor format (integrity-protected)
`cursor = b64url(payload) + "." + b64url(HMAC_SHA256(key[kid], b"fdl-cursor-v1." + payload))`, no padding. `payload` is canonical JSON (`launchpad.canonical_json.dumps`):
```json
{"v":1,"kid":"k1","rel":"rel_01jc...","ten":"alder",
 "flt":{"week":null,"brand":"A","territory":null},
 "sc":"<first 32 hex of sha256(canonical({tenant, brands sorted, territories sorted}))>",
 "pos":["A","EAST",26,"H0042"],"exp":1794003600}
```

- `flt.week` is the `week_start` as requested (null when omitted); `pos` is the last returned row's `[brand, territory, score, hcp_id]`; `exp` = issue time + 1 h; `limit` is not bound (page size may change).
- Keys: `LAUNCHPAD_CURSOR_KEYS` JSON `{kid: hex-32-bytes-min}`. demo/test fixture values (`fixture-` prefix) in `.env`/`.env.test`; prod from Secrets Manager. At most 2 kids accepted (rotation); signing always uses `LAUNCHPAD_CURSOR_ACTIVE_KID`. Independent of the JWT keys. Prod refuses fixture keys (01 §4).
- Verify in order: split/decode, `kid` known, HMAC compare with `hmac.compare_digest`, `v == 1`, `exp`, `ten` equals principal tenant, `sc` equals recomputed scope hash, `flt` equals the request's filters. Any failure is 422 `invalid_cursor` with a fixed message ("Cursor is not valid for this request. Reload the first page."). A cursor never carries or implies authorization beyond binding; the principal is always re-derived from the token.
- Next page: `release_id` comes from the cursor, not from "latest". Reading it still passes RLS. First page (no cursor) always resolves latest.

### 3.5 `GET /v1/releases/{release_id}/hcp/{hcp_id}?brand=`
`brand` is required when the HCP has rows in more than one brand of the release, otherwise optional (ambiguity = 422). Unknown release, other tenant's release, HCP not found, brand/territory outside scope: 404.

```json
{
  "release": {"release_id": "rel_01jc...", "week_start": "2026-11-09", "generation": 1, "published_at": "2026-11-18T11:04:11Z", "as_of": "2026-11-18T11:00:00Z"},
  "freshness": {"state": "stale", "expected_week": "2026-11-16", "release_week": "2026-11-09"},
  "row": {"brand": "A", "territory": "EAST", "hcp_id": "H0042",
          "engagement_count": 6, "rx_count": null, "allowed_channels": ["EMAIL"], "eligible_channel_count": 1,
          "score": 18, "reason_codes": ["ENGAGEMENT_SIGNAL", "RX_MISSING"],
          "channel_status": [{"channel": "EMAIL", "status": "ALLOW"}, {"channel": "REP_CALL", "status": "UNKNOWN"}],
          "formula": {"version": "score.v1", "engagement_weight": 3, "rx_weight": 1}}
}
```

`rx_count: null` and `engagement_count: 0` are shown as stored (absence is not zero). `score` is `null` for no allowed channel (then `reason_codes` contains `NO_ELIGIBLE_CHANNEL`; the row is reachable here although absent from the plan). Operator only: `row.evidence_refs` and `release.run_id, attempt_id, config_hash, build_id`.

### 3.6 `POST /v1/score-preview`
Flag `LAUNCHPAD_SCORE_PREVIEW`: demo on, test on, prod off (01 §4). Order of checks: auth (401) -> flag (404 when off, before body validation, so an empty-body request distinguishes on/off, see 5.7) -> validation (422) -> authorization/lookup (404) -> scorer.

Request (Pydantic strict: ints only, no bools or floats, `extra="forbid"`):
```json
{"release_id": "rel_01jc...", "brand": "A", "hcp_ids": ["H0042", "H0043"], "engagement_weight": 4, "rx_weight": 1}
```

Validation: `release_id` matches `^rel_[0-9a-z]+$`; `brand` non-empty; `hcp_ids` 1..100 items, all distinct (duplicate = 422), each 1..64 chars; weights integers 0..5. Lookup reads the feature rows through RLS for `(release_id, brand, hcp_id IN ...)`; if the release, the brand or **any** HCP is not found/authorized the whole request is 404 (consistent; no partial results). Only validated feature rows reach the scorer: `hcp_id, engagement_count, rx_count, eligible_channel_count` plus weights and correlation id. Nothing else (no tenant, territory, evidence).

Response 200:
```json
{"release_id": "rel_01jc...", "brand": "A", "formula_version": "score.v1",
 "weights": {"engagement_weight": 4, "rx_weight": 1},
 "results": [
   {"hcp_id": "H0042", "inputs": {"engagement_count": 6, "rx_count": null, "eligible_channel_count": 1},
    "score": 24, "published_score": 18, "reason_codes": ["ENGAGEMENT_SIGNAL", "RX_MISSING"]},
   {"hcp_id": "H0043", "inputs": {"engagement_count": 2, "rx_count": 5, "eligible_channel_count": 0},
    "score": null, "published_score": null, "reason_codes": ["NO_ELIGIBLE_CHANNEL"]}]}
```

`results` keep request order. Scorer timeout, connection error, Lambda `FunctionError`, or a malformed/mismatched scorer response (wrong count or `formula_version`): 503 `scorer_unavailable` ("Scoring is unavailable. The approved list is not affected."). No retries in the API (boto3 `max_attempts=1`; the UI offers Retry). Preview writes nothing: no table is touched, the transaction is read-only, no flag or gate state is stored; the audit trail is the structured log line (tenant, release_id, brand, hcp count, weights, correlation_id, latency; no HCP ids).

### 3.7 Probes (no auth, no `/v1`, no tenant data)
- `GET /healthz`: process liveness only, 200 `{"status":"ok"}`. No dependency calls (a PG outage must not restart pods).
- `GET /readyz`: 200 `{"status":"ready","checks":{"postgres":"ok"}}` only if, within a 1 s budget, the pool serves `SELECT 1` as `lp_api` AND `SELECT * FROM resolve_release(NULL, now()) LIMIT 0` succeeds (migrations applied, grants right). Otherwise 503 with the same body shape and `"postgres":"fail"`. **The scorer is not a readiness dependency**: it is optional (flag), and a scorer outage must not take the approved list offline (spec: the list stays usable). Scorer failure is observable through the 503 path, `scorer_unavailable` log events and a counter `scorer_errors_total`. The object store is not an API dependency (API reads PG only), so it is not checked.

### 3.8 OpenAPI and typed client
- FastAPI generates the schema; `launchpad api export-openapi` writes `contracts/openapi.json` (sorted keys, stable). Every response model has an `examples` entry (the JSON above, reused by tests as fixtures), and every route declares the error envelope for 401/404/422/503 in `responses`. `/docs` is enabled in demo/test, disabled in prod.
- Client: **openapi-typescript** (types into `web/src/api/schema.d.ts`) plus **openapi-fetch** (typed `GET/POST` wrapper, ~2 kB). No hand-written DTOs.
- CI drift check (`make api-contract`): regenerate `contracts/openapi.json` and `schema.d.ts`, then `git diff --exit-code contracts/openapi.json web/src/api/schema.d.ts`; fails on any difference. A second test validates each documented example against its response model.

### 3.9 Module map (`launchpad.api`)
`app.py`, `auth.py`, `db.py`, `cursor.py`, `errors.py`, `models.py`, `routes/{deliveries,field_plan,hcp,preview,health}.py`, `scorer_client.py`. JSON access log: `correlation_id, tenant, role, route, status, latency_ms` only; never cursors, tokens or HCP ids.

## 4. Scorer Lambda
### 4.1 Pure function (shared with core score)
`launchpad.scorer.formula`: `FORMULA_VERSION = "score.v1"`; `score(engagement_count, rx_count, eligible_channel_count, engagement_weight=3, rx_weight=1) -> int | None`: returns `None` when `eligible_channel_count < 1`, else `engagement_weight * min(engagement_count, 10) + rx_weight * min(rx_count or 0, 20)`; and `reasons(...)` returning (the dbt SQL in 04 §4 must match exactly) `ENGAGEMENT_SIGNAL` (engagement > 0), `RX_SIGNAL` (rx > 0), `RX_MISSING` (rx is NULL), `NO_ELIGIBLE_CHANNEL`. Stdlib only. The dbt model (04) implements the same expression in SQL with the literal defaults 3 and 1; a parity test (A11, "golden default score parity") runs `score(...)` with defaults over every golden `hcp_weekly` row and asserts equality with the published `score` and `reason_codes`. 04 must reference `FORMULA_VERSION`. Weights are validated again inside the handler (ints 0..5).

### 4.2 Handler contract
`launchpad.scorer.handler.handler(event, context)`; no network, no DB, no env secrets.

Event:
```json
{"correlation_id": "cor_01jcx3k9q2m4t7v8w5y6z2a3b4", "formula_version": "score.v1",
 "weights": {"engagement_weight": 4, "rx_weight": 1},
 "rows": [{"hcp_id": "H0042", "engagement_count": 6, "rx_count": null, "eligible_channel_count": 1}]}
```
Response:
```json
{"formula_version": "score.v1", "correlation_id": "cor_01jcx3k9q2m4t7v8w5y6z2a3b4",
 "results": [{"hcp_id": "H0042", "score": 24, "reason_codes": ["ENGAGEMENT_SIGNAL", "RX_MISSING"]}]}
```
Validation failure (unknown `formula_version`, >100 rows, bad types/weights): the handler raises `ValueError`, so Lambda reports `FunctionError: Unhandled`; the API maps it to 503 (the API validated already, so this means a deploy mismatch). The handler logs one JSON line with `correlation_id`, row count, duration; no HCP ids.

### 4.3 Container, invocation, timeouts
- `infra/docker/scorer.Dockerfile`: `FROM public.ecr.aws/lambda/python:3.12`, `pip install` the `launchpad` distribution with the `scorer` extra (no third-party deps), `CMD ["launchpad.scorer.handler.handler"]`. The same image is pushed to ECR for AWS. One build, same handler in RIE and cloud.
- Local/RIE: the Compose `scorer` service (the base image bundles the Runtime Interface Emulator) listens on container port 8080; published on `127.0.0.1:9100` only ([09](09-deployment-and-infra.md) §1.2). `LambdaScorer` calls `boto3.client("lambda", endpoint_url=LAUNCHPAD_SCORER_ENDPOINT, region_name=..., config=Config(connect_timeout=1, read_timeout=2, retries={"max_attempts":1})).invoke(FunctionName="function", InvocationType="RequestResponse", Payload=...)`. demo/test: endpoint `http://scorer:8080` with dummy fixture credentials (`fixture-` prefix; 01 forbids AWS creds in demo/test, and the RIE ignores them, so boto3 is given static fixture strings through `LambdaScorer` constructor, not the environment). prod: no `endpoint_url`, IAM role of the api ServiceAccount.
- Timeouts: API client read 2 s; Lambda function timeout 3 s, memory 256 MB (prod config); RIE has no timeout enforcement, so the API timeout is the enforced bound locally. Lambda warm p95 target 750 ms is measured in 07/08 (100 calls after warm-up, cold sample separately).
- Test seam: tests may call the handler in-process (test mode) with the same event JSON; one RIE integration test posts the event via `LambdaScorer` and compares to in-process output.

## 5. React UI
### 5.1 Information architecture
Vite + React + TypeScript SPA, `react-router` with two routes, no other pages. `/` redirects to `/delivery`. Server state via `@tanstack/react-query` (cache keys include route params, token expiry resets cache); no global store.

| Route | Purpose | URL params (non-sensitive only) |
|---|---|---|
| `/delivery` | Delivery status: expected week, state, freshness, checklist, issues, link to last good plan | `week` |
| `/field-plan` | Released plan list, row detail drawer, score preview | `week`, `brand`, `territory` |

The URL never holds the token, a cursor, an HCP id or tenant. Cursors live in memory as a stack so "Previous" works without refetching. **Explicit page reset**: changing `week`, `brand` or `territory` empties the cursor stack, requests page 1, moves focus to the table caption, and announces "Filters changed. Showing page 1." Changing page size is not offered (fixed 50).

Top bar: product name, tabs (Delivery status, Field plan), tenant + role + token expiry countdown ("Session ends in 12 min"), theme toggle (system default). Brand/territory select options come from `facets` (first page response).

### 5.2 States (every one has text, not colour alone)
| State | Trigger | Treatment |
|---|---|---|
| Loading | request in flight | Skeleton rows matching final layout, `aria-busy="true"` on the table; no spinner-only |
| Empty | `ok` with zero items under filters | "No HCPs match these filters." + "Clear filters" button |
| No data | `status=no_release` / `freshness.no_data` | "Nothing is published for alder yet. The first week is due Wed 18 Nov, 09:00 EST." Checklist shown |
| Held | `week_state=held` | Amber banner: "Week of 16 Nov is on hold: Totals do not reconcile. Showing last published week (9 Nov)." Button "View last published plan" |
| Stale | `freshness.state=stale` | Persistent chip "Stale: week of 9 Nov, newer week expected" on both pages and in the table caption |
| Superseded | `superseded=true` | Inline notice above the table: "A correction was published after you opened this list. You are viewing generation 1." + "Load latest" (re-requests page 1) |
| Error | 4xx/5xx other than below | Panel with the envelope `message`, `correlation_id` (selectable) and "Try again" |
| 401 | expired token | Login form with "Session expired. Sign in again." |
| Preview unavailable | 503 | Inline alert in the drawer; list unaffected |

### 5.3 Row detail drawer and reasons
The HCP id in each row is a `<button>` that opens a native `<dialog>` drawer (right side, `showModal()`: focus trap and Esc for free) and calls the hcp endpoint. Content: week and release (with generation), freshness, score with the **arithmetic shown**: "3 x min(6, 10) = 18, plus 1 x min(0, 20) = 0 (RX missing), total 18", channel table (channel, observed status ALLOW/DENY/UNKNOWN at the release's observation time; UNKNOWN is shown as "Unknown (treated as not allowed)"), and reason chips with fixed copy:
| Code | Copy |
|---|---|
| `ENGAGEMENT_SIGNAL` | Engaged in this week |
| `RX_SIGNAL` | Prescribing activity recorded |
| `RX_MISSING` | No prescribing data for this HCP (not the same as zero) |
| `NO_ELIGIBLE_CHANNEL` | No allowed channel, so no score and not in the plan |

Operators also see evidence references and run/attempt ids, collapsed in a disclosure.

### 5.4 Score preview (in the drawer)
Section "Try other weights": two labelled number inputs (Engagement weight, Rx weight; integer 0-5, defaults 3 and 1), button "Preview score". Client-validates the same ranges. Result line: "Published 18, preview 24 (+6)" with `formula_version`. Calls the API for the open row only (`hcp_ids: [hcp]`). A 503 shows `role="alert"`: "Scoring is unavailable. The approved list is not affected. Try again." with correlation id. Nothing is saved; closing the drawer discards it.

### 5.5 Feature flag in the UI
After a token is accepted the UI sends one probe `POST /v1/score-preview` with body `{}`: 404 means the flag is off and the preview section is not rendered at all; 422 means on; 401 means login. Result cached for the session. If a later preview returns 404 (flag flipped), the section is removed. This needs no extra endpoint and honours "flag off returns 404".

### 5.6 Visual design direction (frontend-design)
**Subject**: a weekly planning dataset that a field-operations reviewer must trust. The one idea: **freshness is the interface's grammar**. Data age, not decoration, drives colour and the single memorable element, the *freshness rail*. The page reads like a survey sheet: calm cool paper, ink, fine rules, numerals that are clearly numerals.

Design plan reviewed against defaults. Dropped: cream/terracotta serif look, black plus acid-green, newsletter rules, card grids, caps eyebrow labels, monospace "data labels", tinted gradient KPI tiles. Kept and justified: one signal colour pair that carries meaning (teal = current, amber = held/stale), tabular figures for data.

- **Type** (self-hosted via `@fontsource-variable`, no CDN, works offline in kind): *Bricolage Grotesque* (variable, width/optical axes) for titles, the rail and large numerals, because its slightly quirky condensed forms give the product a personality without ornament; *Public Sans* for UI text and table body with `font-variant-numeric: tabular-nums` on all numeric columns. Scale (rem): 0.8125 (meta), 0.9375 (table, body), 1.0625 (labels in forms), 1.375 (page title), 2.25 (rail week numerals). Body line length at most 70 ch. Sentence case everywhere; no all-caps.
- **Colour tokens** (CSS custom properties; `prefers-color-scheme` default plus toggle stored in `localStorage` key `theme` only):
| Token | Light | Dark | Use |
|---|---|---|---|
| `--paper` | `#F2F5F6` | `#0C1317` | page |
| `--surface` | `#FFFFFF` | `#141D23` | table, drawer |
| `--ink` | `#12202B` | `#E6EEF2` | text |
| `--muted` | `#4A5B68` | `#9FB1BD` | secondary text |
| `--rule` | `#D3DCE1` | `#263640` | borders |
| `--current` | `#0B6B66` | `#4FD1C5` | current/pass, primary action |
| `--held` | `#8A4B00` on `#FFF1D6` | `#F2B24C` on `#2A2212` | held/stale |
| `--fail` | `#A3262F` | `#FF8A8F` | errors/fail |
| `--focus` | `#1F5FD6` | `#7FB0FF` | 2 px focus ring, 2 px offset |

  All text/background pairs must reach 4.5:1 (3:1 for the focus ring and non-text UI); axe `color-contrast` runs in both themes (A11).
- **Layout**: no card grid. Full-width content under a slim top bar; content max 1200 px, left-aligned, 24 px gutters, 4 px spacing unit; radius 4 px on controls, 0 on the table frame (flush, ruled), 8 px on the drawer's left edge. Table rows 40 px with sticky header; the score column has a tiny inline bar (width = score / max score of release, `aria-hidden`, number always printed) as the data-product accent.
- **Freshness rail** (Delivery page hero): two nodes on a horizontal line: left node "Last published" with its week numeral (Bricolage, 2.25 rem), right node "Expected" with its week numeral. Line solid `--current` when current; dashed `--held` when stale/held; node icons plus text ("Published", "On hold"). It is the one animated element: on first load the line draws left to right in 600 ms (stroke-dashoffset). Other motion only answers an action: drawer slide 160 ms, row-focus highlight 0 ms. `prefers-reduced-motion`: no draw, no slide.
- **Copy**: plain verbs, sentence case, buttons name the action (Preview score, Load latest, Clear filters, Try again). Errors say what happened and what to do and never apologise.

### 5.7 Wireframe: Delivery status (`/delivery`)
```text
+--------------------------------------------------------------------------------+
| Field Data Launchpad    Delivery status | Field plan        alder . reviewer     |
|                                                  Session ends in 12 min  [Dark]|
+--------------------------------------------------------------------------------+
| Delivery status                                     Week [ 16 Nov 2026  v ]    |
|                                                                                |
|  (o)=========================== - - - - - - - - - - - - (!)                    |
|  Last published                                      Expected                  |
|  9 Nov                                               16 Nov                    |
|  Published 18 Nov, 06:04 EST . generation 1          On hold . due 25 Nov 09:00|
|                                                                                |
| [!] Week of 16 Nov is on hold: Totals do not reconcile with the source.        |
|     Readers see the week of 9 Nov (stale).      [ View last published plan ]   |
|                                                                                |
| What makes a week ready                                                        |
|  [x] Package received            [x] Files match the contract                  |
|  [x] CRM activity captured       [!] Totals reconcile        <- fails          |
|  [ ] Candidate is current        [ ] Release published                         |
|                                                                                |
| Issues                                                                         |
|  DQ_RECONCILIATION  Row totals did not reconcile with the source.              |
|  Operator only:  > Diagnostics (run, attempt, gate results)                    |
+--------------------------------------------------------------------------------+
```

### 5.8 Wireframe: Field plan (`/field-plan`)
```text
+--------------------------------------------------------------------------------+
| Field Data Launchpad    Delivery status | Field plan        alder . reviewer     |
+--------------------------------------------------------------------------------+
| Field plan  Week of 9 Nov . generation 1 . as of 18 Nov 06:00   [Stale: newer  |
|                                                                  week expected]|
| Brand [A v]  Territory [All v]  Week [9 Nov v]        [ Clear filters ] |
| [i] A correction was published after you opened this list.  [ Load latest ]    |
|                                                                                |
| Plan for A, 120 rows shown 1-50 (table caption, focus target on reset)  |
| +---------+-----------+----------+--------------------+------------+----------+|
| | Brand   | Territory | HCP      | Score              | Engagement | Rx       ||
| +---------+-----------+----------+--------------------+------------+----------+|
| | A| EAST     |[H0042]   | 26 |#########--    |          6 |        8 ||
| | A| EAST     |[H0017]   | 18 |######-----    |          6 | no data  ||
| | A| WEST     |[H0090]   | 12 |####-------    |          4 |        0 ||
| +---------+-----------+----------+--------------------+------------+----------+|
|                                       [ Previous ]  Page 1   [ Next ]          |
+--------------------------------------------------------------------------------+
        Drawer (dialog, opens from [H0042]) ->
   +--------------------------------------------+
   | H0042 . A . EAST           [Close] |
   | Release rel_01jc... gen 1 . stale          |
   | Score 26                                   |
   |  3 x min(6,10)=18 + 1 x min(8,20)=8        |
   | [Engaged in this week] [Prescribing ...]   |
   | Channels   EMAIL     Allowed               |
   |            REP_CALL  Unknown (not allowed) |
   | Try other weights                          |
   |  Engagement weight [3]  Rx weight [1]      |
   |  [ Preview score ]   Published 26, preview |
   |  24 (-2) . score.v1                        |
   +--------------------------------------------+
```

### 5.9 Accessibility
- Semantic `<table>` with `<caption>`, `<th scope="col">`, numeric cells right-aligned; sort is fixed (no sort controls). "No data" in the Rx cell is text, not a blank or dash alone.
- Every control has a visible `<label>`; selects are native `<select>`. State chips contain text plus icon. Focus ring always visible (`:focus-visible`, `--focus`).
- One polite live region (`role="status"`) announces: "Showing page 2, 50 rows", "Filters changed. Showing page 1.", "Release updated to generation 2", "Preview ready: 24". Errors and preview 503 use `role="alert"`. Loading sets `aria-busy`.
- Drawer is a native modal `<dialog>` labelled by its title; on close focus returns to the HCP button that opened it. Skip link "Skip to content". Reduced motion honoured. Targets at least 32x32 px.
- Keyboard map (no custom shortcuts beyond native):
| Key | Action |
|---|---|
| Tab / Shift+Tab | Top bar, filters, table HCP buttons, pager |
| Enter / Space on HCP button | Open drawer |
| Esc | Close drawer, focus back to the opener |
| Enter on Previous / Next | Page; focus moves to the table caption, live region announces |
| Arrow keys / Enter on selects | Native change; change triggers page reset |

Playwright (08) walks these paths and runs axe-core on `/delivery` and `/field-plan` in both themes, with the drawer open once.

## 6. Kubernetes serving
Files under `infra/k8s/` (kustomize): `base/` (api, web, config), `overlays/kind/`, `overlays/aws/`. Descriptions below; implementer writes the YAML. Namespace `launchpad`.

| Object | Settings |
|---|---|
| Deployment `api` | Image `launchpad-api:<build_id>`; command `uvicorn launchpad.api.app:create_app --factory --workers 2`; replicas 1 (kind) / 2 (aws); requests 250m CPU 256Mi, limits 1 CPU 512Mi; `runAsNonRoot`, `readOnlyRootFilesystem`, drop all caps; startupProbe `/healthz` (period 2 s, failure 30); livenessProbe `/healthz` (period 10 s, failure 3); readinessProbe `/readyz` (period 5 s, timeout 2 s, failure 2) |
| Deployment `web` | `launchpad-web:<build_id>` (nginx serving the Vite build, proxying `/v1` and `/docs` to Service `api`, same origin so no CORS); requests 50m 64Mi, limits 200m 128Mi; readiness and liveness `GET /healthz` served by nginx |
| Services | `api` ClusterIP 8000; `web` ClusterIP 8080 (ingress target) |
| Rollout | `strategy: RollingUpdate`, `maxUnavailable: 0`, `maxSurge: 1`, `minReadySeconds: 5`, `terminationGracePeriodSeconds: 30`, `preStop: sleep 5` so in-flight requests drain |
| Config | ConfigMap `launchpad-config`: `LAUNCHPAD_MODE`, `LAUNCHPAD_JWT_ISSUER`, `LAUNCHPAD_JWT_AUDIENCE`, `LAUNCHPAD_SCORE_PREVIEW`, `LAUNCHPAD_SCORER_ENDPOINT`, `PGHOST/PGPORT/PGDATABASE`. Secret `launchpad-secrets` (referenced with `secretKeyRef` only): `PGUSER/PGPASSWORD` (lp_api), `LAUNCHPAD_JWT_PUBLIC_KEYS`, `LAUNCHPAD_CURSOR_KEYS`, `LAUNCHPAD_CURSOR_ACTIVE_KID` |

Rules: no secret values in manifests or rendered output (spec §6); the kind overlay's Secret is generated at smoke time from fixture values and gitignored; the aws overlay references an ExternalSecret / Secrets Store CSI object backed by Secrets Manager. The api pod has no Glue, S3 or write credentials.

**Static render (cluster-independent)**: `kubectl kustomize infra/k8s/overlays/kind` and `.../aws` piped to `kubeconform -strict`, plus a check that no `kind: Secret` contains `data`/`stringData` in the aws render, a probe-path check (`/readyz` readiness, `/healthz` liveness) and `maxUnavailable: 0`. Runs in CI with no cluster.

**kind smoke (disposable)**: `make kind-smoke` (script in 09) creates a kind cluster, `kind load docker-image` for api/web, generates the fixture Secret and a minted reviewer token, and applies the kind overlay. Compose dependencies stay bound to `127.0.0.1`; the documented bridge is: (1) `docker network connect <compose_network> <kind-node>`; (2) read the Compose PG and scorer container IPs with `docker inspect`; (3) render headless Services `pg` and `scorer` with manual `Endpoints` pointing at those IPs (`PGHOST=pg`, `LAUNCHPAD_SCORER_ENDPOINT=http://scorer:8080`); (4) `pg_hba` for the Compose network allows the `lp_api` role from the Compose subnet. The smoke asserts `/readyz` 200 through the web Service (port-forward), a field-plan request with the minted token returns the golden first page, a score preview returns 200, and teardown deletes the cluster. Windows: the `.ps1` equivalent uses the same steps.

**AWS ingress/TLS (documentation only)**: existing EKS cluster with the AWS Load Balancer Controller. An `Ingress` (`ingressClassName: alb`) routes one host to Service `web`; annotations: `scheme internet-facing` (or `internal` behind VPN), `target-type ip`, `listen-ports [{"HTTPS":443}]`, `ssl-redirect 443`, `certificate-arn` (ACM), `healthcheck-path /healthz`. Pods run in private subnets; RDS is private and reachable only from the node/pod security group on 5432; the api ServiceAccount uses IRSA with `lambda:InvokeFunction` on the scorer function ARN only; secrets arrive from Secrets Manager; public keys come from the external issuer. Prod `LambdaScorer` has no `endpoint_url`. The Lambda is private (no function URL).

## 7. Performance (API p95 <= 500 ms: 500 requests, 5 clients, 5,000 rows, 50 per page)
- Page query (one statement, `LIMIT limit+1`; the extra row decides `next_cursor`):
  `SELECT brand, territory, hcp_id, score, engagement_count, rx_count, allowed_channels, reason_codes FROM serving_hcp_weekly WHERE release_id = %s AND tenant = %s AND score IS NOT NULL [AND brand = %s] [AND territory = %s] [AND keyset] ORDER BY brand, territory, score DESC, hcp_id LIMIT %s`.
  Keyset predicate (mixed ASC/DESC cannot use one row comparison): `(brand, territory) > (%s,%s) OR (brand = %s AND territory = %s AND (score < %s OR (score = %s AND hcp_id > %s)))`. It is served by the partial index in 2.3, the ordering needs no sort node, and the scan stops after 51 rows. The benchmark asserts with `EXPLAIN` that the plan has no `Sort` and uses the `release_id` index prefix.
- Round trips per request: (1) transaction with `set_config`; (2) resolve state/release with `resolve_release` (first page only; pinned pages check the pinned release id with the same query by id); (3) page query; (4) facets (`SELECT DISTINCT brand, territory ...`, first page only). At most 4 statements, all on one pooled connection. Select only listed columns (no `evidence_refs`/`channel_status` in list rows).
- Pool max 10 for 5 clients, uvicorn 2 workers on the 4-vCPU/8-GiB profile; JWT public keys parsed once at startup; ES256 verify per request ~0.3 ms; responses about 15 kB for 50 rows. RLS predicates are simple equality/`ANY` over a setting parsed once per statement.
- Benchmark (08 owns the harness, `tests/bench/`): synthetic 5,000-row release; mix of first pages and cursor-followed pages across brands; asserts every response has status 200, 50 items (except the last page) and a valid cursor chain; reports p50/p95/p99, cold vs warm separately, host resources; a miss is reported as a measured gap with an `EXPLAIN (ANALYZE, BUFFERS)` profile, never as a pass.
## Spec traceability
| Spec | Where |
|---|---|
| Line 100 (score, reasons, null score excluded from plan) | 3.3, 3.5, 4.1 |
| Line 117 (reader resolution, freshness vs expected, no data, request-pinned release, version-bound cursors) | 3.2, 3.3, 3.4, 2.3 |
| §6 Local identity (signed token, aud/exp/tenant/brands/territories/role, invalid/expired/missing tests) | 1.1-1.4 |
| §6 Cloud security (TLS, private DB, secret injection, distinct serving/scorer roles) | 1.2, 6 (AWS), 4.3 |
| §6 Isolation (parameterized, RLS, transaction-local context, reused pool test, non-owner role, no arbitrary paths, no credentials in UI URLs/localStorage/screenshots) | 1.5, 2.1-2.2, 3.1 |
| §6 Observability (JSON logs, no high-cardinality labels) | 3.1, 3.9, 3.6 |
| §6 Performance (API p95, Lambda p95) | 7, 4.3 |
| §7 FastAPI contract (/v1, envelope, healthz/readyz, OpenAPI, examples, 404/422/401) | 3.1, 3.7, 3.8 |
| §7 endpoint table (4 endpoints) | 3.2-3.6 |
| §7 React and deployment (states, table, a11y, URL filters, page reset, checklist, reasons, Lambda container, RIE, K8s, kind, ingress/TLS, static render) | 5, 4.3, 6 |
| A11 | 3.3 (pinned cursor), 3.6, 5.2, 5.5, 5.9, 4.1 parity |
## Review notes (all resolved in the [decision log](README.md#decision-log))
1. Prod browser login: this design only specifies a bearer token held in memory (paste box). How a prod user obtains one from the external issuer (hosted login/OIDC) is not designed. Confirm that a doc-only note in 09 suffices.
2. 05 must confirm the serving interface in 2.3 (`serving_hcp_weekly` columns including `channel_status`/`evidence_refs`, the partial index, `v_reader_state`, `release.as_of`) and the RLS settings contract (`app.tenant`, `app.brands`, `app.territories` as JSON array text, `["*"]` meaning all).
3. 04 must expose `channel_status` (per-channel allowed and engaged_in_week) in the mart for the HCP detail "historic channel status", and use `FORMULA_VERSION` and the same expression as `launchpad.scorer.formula`.
4. 07/09 must adopt: readiness is PG only (scorer non-gating), `scorer_errors_total` metric, the kind bridge steps (network connect, Endpoints, `pg_hba` for the Compose subnet) and `LAUNCHPAD_CURSOR_KEYS`/`LAUNCHPAD_JWT_PUBLIC_KEYS` env names in `.env.example`.
5. Probing the preview flag with an empty `POST` relies on flag check preceding validation; recorded here as a contract. An alternative is an explicit capability field instead (would add a field not in the spec).
