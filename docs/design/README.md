# Field Data Launchpad: design (source of truth)

These documents are the implementation source of truth for Field Data Launchpad. They derive from the project build specification (§§2–9), which is kept outside the repository; "spec §N" references point to it. Precedence when two documents conflict: **spec, then this README's decision log, then 01, then the owning document** (01 §13). Each document's "Review notes" section is closed by the decision log below.

## Reading order

| # | Document | Read when you implement |
|---|---|---|
| 01 | [Architecture](01-architecture.md) | anything (modes, ports, layout, IDs, storage, invariants, version matrix) |
| 02 | [Contracts and time](02-contracts-and-time.md) | config, CSV/manifest validation, `timebase`, discovery |
| 03 | [Intake and capture](03-intake-and-capture.md) | `ingest-package`, mock CRM, HTTP client, cursor, recapture |
| 04 | [Normalize, model, reconcile](04-normalize-model-reconcile.md) | Spark job, loaders, dbt, gates, outputs, score, digest, DataFusion |
| 05 | [Control plane and release](05-control-plane-and-release.md) | DDL, state machines, DAGs, manual ops, activation, reader resolution |
| 06 | [Serving](06-serving.md) | FastAPI, auth/RLS use, cursors, scorer Lambda, React UI, K8s serving |
| 07 | [Security, ops, performance](07-security-ops-performance.md) | logging/redaction, metrics, incident codes, runbook, benchmarks |
| 08 | [Testing and acceptance](08-testing-and-acceptance.md) | fixtures, fault injection, Playwright, A01–A14 matrix, BUILD_STATUS |
| 09 | [Deployment and infra](09-deployment-and-infra.md) | Compose, images, Make/PS1, CLI surface, Terraform, Snowflake, CI, cost |
| ADR | [001 temporal](adr/ADR-001-temporal-correctness.md) · [002 atomicity](adr/ADR-002-release-atomicity.md) · [003 engines](adr/ADR-003-engine-choice.md) · [004 on-demand](adr/ADR-004-on-demand-computation.md) · [005 run modes](adr/ADR-005-run-modes.md) | the reasoning behind fixed decisions |
| — | [Research notes](research-notes.md) | verified external facts (spec §12 T1–T7) and version pins |

## Run modes in one line each
- **demo**: Compose, MinIO, mock CRM, local Spark, DuckDB/dbt, Lambda RIE. A virtual `DemoClock` replays the W1/W2 Wednesdays. Score preview is on.
- **test**: the same local stack, with `FrozenClock`/`FakeSleeper` and scripted fault injection. Used by pytest, Playwright, CI and benchmarks.
- **prod**: AWS S3, Glue, Snowflake, Lambda, RDS and EKS, with the system clock. Fault hooks, `token mint` and fixture credentials are refused, and score preview is off. The A13 sandbox runs in this mode.

## Decision log
All documents were cross-reviewed against the spec and against each other. The decisions below closed the conflicts found; the documents are edited to match.

| ID | Decision | Affects |
|---|---|---|
| D1 | **Incident catalog.** Hold codes (PG `incident_code` domain) are the six spec codes plus `CHECKSUM_MISMATCH` and `IDENTITY_UNMATCHED`. `CONTRACT_ADDITIVE_COLUMN` is warning-only and the only warning that alerts. Operational `error_code` values are `TRANSIENT_EXHAUSTED`, `WORKER_LOST`, `WAREHOUSE_ABORT`, `COMMIT_AMBIGUOUS` and `SANDBOX_ACCESS_EXPIRED`. Alert reasons are `DELIVERY_MISSED`, `SCHEDULE_GAP`, `DISPATCH_FAILED` and `OPERATIONAL_FAILURE`. Row and key contract violations use 04's detail codes under `DQ_RECONCILIATION`. Header, encoding and limit violations map to `CONTRACT_HEADER`. There are no `CONTRACT_VALUE`, `CONTRACT_KEY`, `SOURCE_VERSION_DIVERGENCE` or `HISTORY_CAP_EXCEEDED` codes. | 02, 03, 04, 05, 07 |
| D2 | **Exact capture cut.** A run with cutoff `c` needs a forward capture with `upper_inclusive == c`, because a later capture leaks post-cutoff knowledge. The delivery DAG starts with a `capture` task. The dispatcher dispatches a tenant's weeks in ascending order. | 03, 05, ADR-001 |
| D3 | **The pinned plan is attempt-independent**, stored at `plans/{run_key}/plan.json`, and embeds the canonical config. `attempt_id` and the output prefix are job arguments. | 01, 04 |
| D4 | **The release manifest is written before activation.** It carries `as_of` but no `published_at` or lateness; those live only in PG `release` and are never rewritten. | 04, 05 |
| D5 | **`channel_status`** (`CHANNEL:STATUS` per configured channel, observed at `week_end − 1 µs`) is a mart, Parquet and serving column. It backs the API's "historic channel status". | 04, 05, 06 |
| D6 | **`files.allow_empty` is a boolean scope policy.** Header-only files are valid. A fully empty scope publishes `no_data` only when the flag is true. A missing file always holds. | 02, 04 |
| D7 | **RLS GUCs** `app.tenant`, `app.brands` and `app.territories` are comma-separated, with `*` meaning all, and are set via `set_config(..., true)`. Reader resolution is the function `resolve_release(p_week, p_now)`. | 05, 06 |
| D8 | **`backfill` is dry-run only.** `promote --run --expected-generation` activates. `correct` takes `--revision --cutoff --parent`. Replay never activates. Added CLI commands: `capture`, `tenant register`, `retention report`, `demo run`, `db migrate`, `serve`, `api export-openapi`. | 05, 09 |
| D9 | **Score formula version `score.v1`** is one constant shared by the dbt SQL and `launchpad.scorer.formula`, with parity proven by A11. | 04, 06 |
| D10 | **IDs.** `op_` (operation) and `cor_` (correlation) prefixes use the same 26-character base32 body. | 01, 05, 06, 07 |
| D11 | **kind ↔ Compose bridge.** `docker network connect` plus headless Services with manual Endpoints; no `host.docker.internal`. | 06, 09 |
| D12 | **Lambda** is 256 MB with a 3 s timeout; the API read timeout is 2 s. **Snowflake** uses one schema per attempt, `FDL_{ENV}.<UPPER(attempt_id)>`, with stage `STAGING.NORMALIZED_STAGE` and file format `STAGING.PARQUET_STRICT`. | 04, 06, 07, 09 |
| D13 | **Tombstone payload** normalizes to `{is_deleted: true}`, so tombstone copies never conflict. Divergent copies are *classified*, not raised, so the audit identities balance. | 03, 04 |
| D14 | **`rx_weekly` rows must be for the package week.** Other weeks are `RX_WRONG_WEEK` rejected rows and hold. Every rejected event or rx row blocks the gate (spec §4 read literally). | 02, 04 |
| D15 | **Version matrix.** Python 3.11; Glue 5.0 (Spark 3.5.4); Airflow 3.1.8 in its own image with an external app venv; PostgreSQL 16; Lambda base `python:3.12`; TypeScript 5.x; kind/EKS 1.36. | 01, 09, ADR-003 |
| D16 | **Example vocabulary** is fixed to the spec: brands `A,B`, territories `EAST,WEST`, channels `EMAIL,REP_CALL`, alder `America/Toronto`, birch `America/Vancouver`, W1 due Wed 2026-11-18 09:00 local. Service ports are as in 09 §1.2 (mock-crm 8081, scorer host port 9100). | all |
| D17 | **Credentials.** Every demo/test credential (PostgreSQL roles, MinIO, Airflow admin, site users, CRM secrets, JWT and cursor keys) lives only in the git-ignored `.env` / `.env.test`, generated from committed examples by `launchpad env init` with random `fixture-` values. Site login is `POST /v1/auth/login` (demo/test only) backed by `configs/users.yml` (non-secret scopes) and `LP_USER_PASSWORD__*`. | 06, 09 |
| D18 | **Time zone rules come only from the pinned `tzdata` package** (`zoneinfo.reset_tzpath(to=[])` at import), never from the host, so every machine computes identical week bounds and cutoffs. tzdata 2026.6 puts America/Vancouver on permanent UTC-7 from 2026-03-08; birch weeks are therefore always 168 hours after that date, and the 167/169-hour DST cases are exercised with America/Toronto. A tzdata upgrade is a reviewed change with its A04 tests. | 02, 08, fixtures |

## Resolved questions

| ID | Question | Decision | Status |
|---|---|---|---|
| Q1 | Repository location | The public GitHub repository is `field-data-launchpad`. Implementation and all Docker work happen in a clone inside the WSL2 Linux filesystem (e.g. `~/src/field-data-launchpad`), never under `/mnt/c` or `/mnt/d`. `make doctor` warns when the path starts with `/mnt/`. The Windows folder keeps only documentation edits. | Accepted |
| Q2 | Rejected rows hold the whole week (D14) | Keep the strict rule from spec §4: any rejected visible event or rx row holds the tenant/week (`IDENTITY_UNMATCHED` or `DQ_RECONCILIATION`). Golden fixtures have zero rejects on the happy path, so the demo is unaffected. A tolerance threshold is not built (no requirement); if one is ever needed it becomes a signed per-tenant config field with an ADR. | Accepted |
| Q3 | Production browser login | Out of scope for the build. Demo and test sign in with username/password users whose credentials live in `.env` (06 §1.5); the token is held in memory only. Production is documented only: an external OIDC issuer (authorization code with PKCE) mints the same JWT claims, and the API verifies them with the issuer's public keys (`LAUNCHPAD_JWT_PUBLIC_KEYS`). No API change is needed. | Accepted |
| Q4 | Unverified build-time facts | `make doctor` gates each one and records the result in `docs/BUILD_STATUS.md`. Fallbacks are fixed in advance: MinIO without a 412 on a conditional PUT is replaced by any S3-compatible store that passes the same self-test (no code change); if dbt-duckdb does not resolve with DuckDB 2.x, pin `duckdb` 1.5.x; if boto3 cannot reach the RIE through `endpoint_url`, `LambdaScorer` posts the same event to the RIE invocation URL over HTTP; the dispatcher already reads the DAG run before triggering, so a missing 409 on a duplicate `dag_run_id` is harmless. | Accepted |
| Q5 | Cost figures (09 §7) | They are labelled estimates. Before the first sandbox run (A13), they are rechecked against the AWS and Snowflake public pricing pages and the dated rate card is stored in `configs/cost.yml`. Measured billed units from the run replace the estimates in the main README. | Accepted |
