# 07 - Security, Operations and Performance

Status: design. Binding inputs: [01-architecture](01-architecture.md) (modes, ports, invariants, exit codes) and spec §5 runbook line + §6. Referenced, not redefined: contracts/time [02](02-contracts-and-time.md), intake/capture [03](03-intake-and-capture.md), row-level reason codes and gates [04](04-normalize-model-reconcile.md), DDL/state machines/DAGs [05](05-control-plane-and-release.md), API/auth/UI [06](06-serving.md), IaC/CLI/Makefile [09](09-deployment-and-infra.md). Tests for everything here are mapped in [08](08-testing-and-acceptance.md) (A09, A14).

## 1. Security controls per mode

| Control | demo | test | prod (AWS + Snowflake; A13 = sandbox account) |
|---|---|---|---|
| Local identity | `launchpad token mint` signs a short-lived token with a fixture key; claims: audience, expiry, tenant, brands, territories, role (`operator` sees diagnostics, `reviewer` sees approved rows). Claim and verification rules: [06](06-serving.md) | Same, plus fixtures for invalid/expired/missing/wrong-audience/invented tenant or scope | External issuer key from Secrets Manager; `token mint` refuses to run (01 §4). Document service-account identity, issuer, ingress and datastore egress in 09 |
| Source credentials | One fixture credential per tenant in `.env`, bound to `127.0.0.1`, prefix `fixture-` | `.env.test`, same prefix | Per-tenant secret in Secrets Manager; startup rejects any `fixture-` value |
| Cloud security | n/a (AWS creds in env are refused) | n/a (same refusal) | TLS everywhere; RDS in private subnets; S3 block-public-access + SSE-KMS + versioning; separate IAM roles `glue`, `loader`, `publisher`, `serving`, `scorer` with bucket+key-prefix scoped policies (`{tenant}/...`); Snowflake roles least-privilege (loader writes the attempt schema only, reader read-only); bootstrap (Terraform) credentials separate from app runtime; secrets injected from env/Secrets Manager, never in rendered manifests or source |
| Isolation (PG) | Parameterized queries only; every query carries `tenant` (+ scope) predicate; API connects as `lp_api` (non-owner, `NOBYPASSRLS`, no raw/staging grants); RLS on serving/control views, tenant set by `SET LOCAL` in the request transaction | Same, and tested through a **reused pooled connection** (A09) | Same DB design on RDS; API reaches PG over private network only |
| API surface | No arbitrary path, SQL, file-payload or debug endpoint. Artifact access = CLI/operator only | Same; test enumerates OpenAPI routes against an allowlist | Same; ingress exposes API only; scorer is IAM-invoked, not public |
| UI / client | No credential in URL, localStorage or screenshots (checked by Playwright, [08](08-testing-and-acceptance.md) §5) | Same | Same |
| Redaction | Allowlist logger + sentinel tests (§2) | Logs captured in-process for sentinel scans | Same code path; CloudWatch receives only allowlisted JSON |
| Fault hooks | `NoFaults` | `ScriptedFaults` via `LAUNCHPAD_FAULTS=<file>` | Startup fails if `LAUNCHPAD_FAULTS` set (01 §4) |
| Secret scanning | gitleaks in CI over repo + rendered manifests + terraform plan JSON (A12) | same | same |

## 2. Redaction design

Goal: invariant 6 (01 §12). Redaction is by construction (allowlist), with a regex backstop, proven by sentinel tests.

1. **Single entry point.** `launchpad.obs.logging.log(event, **fields)`; direct `print`/`logging.getLogger().info("..."%x)` is banned by a lint rule (`ruff` `T20` + a flake rule banning `logging` imports outside `launchpad.obs`).
2. **Allowlisted fields** (§3.1 table). Unknown keys are dropped, and `fdl_log_fields_dropped_total{service}` increments. Under `LAUNCHPAD_MODE=test` an unknown key raises, so new fields must be added deliberately.
3. **Typed values.** ids must match their prefix regex (`run_`, `att_`, `cap_`, `wrk_`, `rel_`, `cor_`); `tenant` must be a configured tenant slug; enums are closed sets; numbers are numbers. A value that fails its validator is replaced by `"<invalid>"`.
4. **No free text from data.** `event` comes from a constant catalog. Exceptions are logged as `err_class` (class name) + `incident_code`, never `str(exc)` (exception text can echo a payload or SQL literal).
5. **Tokens and keys.** Page tokens are logged as `page_token_fp` = first 8 hex of `sha256(token)`. Bearer tokens, JWTs, secrets, presigned URLs and CSV cell values are never fields.
6. **Backstop scrubber** on the serialized line: replaces `eyJ[A-Za-z0-9_-]{10,}\.[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+` (JWT), `Bearer\s+\S+`, `AKIA[0-9A-Z]{16}`, `fixture-\S+`, `X-Amz-Signature=\S+` with `[REDACTED]` and counts hits in `fdl_log_scrubber_hits_total`. A nonzero count in a test run is a defect (the allowlist should have caught it).
7. **Same rule for other sinks:** alert JSONL (§5), manifests (`release`, `capture`, `stage`: schemas in 02/03/04 carry no payload fields), API error bodies (stable `code` + message from a constant table), metric labels (§3.2).

**Sentinel tests** (`tests/integration/test_a09_redaction_sentinels.py`, [08](08-testing-and-acceptance.md)): `fixtures/expected/sentinels.json` defines synthetic values: `SENTINEL_TOKEN_7c1d` (bearer token), `SENTINEL_SECRET_4e9a` (source credential / env secret), `SENTINEL_PAGE_TOKEN_b52f`, `SENTINEL_PAYLOAD_91aa` (placed in an HCP-name-like CSV cell and CRM page body), `SENTINEL_HCP_ID_3d70`. The test seeds them into inputs/env, runs a full tenant delivery, a held delivery, an API session (valid and invalid tokens) and CLI `status`/`trace`, then scans captured stdout logs, manifests, `alerts.jsonl`, metric label sets, API error bodies, Playwright DOM text and screenshot OCR-free metadata. Zero hits required. **Positive control:** the same scan must find a sentinel deliberately written into a scratch file, so the scanner cannot pass vacuously.

## 3. Observability

### 3.1 Structured JSON log schema

One JSON object per line on stdout (UTF-8, sorted keys not required). Required on every line:

| Field | Type | Notes |
|---|---|---|
| `ts` | RFC3339 UTC, µs | From injected `Clock` (virtual instant under `DemoClock`/`FrozenClock`) |
| `level` | `debug|info|warn|error` | |
| `event` | string | Dotted constant: `stage.start`, `stage.end`, `retry.scheduled`, `hold.recorded`, `alert.emitted`, `alert.suppressed`, `activation.committed`, `activation.ambiguous`, `http.request`, `metric` |
| `service` | `cli|airflow|api|scorer|mock-crm` | |
| `mode` | `demo|test|prod` | |
| `build_id` | string | 01 §8 |
| `correlation_id` | `cor_<base32>` | §3.3 |

Allowed when applicable ("as permitted"): `tenant`, `week_start` (date), `run_id`, `attempt_id`, `capture_id`, `package_id` (sha256 hex), `release_id`, `source` (`package|capture|normalize|warehouse|gate|export|activate|api|scorer`), `stage` (names owned by [05](05-control-plane-and-release.md)), `outcome` (`ok|hold|error|retry|skipped`), `duration_ms`, `incident_code` (§4), `rows_read`, `rows_held`, `rows_matched`, `retry_n`, `retry_reason` (`http_429|http_5xx|timeout|conn`), `cause` (capture failure enum, 03 §3/§7, e.g. `TransientExhausted`, `history_cap`), `http_status`, `route` (template, e.g. `/v1/field-plan`), `err_class`, `page_token_fp`, `generation` (int), `dpu_seconds`, `estimated_units`. Nothing else. API request lines carry tenant from validated claims, never query strings or `hcp_id`.

### 3.2 Metrics

Emitted by `launchpad.obs.metrics` through the same logger as `event:"metric"` lines (`name`, `type`, `value`, `labels`). Local modes: also appended to `var/metrics.jsonl`; prod: CloudWatch metric filters on those lines (no extra collector). **Allowed label keys (closed set):** `tenant`, `stage`, `source`, `outcome`, `reason` (incident code), `retry_reason`, `runner` (`local|glue`), `unit`, `route`, `status_class` (`2xx..5xx`), `service`. Forbidden labels: `hcp_id`, `run_id`, `attempt_id`, `week_start`, `capture_id`, `release_id`, `correlation_id`, any token or path. Run-level detail lives in logs and PG, not metrics. A unit test asserts every emission's label keys are in the closed set and values come from closed enums or the configured tenant list.

| Metric | Type | Labels | Meaning |
|---|---|---|---|
| `fdl_stage_duration_seconds` | histogram | tenant, stage, outcome | Per-stage timing |
| `fdl_rows_total` | counter | tenant, stage, `disposition`=`read|held|matched` (also allowed as label) | Rows read / held / matched (held = quarantined or gate-failed; reason detail is 04's) |
| `fdl_retries_total` | counter | tenant, source, retry_reason | Scheduled retries |
| `fdl_readiness` | gauge 0/1 | tenant, `input`=`package|capture` | Input ready at last dispatcher tick |
| `fdl_delivery_delay_seconds` | histogram | tenant, outcome | Business-deadline minus-or-plus actual publish time (positive = late) |
| `fdl_sla_breach_total` | counter | tenant, reason | Deadline missed; `reason` = underlying incident code |
| `fdl_holds_total` | counter | tenant, reason | Holds recorded |
| `fdl_activations_total` | counter | tenant, outcome (`committed|noop|stale|ambiguous`) | Activation attempts |
| `fdl_alerts_total` | counter | tenant, reason, outcome (`emitted|suppressed`) | Dedup effectiveness |
| `fdl_glue_runtime_seconds` | histogram | tenant, runner | Normalizer job wall time (`local` = Spark local wall time) |
| `fdl_estimated_compute_units_total` | counter | tenant, unit (`glue_dpu_s|snowflake_credit|lambda_gb_s|local_cpu_s`) | Estimated billed units (§7.4) |
| `fdl_api_request_duration_seconds` | histogram | route, status_class | Serving latency |
| `fdl_log_fields_dropped_total`, `fdl_log_scrubber_hits_total` | counter | service | Redaction health |

Per-run values (stage timings, row counts, retries, Glue run id, DPU-seconds) are also persisted in `_stage_manifest.json` and the run's attempt record so `trace` can show them without log access. Open issue 2.

### 3.3 Correlation ID

`correlation_id` = `cor_` + base32 UUIDv7 body, minted when a `delivery_work` row is created (or a manual CLI operation starts) and copied to run, attempts, captures, alerts, `audit_event` rows and scorer invocations. API requests accept `X-Correlation-ID` only if it matches `^cor_[a-z2-7]{20,32}$`, else a fresh one is minted and echoed in the response header. `launchpad status --json` prints it; runbook diagnosis always starts from it.

## 4. Incident code catalog

Codes are `UPPER_SNAKE` strings in `launchpad.obs.incidents` (enum, single definition). They classify a tenant/week hold or operational stop; row-level reason codes belong to [04](04-normalize-model-reconcile.md). Kind `hold` = deterministic, exit 3 (last good release stays active, readers see stale); `op` = operational, exit 4, safe to retry; `warn` = publishes. Severity: `high` = delivery blocked and integrity or SLA risk, `medium` = hold inside SLA, `low` = informational. Runbook anchors live in `docs/ops/runbook.md`.

| Code | Origin | Kind | Severity | Owner | Runbook anchor |
|---|---|---|---|---|---|
| `MISSING_PACKAGE` | spec | hold | medium (high after deadline) | customer-data-owner | `#rb-01-source-delay` |
| `CAPTURE_INCOMPLETE` | spec | hold | medium (high after deadline) | platform-oncall (throttle/timeout), customer-data-owner (403) | `#rb-01-source-delay`, `#rb-04-api-throttling` |
| `CONTRACT_HEADER` | spec | hold | medium | implementation-engineer | `#rb-02-header-drift` |
| `DQ_RECONCILIATION` | spec | hold | high | data-quality-owner | `#rb-06-dq-discrepancy` |
| `STALE_CANDIDATE` | spec | hold | low | operator (auto-resolves by new run) | `#rb-09-commit-ambiguity` |
| `PUBLISH_DEPENDENCY` | spec | op | high | platform-oncall | `#rb-08-partial-export` |
| `CHECKSUM_MISMATCH` | proposed | hold | high | customer-data-owner (intake), platform-oncall (export read-back) | `#rb-03-checksum-mismatch` |
| `IDENTITY_UNMATCHED` | proposed | hold | medium | implementation-engineer | `#rb-05-unmatched-identity` |
| `WAREHOUSE_ABORT` | proposed | op | medium | platform-oncall | `#rb-07-warehouse-abort` |
| `COMMIT_AMBIGUOUS` | proposed | op | high | operator + platform-oncall | `#rb-09-commit-ambiguity` |
| `SANDBOX_ACCESS_EXPIRED` | proposed | op | medium | platform-oncall | `#rb-10-expired-sandbox-access` |
| `CONTRACT_ADDITIVE_COLUMN` | proposed | warn | low | implementation-engineer | `#rb-02-header-drift` |

**Alert reasons and operational error codes (05):** alert reasons `DELIVERY_MISSED` (SLA missed at 09:00, high, platform-oncall, `#rb-01-source-delay`), `SCHEDULE_GAP` (unscheduled week older than the catch-up window, high, platform-oncall), `DISPATCH_FAILED` (4 failed dispatches, high, platform-oncall), `OPERATIONAL_FAILURE` (dispatcher/pipeline exception or transient retries exhausted, high, platform-oncall). Operational `error_code` values (never in the hold-code domain): `TRANSIENT_EXHAUSTED`, `WORKER_LOST`, `WAREHOUSE_ABORT`, `COMMIT_AMBIGUOUS`, `SANDBOX_ACCESS_EXPIRED`. Hold codes (PG `incident_code` domain) are the six spec codes plus `CHECKSUM_MISMATCH` and `IDENTITY_UNMATCHED`; `CONTRACT_ADDITIVE_COLUMN` is warning-only.

Mapping notes: `STALE_CANDIDATE` is the A07 outcome when a correction/rollback or a newer generation wins the race (candidate discarded, pointer unchanged). `CONTRACT_ADDITIVE_COLUMN` is the single warning for Birch W2's approved extra column (A06). `PUBLISH_DEPENDENCY` is used for partial/unverified export and for a missing dependency of publish (object store or PG unreachable). The state-machine effect of each code (`held`, `failed`, `blocked`) is in [05](05-control-plane-and-release.md); this table must stay in sync with it (Open issue 1).

### Alert dedup and payload

One notice per `(tenant, week_start, reason)`. `AlertSink.emit` first does `INSERT ... ON CONFLICT (tenant, week_start, reason) DO UPDATE SET occurrences = occurrences + 1, last_seen_at = now` on `alert_dedup` ([05](05-control-plane-and-release.md) DDL); the sink writes only while `emitted_at IS NULL`, then sets it (05 §3 `emit_once`). Later occurrences, including after the hold is resolved, increment `occurrences` and log `alert.suppressed`; resolution is visible through `status`/`audit_event`, not a second notice. Notice (one JSON line in `var/alerts.jsonl`, SNS message body in prod): `alert_id, ts, mode, tenant, week_start, reason, severity, owner, runbook (anchor), correlation_id, run_id, last_good_release_id, status ("open"), message_code`. No payload, path, token or HCP data. Machine-readable state is `launchpad status --json` (09 CLI, 05 fields), exit 0 when the query succeeds even if held.

## 5. Runbook structure

File `docs/ops/runbook.md`; one section per scenario with the fixed subheadings **Symptom / Diagnose / Owner / Safe to retry when / Do not / Customer message / Prevention**. Common diagnosis, step 0 for every scenario: `launchpad status --tenant T --week W --json` (gives `correlation_id`, `incident_code`, `last_good_release_id`), then filter logs `jq 'select(.correlation_id=="cor_...")'` (prod: CloudWatch `filter correlation_id = "cor_..."`), then `launchpad trace` for lineage. Customer messages are templates; placeholders `{tenant}`, `{week}`, `{last_good}`, `{eta}`; they never include payload values.

| # | Scenario / code | Diagnose by correlation ID (look at) | Owner | Safe-retry condition | Customer message |
|---|---|---|---|---|---|
| 01 | Source delay: `MISSING_PACKAGE` / `CAPTURE_INCOMPLETE` | `hold.recorded` with `source=package|capture`; `fdl_readiness=0`; intake head empty for `{week}` | customer-data-owner | Any time: dispatcher re-evaluates each tick; manual `deliver` only after package/capture exists. Replay is pinned so late arrival does not alter an old run | "The {week} delivery for {tenant} has not arrived. Current data remains the {last_good} release, marked stale. Please send the package; we will publish within {eta} of receipt." |
| 02 | Header drift: `CONTRACT_HEADER` (and `CONTRACT_ADDITIVE_COLUMN`) | `stage.end outcome=hold`, `source=package`, expected vs actual header column **names** (names only) in the hold detail | implementation-engineer | After a corrected package revision (new `package_id`) is ingested; never re-run the same package. Additive columns are retried only after config approval | "File header for {week} does not match the agreed contract (column renamed/missing). Nothing was published; {last_good} stays active. Please resend with the contract header." |
| 03 | Checksum mismatch: `CHECKSUM_MISMATCH` | `stage` = `package` (file vs manifest) or `export` (read-back vs expected), `err_class`, key prefix only | customer-data-owner / platform-oncall | Intake: only with a new package. Export: yes, after re-export into the same attempt key is verified (put-if-absent conflict with different sha256 fails closed, 01 §9) | "The files for {week} do not match their manifest checksums (possible transfer corruption). Please resend; {last_good} remains active." |
| 04 | API throttling: `CAPTURE_INCOMPLETE` (`retry_reason=http_429`) | `retry.scheduled` events (`retry_n`, capped Retry-After), `fdl_retries_total`; watermark and capture set unchanged | platform-oncall | Automatic within retry/deadline budget; manual `deliver` after Retry-After window. Permanent 403 is not retryable (credential owner fixes) | "The CRM API rate-limited our read for {week}. We are retrying within the agreed window; no partial data was used." |
| 05 | Unmatched identity: `IDENTITY_UNMATCHED` | `rows_held` vs `rows_matched` for stage `gate`; reason breakdown from 04 reason codes; no HCP ids in logs, use `trace` | implementation-engineer | After alias mapping/config fix (new `config_hash`) or a corrected package; then `replay` creates a new run key | "Some records for {week} could not be matched to known HCP identities, so the delivery is held. We need the missing alias mappings." |
| 06 | DQ discrepancy: `DQ_RECONCILIATION` | `quality_result` identity that failed (counts/sums before vs after join), `launchpad audit-release` if a release exists | data-quality-owner | Only after cause is fixed in data/config/model; retry of an unchanged plan deterministically fails again | "Totals for {week} failed our reconciliation checks; nothing was published. {last_good} remains active. Expected resolution {eta}." |
| 07 | Warehouse abort: `WAREHOUSE_ABORT` | `stage=warehouse` `outcome=error`, `err_class`, Snowflake query id or DuckDB file id in run record | platform-oncall | Always safe: each attempt builds a fresh namespace, nothing authoritative lives in the warehouse | "A processing step for {week} was interrupted. We are re-running it; published data is unaffected." |
| 08 | Partial export: `PUBLISH_DEPENDENCY` | `stage=export`, artifacts written vs expected set, read-back verify failures; no `release` row exists | platform-oncall | Yes: re-run export for the same attempt (put-if-absent + checksum compare); activation has not happened (invariant 1) | "Publishing {week} is delayed by an internal storage problem. No partial data was exposed; {last_good} remains active." |
| 09 | Commit ambiguity: `COMMIT_AMBIGUOUS` (`STALE_CANDIDATE`) | `activation.ambiguous`, `activation_key`, then compare PG `release`/`active_release.generation` with expected generation | operator + platform-oncall | Always safe to repeat the same activation: idempotent by `activation_key`; the repeat returns the committed result or `noop`. Never run a different promote to "fix" it | "Publishing {week} completed on our side but its confirmation was lost. We verified the state and confirm {release} is [active|not active]." |
| 10 | Expired sandbox access: `SANDBOX_ACCESS_EXPIRED` | `err_class` auth/expired on STS/Snowflake/Glue call, `source=api`/`warehouse`; `mode=prod` | platform-oncall | After credentials are renewed by the authorized owner; runs are replayable. Do not widen roles to "make it work" | "The sandbox environment credentials expired; the demo environment is paused. No customer data is affected (fictional data only)." |

## 6. Incident handoff and business-note templates

Redacted example incident: `docs/ops/incident-example-alder-w2-header-drift.md`, built from the A06 fixture (Alder W2 r1 `script_total` -> `script_volume`, fixed by r2). Outline (all sections required, no payload values, fictional tenant ids only):

1. Header: incident id (`INC-<year>-<seq>`), tenant, week, code, severity, owner, status, correlation_id.
2. Impact: who could not see what; what readers saw (W1 stale, W2 missing); deadline missed (yes/no).
3. Timeline (UTC, from the injected/demo clock): detection, hold recorded, alert emitted once, customer notified, fix received, replay, activation, confirmation.
4. Reason: code + one-sentence root cause.
5. Fix and replay: new package id, `deliver`/`replay` command shown with IDs, resulting `release_id` and generation.
6. Prevention: contract-check, config, monitoring, or runbook change.

**Business note** (<= 10 lines, handed to the customer owner; `docs/ops/business-note-template.md`): affected tenant/week; last good delivery (release id, week, published at); what readers see now (stale marker); reason in plain words; expected resolution (`{eta}`); confirmed fix (release id, activation time, totals check pass/fail) - the last line is filled only after verified activation.

## 7. Performance plan

Targets are goals for this portfolio profile, not measurements of ODAIA (spec §6). Allocation under test: Docker Desktop limited to 4 vCPU / 8 GiB. Code: `tests/bench/test_a14_*.py`; results `var/bench/{name}-{cold|warm}.json`; run by `make bench` ([09](09-deployment-and-infra.md)).

### 7.1 Benchmarks

| ID | What | Method | Target | Shape assertions (fail the bench, not just report) |
|---|---|---|---|---|
| B1 | Core fixture end-to-end demo | `make demo` timed wall to wall (both tenants W1+W2 flow incl. Alder r1 hold, r2 fix) | warm <= 300 s | Exactly the A01/A06 expectations: per tenant 4 mart rows, 3 plan rows, totals 14; Alder W2 r1 held `CONTRACT_HEADER`, then published 14/16 |
| B2 | API list latency | Synthetic 5,000-row release (generator seeded, in `tests/bench/`), 500 list requests, 5 concurrent clients, `limit=50`, walking cursors | p95 <= 500 ms | Every response 200; each page has 50 items (last page may be fewer); total rows seen = 5,000; no duplicate row keys; one release id across a walk |
| B3 | Scorer in RIE | 100 invocations after 10 warm-up, fixed input with known scores (U1 16, U2 3, U4 4; U3 excluded) | warm p95 <= 750 ms; cold sample reported separately | Each response equals expected scores byte-for-byte after canonical JSON; no errors |

### 7.2 Host resource capture and cold vs warm

Every result JSON has `host`: `docker info` (`NCPU`, `MemTotal`), OS, CPU model, Python/Node/Docker versions, `build_id`, `mode`, and peak container CPU/RSS sampled every 1 s from `docker stats --no-stream`. If `NCPU != 4` or `MemTotal` is not within 8 GiB +/- 5%, the file records `profile_match=false` and the verdict can be at most `unsupported`. **Cold** = fresh volumes, images already pulled, first run after `make down` + `make up`. **Warm** = a second consecutive run on the same stack with caches populated; B3 additionally excludes the first 10 invocations. Cold and warm are always separate files and never averaged.

### 7.3 Gap reporting

Result JSON: `{name, temperature, target, measured{p50,p95,max,n}, verdict: "met"|"missed"|"unsupported", shape_ok, gap?}`. Rules: a `missed` or `unsupported` verdict requires a `gap` object with `profile` (per-stage `fdl_stage_duration_seconds` breakdown plus `cProfile`/flame summary path) and `explanation`; never rendered as PASS. `shape_ok=false` is a test failure regardless of timing. BUILD_STATUS lists gaps in its own section ([08](08-testing-and-acceptance.md) §8).

### 7.4 Cost tracking

Per cloud run, `var/cost/{run_id}.json`: Glue `job_run_id`, `dpu_seconds` (from job run `ExecutionTime` x workers x DPU/worker), Snowflake `query_ids[]` and `credits_used` (query/metering history), Lambda `invocations`, `billed_ms`, `gb_seconds`, S3 PUT/GET counts, and `est_total_usd` from rates in `configs/cost.yml` with `basis:"estimate"` and the rate-card date. Local modes record `local_cpu_s` only. The same values feed `fdl_estimated_compute_units_total`. `make cloud-smoke` aggregates them into its report.

### 7.5 Cloud limits (set before provision; values are proposals for 09 to implement)

Glue: one job run per tenant delivery, `G.1X`, 2 workers, timeout 15 min, `MaxConcurrentRuns` 1. Snowflake: `XSMALL` warehouse, `AUTO_SUSPEND=60`, `AUTO_RESUME=TRUE`, a resource monitor with a monthly credit quota that suspends at 100%. Lambda: reserved concurrency 5, memory 256 MB, timeout 3 s. AWS Budgets alert at a documented sandbox ceiling. RDS smallest class, single AZ. All resources tagged `project=fdl`, `env`, `owner` (09 §7).

### 7.6 Teardown

`docs/ops/sandbox-teardown.md` (command surface in 09): ordered steps (stop K8s smoke namespace, empty versioned S3 buckets incl. versions, destroy Terraform stacks, drop Snowflake warehouse/database/roles/resource monitor, delete Secrets Manager secrets and KMS keys scheduled for deletion), then a verification step that lists resources by tag `project=fdl` and asserts zero. Local `make down` removes only demo-scoped resources; removing volumes needs an explicit extra command (spec §8).

## Spec traceability

| Spec text | Where |
|---|---|
| Runbook line 120 (10 scenarios, correlation-ID diagnosis, owner, safe retry, customer message, redacted incident, business note) | §3.3, §5, §6 |
| §6 Local identity, Cloud security, Isolation | §1 (details of tokens and RLS in 06) |
| §6 Observability (timings, rows, retries, readiness, delay, SLA, Glue, compute; incident codes; low-cardinality labels; one dedup notice) | §3, §4, alert dedup |
| §6 Performance (targets, host resources, cold/warm, shape assertions, gaps, cost, limits, teardown) | §7 |
| Redaction tests with sentinels (A09) | §2 |
| 01 invariants 6, 7; mode guards | §1, §2, §4 kind column |

## Review notes (all resolved in the [decision log](README.md#decision-log))

1. Incident-code to state mapping (`held` / `failed`) and the six proposed codes must be mirrored in 05 and 04 (`CHECKSUM_MISMATCH`, `IDENTITY_UNMATCHED`, `WAREHOUSE_ABORT`, `COMMIT_AMBIGUOUS`, `SANDBOX_ACCESS_EXPIRED`, `CONTRACT_ADDITIVE_COLUMN`).
2. 05 needs a `correlation_id` column (on `delivery_work`/`run`, copied to `audit_event`/`alert_dedup`) and a place for per-attempt stage metrics; 09 CLI `status --json` and `trace` must accept/emit it.
3. 04 decides whether unmatched identities hold the whole run (`IDENTITY_UNMATCHED`) or only row-quarantine below a threshold.
4. Cloud limit values in §7.5 are proposals; 09 owns final numbers.
5. A missed performance target makes A14 FAIL (measured gap) in 08; confirm no softer label is wanted.
