# 08 - Testing and Acceptance

Status: design. Binding inputs: [01-architecture](01-architecture.md) and spec §8 (fixtures, A01-A14), §9 (make targets, BUILD_STATUS). Referenced, not redefined: contracts/time [02](02-contracts-and-time.md), intake/capture + mock CRM fault-script format [03](03-intake-and-capture.md), reason codes/gates [04](04-normalize-model-reconcile.md), DDL/commit protocol [05](05-control-plane-and-release.md), API/UI [06](06-serving.md), Makefile/CLI/CI [09](09-deployment-and-infra.md), incident codes/redaction/benchmarks [07](07-security-ops-performance.md).

## 1. Test layers

| Layer | Path | Mode | Needs | In `make verify` |
|---|---|---|---|---|
| unit | `tests/unit/` | `test` | nothing external; `FrozenClock`, `FakeSleeper`, `NoFaults`/`ScriptedFaults` | yes |
| integration | `tests/integration/` | `test` | Compose `test` profile: real PostgreSQL 16 + MinIO (+ in-process mock CRM ASGI app, DuckDB, local Spark). No mocks for PG or object store | yes |
| e2e | `tests/e2e/` | `demo` for `make demo` / `make airflow-demo` flows, `test` otherwise | full Compose stack (Airflow, mock-crm, scorer RIE, API) | local ones yes; Airflow ones via `make airflow-demo` |
| parity | `tests/parity/` | `test` (Spark+DuckDB legs); Snowflake leg `prod` against sandbox | Parquet/dbt outputs | Spark/DuckDB leg yes; Snowflake leg NOT RUN without sandbox |
| bench | `tests/bench/` | `test` on a 4 vCPU / 8 GiB Docker allocation | full stack | no (`make bench`) |
| Playwright UI | `tests/e2e/ui/` | `test` | API + PG + scorer RIE + built `web/` | yes |
| cloud | `tests/e2e/cloud/` | `prod` against explicitly authorized sandbox | AWS/Snowflake credentials | no (`make cloud-smoke`) |

Conventions:
- Files `test_a<NN>_<topic>.py` (UI: `a11_<topic>.spec.ts`); functions `test_a<NN>_<behavior>`. Non-acceptance tests are named by module (`tests/unit/test_timebase.py`). `pytest -k a03` selects an acceptance ID.
- Markers: `unit integration e2e parity bench cloud ui airflow`. `--strict-markers`.
- **Skips are only allowed via the helper `not_run(reason)`**, which records `NOT RUN: <reason>` in `var/evidence/A<NN>/skips.json`. Plain `skip`, `xfail` and `-k` deselection of acceptance tests are lint errors (`conftest.py` hook fails collection).
- Mode guard test (unit): `prod` refuses fault hooks, clocks, `token mint`, `fixture-` credentials; `demo/test` refuse AWS credentials (01 §4).

## 2. Fixture generator

`scripts/gen_fixtures.py` (Windows: `scripts/gen_fixtures.ps1` calls it). Rules:
- **Deterministic:** a single `random.Random(20261109)`; no wall-clock or locale access; all timestamps derive from an injected `FrozenClock` set per scenario (e.g. W1 package `generated_at` = 2026-11-16T08:00:00Z); output is byte-stable (LF endings, sorted keys, fixed CSV column order). Re-running it must yield an empty `git diff`.
- **Expected values are independent:** `fixtures/expected/*.json` are hand-written constants taken from spec §8 (never emitted by the generator or by `launchpad`). Tests under `tests/` import expected values only from those files, never from `src/launchpad`. `fixtures/MANIFEST.sha256` pins every generated file; `tests/unit/test_a01_fixture_integrity.py` regenerates into a temp dir and compares against the checked-in tree and manifest.
- Time zones, week boundaries and the CSV/manifest contracts come from [02](02-contracts-and-time.md); the generator reads `configs/*.yml` and does not hardcode them.

### 2.1 Directory layout

```text
fixtures/
  MANIFEST.sha256
  expected/                      # hand-written, checked in, never generated
    golden.json                  # U1-U4 per tenant/week: score, channels, rx, totals
    isolated_capture.json        # 9/1/8/2/1/5 counts
    w2_revisions.json            # r1 hold, r2 (14,16), r3 (15,17), rollback (14,16)
    dst_weeks.json  failures.json  sentinels.json
  packages/{tenant}/{week_start}/r{n}/   # four CSV files (names per 02) + manifest.json
  crm/{tenant}/{window}/page-NNNN.json   # window: isolated | w1 | w2 | multiweek ; served by mock_crm
  faults/crm/*.yml               # mock-CRM response scripts (format: 03)
  faults/points/*.yml            # FaultInjector scripts (section 4)
  edge/{scenario}/               # failure and boundary fixtures (section 2.4)
  tenants/temp_tenant/           # A02 config + fixtures; configs_bad/ (bad delimiter, unknown key)
```

### 2.2 Tenants, IDs, golden table

- Tenants `alder` (Veeva-style, `veeva_vql`) and `birch` (Salesforce-style, `salesforce_soql`). Weeks W1 = 2026-11-09, W2 = 2026-11-16, each evaluated after close. A third window W0 = 2026-11-02 and W3 = 2026-11-23 exist only in the multiweek CRM store to supply out-of-week versions.
- Same base logical pattern in both tenants. **U1's CRM-namespace local ID is identical in both tenants** (e.g. `H-1001`), with different raw bytes (tenant-specific synthetic names, source record ids) so blob SHA-256s and object keys differ; canonical form is `{tenant}:{id}` (01 §8). U2-U4 local IDs are tenant-distinct. A cross-tenant canary row exists in each tenant only (alder-only `H-9001`, birch-only `H-9002`) so leaks are detectable.
- Each HCP has aliases in two namespaces (CRM and `rx`) with disjoint valid intervals. Boundary fixture `edge/alias_remap/`: one `rx` alias maps to U2 until date D and to U4 from D; an Rx row dated exactly D must go to the new owner (half-open interval).

| HCP | Brand/territory | CRM features (visible) | Rx | Eligible channels | Golden score |
|---|---|---|---|---|---|
| U1 | A/EAST | two distinct ENGAGED | 10 | REP_CALL | 16 |
| U2 | A/EAST | one ENGAGED | 0 (present, zero) | EMAIL | 3 |
| U3 | A/WEST | one ENGAGED | absent | none (DENY or UNKNOWN) | NULL, excluded |
| U4 | B/WEST | one SENT | 4 | REP_CALL | 4 |

Per tenant at selected-week grain: 4 mart rows, 3 field plan rows (U1, U2, U4), 3 matched Rx aggregate rows, brand A total 10, brand B total 4, overall 14. U2 (0) vs U3 (absent) tests "missing vs zero".

### 2.3 Isolated happy-week capture (`crm/{tenant}/isolated/`)

| Event | Physical records | Notes |
|---|---|---|
| e1 U1 ENGAGED | 2 | exact repeat of the same version (1 duplicate) |
| e2 U1 ENGAGED | 2 | v1 superseded by visible v2 |
| e3 U2 ENGAGED | 2 | original v1 superseded by a visible tombstone v2 |
| e4 U2 ENGAGED | 1 | the one visible U2 event |
| e5 U3 ENGAGED | 1 | |
| e6 U4 SENT | 1 | |

Expected (`expected/isolated_capture.json`): 9 physical, 1 duplicate, 8 distinct versions, 2 superseded, 1 visible tombstone, 5 matched visible events (4 `ENGAGED`, 1 `SENT`). The multiweek store adds versions in W0/W3 that must not change selected-week results.

### 2.4 Revisions and failure fixtures

W2 package revisions (Alder, `packages/alder/2026-11-16/`):

| Rev | Content | Expected |
|---|---|---|
| r1 | Required header `script_total` renamed `script_volume`; file checksums and `manifest.json` recomputed (so it is a contract issue, not corruption) | hold `CONTRACT_HEADER`; W1 stays active, served stale |
| r2 | Header restored | publish; totals 14, U1 16 |
| r3 | U1 Rx = 11 | publish second W2 release; totals 15, U1 17; rollback to r2 release gives 14 / 16; later exact replay of r3 does not reactivate |

Birch W2 r1: approved additive column in its config; publishes with one `CONTRACT_ADDITIVE_COLUMN` warning (07). Late correction: `edge/late_correction/` W1 r2 arriving after the cutoff.

Failure fixtures (spec line 158 list + A03/A05/A07 needs), under `fixtures/edge/`:

| Scenario dir | Content | Expected (reason codes per 04, incident per 07) |
|---|---|---|
| `unknown_mapping` | CRM alias/brand with no mapping | held rows / `IDENTITY_UNMATCHED` per 04 |
| `overlapping_intervals` | two valid alias intervals overlap; overlapping territory | hold (DQ) |
| `cutoff_edges` | events at cutoff -1 us, exactly cutoff, +1 us; week start/end instants | half-open: cutoff instant excluded (02 rule) |
| `invalid_scope` | tokens minted at test time with wrong key, audience, expiry, tenant, brand, territory (no static file) | 401 for bad/expired/missing token; consistent 404 for out-of-scope tenant/brand/territory/release (06 has no 403) |
| `checksum_mismatch` | package whose CSV bytes differ from manifest sha256 | `CHECKSUM_MISMATCH` |
| `stale_watermark` | capture whose watermark is behind cursor | `CAPTURE_INCOMPLETE`, cursor unchanged |
| `timeout`, `repeated_page_token`, `throttle_429`, `forbidden_403`, `malformed_record` | `faults/crm/*.yml` over `crm/*/w1` pages | A03 behaviors |
| `malicious_paths.txt` | `../`, absolute, `%2e%2e`, backslash, NUL, UNC inputs | unit validator rejects all |
| `late_correction` | see above | new run key, older replay unchanged |
| `wrong_warehouse_counts` | `faults/points/warehouse_drop_rows.yml` (section 4) | `DQ_RECONCILIATION` |
| `duplicate`, `tombstone`, `identity_conflict`, `rejected_version`, `unknown_brand` | A05 injections over the isolated capture | hold/exclude as 04 prescribes |
| `sql_fanout` | deliberately fan-out mart model `bad_mart.sql`, run only by the test | dbt/gate count identity fails |
| `dst/` | Configured tenant zones (alder America/Toronto, birch America/Vancouver): Toronto week 2026-10-26 (169 h, fall back 2026-11-01) and week 2027-03-08 (167 h, spring forward 2027-03-14); Vancouver weeks are 168 h after 2026-03-08 (permanent UTC-7, D18); cross-zone cutoff using both tenant zones | `expected/dst_weeks.json` |

## 3. Fixture-to-test independence checks

1. Expected files contain no value computed by `launchpad` (reviewed by hash + `git blame` policy: changes to `fixtures/expected/` need an explanatory commit message line `expected-change: <why>`).
2. `test_a05_*` asserts counts/sums before and after each join (checkpointed) against `expected/`, and logical fingerprints equal across Spark and DuckDB; the Snowflake fingerprint leg runs only in `prod` sandbox.

## 4. Fault-injection point catalog

`FaultInjector.hit(point_name)` (01 §5): `NoFaults` in demo/prod; `ScriptedFaults` in test reading the YAML at `LAUNCHPAD_FAULTS`. Script entry: `{point, action: raise|delay|kill|corrupt, arg?, after: <skip first k hits>, times: <n>}`; `kill` = `os._exit(137)` (simulates process death, no cleanup). Every hit that fires appends to `var/faults/hits-<pid>.jsonl`; tests assert the expected hit count so a fault can never pass vacuously. Each process gets its own script (A07 runs three workers, only one faulted).

| Point | Hit site | Used by | Typical action |
|---|---|---|---|
| `capture.page2_timeout` | HTTP client before the 2nd page request | A03 | raise `ReadTimeout` |
| `capture.before_commit` | capture commit, before PG tx | A03 | raise |
| `intake.before_head_advance` | after package stored, before intake head move | A07 | kill |
| `normalize.mid_write` | after first Parquet part | A07 | raise |
| `warehouse.abort_during_dbt` | in `dbt_build` | 07 runbook 07, A05 | raise `WarehouseAbort` |
| `warehouse.drop_rows_after_load` | after `load`, deletes N rows | A05 wrong counts | corrupt |
| `export.after_first_artifact` | after first artifact written | 07 runbook 08, A07 | kill |
| `export.corrupt_artifact` | before read-back verify | A10 / `CHECKSUM_MISMATCH` | corrupt |
| `activate.after_lock_before_recheck` | holding scope lock, before staleness recheck | A07 (race vs correction/rollback) | delay |
| `activate.mid_projection` | half of `serving_hcp_weekly` rows inserted in the tx | A07 (no partial rows) | raise |
| `activate.before_commit` | all writes done, before `COMMIT` | A07 | kill |
| `activate.after_commit_before_ack` | after `COMMIT`, before returning/acking | A07 (lost ack, recovery) | kill |
| `scorer.invoke_error` | `LambdaScorer.score` | A11 API-level test | raise (503 path) |

A07 expectations: after `before_commit` kill, retry yields one generation advance and no serving rows from the dead tx; after `after_commit_before_ack` kill, retry returns the already-committed release (`noop`, same `activation_key`), generation advanced exactly once; three concurrent re-runs of r2 give one transition; a stale candidate racing a correction/rollback ends `STALE_CANDIDATE` and does not supersede the current generation. Logical artifact fingerprints are equal across all attempts.

## 5. Playwright plan (A11)

Location `tests/e2e/ui/`, config `tests/e2e/ui/playwright.config.ts`: Chromium, `trace: 'off'`, `video: 'off'`, `screenshot: 'off'` (traces/videos capture headers). Tokens come from `launchpad token mint` in global setup, handed to the SPA as defined in [06](06-serving.md); tests assert the URL never contains the token and `localStorage`/`sessionStorage` hold none. Screenshots only via helper `snap(page, name)`: first asserts the page URL, DOM text, storage and (for any input) values contain no token/sentinel, then writes to `var/evidence/A11/screens/`. Data: fixture release seeded by the generator + `launchpad deliver`.

| Test | Steps and assertions |
|---|---|
| `a11_keyboard_navigation` | Complete the list task with keyboard only (Tab/Shift-Tab/Enter/Space/arrow where 06 defines), visible focus on every stop, no keyboard trap, skip link |
| `a11_held_and_latest_states` | Alder after A06: latest shows W1 with stale marker and W2 held `CONTRACT_HEADER`; Birch shows W2 current; text, not color alone |
| `a11_filter_and_page` | Filter brand/territory, page forward/back; counts and row sets match the fixture release |
| `a11_cursor_pinned_across_correction` | Open page 1, run `launchpad correct` + `promote` (r3), click next: rows still from the original release (pinned cursor); refresh: first page shows new generation (U1 = 17) |
| `a11_score_503` | Stop the `scorer` container; score preview shows the 503 error state, list still usable; restart restores |
| `a11_score_flag_off` | Server with flag off: preview control absent/disabled per 06 and the API refuses |
| `a11_scope_errors` | Token missing a territory or with invented tenant: 401 (unknown tenant) or 404 (out-of-scope filter) per 06, no data from other tenant |
| `a11_golden_default_score_parity` | Default weights display U1 16, U2 3, U4 4, U3 excluded, equal to `expected/golden.json` and to a direct Lambda RIE call |
| `a11_empty_data` | Tenant with no release: empty state with guidance, no console errors |
| `a11_axe_core_pages` | `@axe-core/playwright` with tags `wcag2a, wcag2aa, wcag21aa` on the two core pages (planning list and release/status page; names per 06): zero violations at all impact levels; results saved as `var/evidence/A11/axe-<page>.json` |

## 6. Acceptance matrix

Result rules (all IDs, applied by `scripts/build_status.py` from `var/evidence/A<NN>/result.json`):
- **PASS**: every listed test file ran, zero failures/errors/skips, and the evidence artifact exists and passes its check.
- **FAIL**: any test failed or errored, or evidence is missing/inconsistent after tests ran, or (A14) a benchmark verdict is `missed`/`unsupported`/`shape_ok=false`.
- **NOT RUN**: any listed test was skipped via `not_run(reason)`, a prerequisite (credentials, cluster, Snowflake) is absent, or the command was not invoked. A partially run ID is NOT RUN, never PASS.

Evidence directory `var/evidence/A<NN>/` holds `result.json` = `{id, status, command, mode, build_id, started_at, tests:[{nodeid, outcome}], skips:[{test, reason}], artifacts:[{path, sha256}]}`; artifacts are redacted (07 §2) and secret-scanned.

| ID | Test file(s) under `tests/` | Command | Mode | Evidence artifact | Notes on PASS |
|---|---|---|---|---|---|
| A01 | `e2e/test_a01_demo_golden.py`, `unit/test_a01_fixture_integrity.py`, dbt tests run by the demo | `make demo` | demo | `var/demo/demo_report.json` (IDs + assertions), published artifacts listing, dbt `run_results.json` | Both tenants discover/register/HTTP intake/Spark/DuckDB-dbt/publish; golden incl. missing-vs-zero and channel fallback; no cloud credentials present |
| A02 | `unit/test_a02_config_strict.py`, `integration/test_a02_temp_tenant.py` | `make verify` | test | config-diff JSON (only config + fixture files changed), dry-run and dispatch output | Temp tenant (alder aliases + adapter pattern) reaches golden-equivalent output; bad delimiter and unknown key rejected |
| A03 | `integration/test_a03_http_adapters.py` | `make verify` | test | per-scenario capture/cursor snapshots; fault `hits-*.jsonl` | Both adapters, 2+ pages; 429 recovers; Retry-After capped (FakeSleeper records sleeps); 403 permanent; page loop; page-2 timeout; malformed record; after failure watermark + committed set unchanged; retry gives exactly one committed capture |
| A04 | `unit/test_a04_timebase_dst.py`, `integration/test_a04_bitemporal.py` | `make verify` | test | `expected/dst_weeks.json` comparison output | 167 h/169 h weeks, cross-zone cutoff, half-open edges, cutoff pinning, late correction, moved event, exact replay keeps prior visible version |
| A05 | `integration/test_a05_dq_holds.py`, `parity/test_a05_engine_parity.py`, dbt singular/schema tests | `make verify` | test (Snowflake leg: prod sandbox) | checkpointed counts JSON, fingerprint comparison | All injections hold as 04 prescribes; counts/sums equal before/after joins; Spark vs DuckDB fingerprints equal. Snowflake leg NOT RUN without sandbox, reported separately and does not turn the local result into FAIL |
| A06 | `e2e/test_a06_scheduled_weeks.py` (real Airflow DAG, marker `airflow`), `integration/test_a06_dispatcher_missed.py` | `make airflow-demo` (e2e) + `make verify` (integration) | demo (e2e) / test | Airflow DAG run history JSON, `var/alerts.jsonl`, `status --json`, release manifests, W1/W2 pointers per tenant | Birch W2 published with one additive-column warning; Alder serves W1 stale + W2 `CONTRACT_HEADER` + missed after deadline; r2 activates W2 and late status shown; exactly one alert per tenant/week/reason |
| A07 | `integration/test_a07_activation_faults.py`, `integration/test_a07_concurrency.py` | `make verify` | test (real PG, multi-process) | PG state dump (generation, `audit_event`), artifact fingerprints, fault hits | Section 4 expectations; no partial serving rows; one generation transition for 3 concurrent runs |
| A08 | `e2e/test_a08_backfill_promote_rollback.py` | `make verify` | test | `audit_event` history JSON, pointer snapshots | Backfill dry-run leaves pointer unchanged; authorized promote gives release with U1 17; rollback gives 16 and keeps both manifests; exact replay of r3 does not reactivate |
| A09 | `integration/test_a09_auth_isolation.py`, `integration/test_a09_rls_pool.py`, `integration/test_a09_redaction_sentinels.py` | `make verify` | test | sentinel scan report (zero hits + positive control), auth matrix | API and direct `lp_api` DB reads under both tenants with identical HCP IDs, wrong scope, invalid/expired/missing token, reused pooled connection; redaction scan over logs, manifests, UI/API responses |
| A10 | `integration/test_a10_audit_trace.py` | `make verify` | test | audit-release JSON for tampered copy, trace output for U1 | Modified Parquet value detected by DataFusion (row/count/sum) and by checksum (byte divergence); trace links U1 output to canonical rows and raw inputs |
| A11 | `e2e/ui/a11_*.spec.ts` (section 5), `integration/test_a11_api_scorer.py` (API + Lambda RIE contract) | `make verify` | test | Playwright JSON report, axe JSONs, token-free screenshots | All section 5 tests ran, zero axe violations |
| A12 | `e2e/test_a12_airflow_dispatch.py` (real DAG under Compose); CI commands in 09 | `make airflow-demo`, `make kind-smoke`, `make cloud-plan`, CI workflow | demo / test | `var/evidence/A12/commands.json` = command + exit status for: DAG dispatch, cloud IaC render on validated inputs, kind smoke with readiness, lint, type check, unit+integration, lockfile check, container builds, secret detection | PASS only if every listed command ran and exited 0; commands not executed locally are NOT RUN with reason (CI log link recorded when CI ran them) |
| A13 | `e2e/cloud/test_a13_lifecycle.py` (S3/Glue/Snowflake), `e2e/cloud/test_a13_lambda.py`, `e2e/cloud/test_a13_k8s.py` | `make cloud-plan` then `make cloud-smoke` | prod (sandbox) | per-part report: S3 checksums, Glue run id, Snowflake query ids, dbt results, digest parity, cost JSON (07 §7.4), Lambda known-input results, kubectl smoke | Reported as three separate rows A13a lifecycle (includes one held candidate + corrected release), A13b Lambda, A13c EKS: each PASS/FAIL/NOT RUN with reason. A13c is NOT RUN when no authorized cluster exists |
| A14 | `bench/test_a14_b1_demo.py`, `bench/test_a14_b2_api.py`, `bench/test_a14_b3_scorer.py`, `e2e/test_a14_docs_present.py` | `make bench` (+ `make verify` for docs test) | test | `var/bench/*.json` (07 §7), README/runbook/incident example/UAT sign-off presence + redaction scan | PASS needs all three benchmarks `met` on a matching host profile with shape assertions true, runbook + redacted incident + business-note template + signed-off fictional UAT (`docs/uat/UAT-signoff.md`) present, and evidence files secret-scanned. A missed target is FAIL (measured gap) with its gap object |

## 7. Command semantics

- `make verify` runs unit, integration, parity (local legs), local e2e, Playwright, dbt tests; it does not run `bench`, `cloud-*`, `kind-smoke` or `airflow-demo` (09 defines exact targets; Windows equivalents are `.ps1` scripts). It ends by running `scripts/build_status.py`.
- Exit statuses of make targets follow pytest (non-zero on any FAIL); NOT RUN does not fail `make verify` but is printed and written to BUILD_STATUS, so it is never mistaken for PASS.
- `make demo` prints IDs and exact assertions (A01 evidence) and returns 0 only if all assertions held.

## 8. `docs/BUILD_STATUS.md` template

Generated by `scripts/build_status.py`; hand-editing result cells is not allowed (the script overwrites them). Static prose outside the generated markers may be edited.

```markdown
# Build status

Build: `<build_id>` | Generated: <UTC time> | Host: <OS, NCPU, MemTotal> | Commit: <sha>
Legend: PASS = all tests ran and passed with evidence; FAIL; NOT RUN = skipped or prerequisite missing (reason given).

<!-- generated:start -->
| ID | Command | Mode | Result | Tests (ran/passed/skipped) | Evidence | Notes |
|---|---|---|---|---|---|---|
| A01 | `make demo` | demo | PASS | 3/3/0 | `var/evidence/A01/` | |
| ... A02-A12 same columns ... | | | | | | |
| A13a | `make cloud-smoke` | prod | NOT RUN | 0/0/1 | - | reason: no authorized sandbox credentials |
| A13b | `make cloud-smoke` | prod | NOT RUN | | | |
| A13c | `make cloud-smoke` | prod | NOT RUN | | | reason: no authorized cluster |
| A14 | `make bench` | test | FAIL | | `var/bench/` | measured gap B1 cold 412 s > 300 s; see gap object |

## Skip ledger
| Test | Reason |
|---|---|
| tests/parity/test_a05_engine_parity.py::snowflake_leg | NOT RUN: no Snowflake sandbox |

## Measured gaps
| Benchmark | Target | Measured | Profile | Explanation |

## Reproduce
Exact commands per ID (copy of the Command column) and the `make doctor` output.
<!-- generated:end -->
```

## Spec traceability

| Spec text | Where |
|---|---|
| §8 golden data (injected clock, independent expected values, duplicated ID across tenants, aliases, boundary remap) | §2, §2.2, §3 |
| U1-U4 table, per-tenant expected counts and totals | §2.2 |
| Isolated happy-week (9/1/8/2/1/5, 4+1) and multiweek extras | §2.3 |
| W2 r1/r2/r3, rollback, Birch additive column, failure fixture list (line 158) | §2.4 |
| A03/A07 fault and timing tests | §4 |
| A11 Playwright, axe, no tokens in screenshots (§6 isolation) | §5 |
| A01-A14 given/when/then and evidence | §6 |
| §9 `docs/BUILD_STATUS.md`, tests named by acceptance ID, make targets, skips shown | §1, §7, §8 |
| A13 separate PASS/FAIL/NOT RUN | §6 (A13a/b/c) |

## Review notes (all resolved in the [decision log](README.md#decision-log))

1. 06 must name the two core pages for axe, the SPA token handoff, and the flag-off behavior assertions used in section 5.
2. (Resolved) DST fixtures use the configured tenant zones America/Toronto and America/Vancouver.
3. 03 owns the mock-CRM fault-script format and whether `timeout` is a scripted hang or a transport exception; 04 owns the reason codes expected in section 2.4.
4. `make verify` scope here includes Playwright and local parity; 09 must wire it, and `scripts/build_status.py` and `not_run()` helper need a place in 09's CI.
5. A14 maps a missed benchmark to FAIL (measured gap); confirm. A13 is split into A13a/b/c rows in BUILD_STATUS, and A06/A12 use `make airflow-demo` for real-DAG evidence.
