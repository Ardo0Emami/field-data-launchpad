# 01 — Architecture

Status: **Approved baseline**. Source: the project build specification, §§2–9 (kept outside the repository; section numbers below refer to it). Where this design and the spec disagree, the spec wins, and the conflict is fixed here first.

This document fixes the decisions that every other design doc depends on: run modes, components, ports, module layout, identifiers, storage layout, naming and doc ownership. The detailed docs may refine these decisions but must not contradict them.

## 1. Problem in one paragraph

Two fictional life-sciences customers (`alder`: Veeva-style CRM, `birch`: Salesforce-style CRM) each send one weekly package of four CSV files, and their CRM activity is captured over HTTP. Every week the system builds a candidate HCP planning dataset for each tenant. The candidate passes contract, temporal and reconciliation gates, and only then is it published as an immutable, versioned release. A broken feed holds only that tenant/week. Readers keep getting the last good release, marked stale. A correction replaces the whole snapshot and activates through the same path, exactly once. Serving (FastAPI + React + Lambda scorer) reads only rows projected from a committed release.

## 2. System context

```mermaid
flowchart LR
    subgraph Sources["Synthetic sources"]
        CRMA["Veeva-style CRM mock<br/>(alder)"]
        CRMB["Salesforce-style CRM mock<br/>(birch)"]
        DROP["Weekly package drop<br/>(4 CSV + manifest.json)"]
    end
    OP(["Operator / implementation engineer<br/>launchpad CLI"])
    RV(["Reviewer / field planner<br/>browser"])
    FDL["Field Data Launchpad"]
    ALERT["Alert sink<br/>(JSONL file / SNS)"]
    CRMA -->|HTTP read-only| FDL
    CRMB -->|HTTP read-only| FDL
    DROP -->|ingest-package| FDL
    OP -->|deliver, replay, correct, promote, rollback, trace| FDL
    FDL -->|approved rows, status| RV
    FDL -->|one notice per tenant/week/reason| ALERT
```

Out of scope (fixed by spec §2): medical recommendations, outreach, writes into any CRM, runtime model inference, and real personal data anywhere.

## 3. Containers and data flow

```mermaid
flowchart TD
    subgraph Core
        CLI["launchpad CLI"]
        AF["Airflow: dispatcher + delivery DAGs"]
        H["Pipeline stage handlers<br/>(launchpad.pipeline)"]
        CAP["Capture (CRM adapters)"]
        PKG["Package intake"]
        NORM["Normalizer<br/>(PySpark job: local / Glue)"]
        WH["Warehouse + dbt<br/>(DuckDB / Snowflake)"]
        GATE["Reconcile + release gate"]
        EXP["Exporter + verifier"]
        ACT["Activator (PG commit protocol)"]
        AUD["DataFusion auditor"]
    end
    subgraph State
        OS[("Object store<br/>landing / normalized / releases")]
        PG[("PostgreSQL<br/>control + serving projection")]
    end
    subgraph Serving
        API["FastAPI /v1"]
        WEB["React SPA"]
        SC["Scorer (Lambda handler)"]
    end
    CLI --> H
    AF --> H
    H --> CAP & PKG & NORM & WH & GATE & EXP & ACT
    CAP --> OS
    PKG --> OS
    CAP & PKG --> PG
    NORM --> OS
    WH -->|reads normalized Parquet| OS
    GATE --> PG
    EXP --> OS
    ACT --> PG
    AUD -->|reads release Parquet| OS
    WEB --> API --> PG
    API --> SC
```

**Authority boundaries (spec §2, never violated):**

| Concern | Single source of truth |
|---|---|
| Release visibility, delivery state, intake head, cursors | PostgreSQL (`launchpad` app DB) |
| Artifact and raw bytes | Object store (S3 / MinIO) |
| Modeling | Warehouse (DuckDB locally, Snowflake in cloud), always rebuilt per attempt, never authoritative |
| Product reads | `serving_hcp_weekly` rows projected from a committed release |
| Independent check | DataFusion recomputation from release Parquet |

## 4. Run modes

One codebase. `LAUNCHPAD_MODE` ∈ {`demo`, `test`, `prod`} is read once by the composition root (`launchpad.wiring`). Each mode selects one adapter per port and a fixed set of safety flags. **Business logic never branches on mode.** Only `launchpad.wiring` and `launchpad.settings` may read it.

| Aspect | `demo` | `test` | `prod` |
|---|---|---|---|
| Purpose | Six-minute demo and `make demo` / `make airflow-demo` from a clean checkout | pytest, Playwright, CI, fault drills, benchmarks | Cloud deployment (AWS + Snowflake). The A13 live sandbox run is `prod` against a sandbox account. |
| Runtime | Docker Compose | Docker Compose services (same `compose.yml`, `test` profile) plus in-process code under pytest | AWS: S3, Glue, Snowflake, Lambda, RDS PostgreSQL, EKS (serving + Airflow) |
| Object store | MinIO through `S3ObjectStore` | MinIO through `S3ObjectStore` | AWS S3 through `S3ObjectStore` (same class, no endpoint override) |
| Normalizer runner | `LocalSparkRunner` (in-process `local[*]`) | `LocalSparkRunner` | `GlueRunner` (StartJobRun + poll) |
| Warehouse | `DuckDbWarehouse` + dbt-duckdb, one DuckDB file per attempt | same | `SnowflakeWarehouse` + dbt-snowflake |
| CRM source | `mock-crm` container, seeded fixtures | `mock-crm` (or in-process ASGI app) with fault scripts | Same synthetic mock deployed in the Airflow network (spec §2 table). No real CRM. |
| Clock | `DemoClock`: virtual instant in PG `demo_clock`, moved by `launchpad demo clock` | `FrozenClock` injected per test, plus `FakeSleeper` | `SystemClock`, `RealSleeper` |
| Scorer | Lambda image under RIE (`scorer` container) | RIE container or in-process handler | AWS Lambda (private, IAM-invoked) |
| Auth tokens | CLI mints short-lived tokens with a fixture key (`launchpad token mint`) | Test key and fixture tokens | External issuer key from Secrets Manager; `token mint` refuses to run |
| Score-preview flag | on | on (tests also cover off) | **off** by default |
| Fault injection hooks | disabled | enabled (`FaultInjector`) | **hard-disabled**: startup fails if `LAUNCHPAD_FAULTS` is set |
| Alert sink | JSONL file `var/alerts.jsonl` | in-memory or JSONL into a temp directory | SNS topic |
| Secrets | `.env` (fixture-only values, bound to localhost) | `.env.test` | Environment injected from AWS Secrets Manager. No secret values in manifests. |
| Logs | JSON to stdout | JSON captured in tests for redaction checks | JSON to stdout, then CloudWatch |

**Mode guards (enforced in `launchpad.settings`, unit-tested):**
- `prod` refuses: `DemoClock`/`FrozenClock`, fault hooks, `token mint`, the `demo clock` command, MinIO endpoint overrides and fixture credentials (a known sentinel prefix `fixture-`).
- `demo` and `test` refuse any AWS credential in the environment. They also refuse any non-localhost CRM base URL that is missing from the tenant allowlist.
- Every run records `mode` and `build_id` in `run` and in each release manifest. A release produced in one mode can never be activated by a process in another mode (activation checks this).

Why a virtual demo clock: the golden weeks W1 = 2026-11-09 and W2 = 2026-11-16 are in the past, but scheduling, cutoffs, lateness and "missed" status must behave as if those Wednesdays are happening now. `DemoClock` is shared by the CLI and Airflow through PostgreSQL, so the dispatcher DAG sees the same "now" as the operator.

## 5. Ports and adapters

Ports are small Python `Protocol`s in `launchpad.ports`. Each has exactly the adapters listed. Do not add others without an ADR.

| Port | Methods (indicative) | Adapters |
|---|---|---|
| `Clock` | `now() -> datetime (UTC, µs)` | `SystemClock`, `FrozenClock`, `DemoClock` |
| `Sleeper` | `sleep(seconds)` | `RealSleeper`, `FakeSleeper` |
| `ObjectStore` | `put_if_absent(key, bytes, sha256)`, `get(key)`, `head(key)`, `verify(key, sha256)` | `S3ObjectStore` (boto3; MinIO through `endpoint_url`) |
| `NormalizerRunner` | `run(plan_ref, attempt_id) -> StageManifest` | `LocalSparkRunner`, `GlueRunner`. Both execute `launchpad.normalize.job.main`. In Compose, Spark runs in the app image (`pyspark` + JRE 17). The Glue local image is used only by the parity check. |
| `Warehouse` | `load(stage_manifest, namespace)`, `dbt_build(namespace)`, `query_counts(namespace)` | `DuckDbWarehouse`, `SnowflakeWarehouse` |
| `Scorer` | `score(rows, weights, correlation_id)` | `LambdaScorer` (boto3 `lambda.invoke`; the RIE endpoint is reached through `endpoint_url` with function name `function`) |
| `AlertSink` | `emit(alert)` (deduplicated per tenant/week/reason in PG) | `JsonlAlertSink`, `SnsAlertSink` |
| `FaultInjector` | `hit(point_name)` | `NoFaults` (demo, prod), `ScriptedFaults` (test) |

The CRM adapters (`VeevaStyleAdapter`, `SalesforceStyleAdapter`) are selected per tenant by config (`adapter: veeva_vql | salesforce_soql`), not by mode.

## 6. Repository layout and module map

Spec §9 layout, with these fixed Python modules:

```text
field-data-launchpad/
  README.md Makefile compose.yml .env.example pyproject.toml uv.lock
  configs/                 alder.yml, birch.yml (+ temp tenant in tests)
  contracts/               JSON Schemas exported from Pydantic (tenant config, package manifest, release manifest, API)
  fixtures/                generated golden packages + CRM pages + expected values (checked in)
  scripts/                 fixture generator, demo script, Windows .ps1 equivalents of make targets
  src/launchpad/
    settings.py  wiring.py  ports.py  ids.py  canonical_json.py
    config/                tenant config models, loader, hash
    timebase/              business week, cutoffs, DST (pure functions)
    intake/                package manifest validation, ingest, intake head
    capture/               http client, veeva/salesforce adapters, capture commit, cursor
    mock_crm/              synthetic CRM HTTP app (demo/test/sandbox only)
    normalize/             Spark job (pure transforms) + local/glue entry points
    warehouse/             loaders (duckdb, snowflake), dbt invocation
    quality/               reconciliation identities, gate evaluation, reason codes
    export/                artifact writer, release manifest, semantic digest
    control/               PG repositories, scope lock, activation, idempotency
    pipeline/              stage handlers + task runner (shared by CLI and Airflow)
    scheduler/             dispatcher logic (pure); Airflow DAGs are thin wrappers
    audit/                 DataFusion auditor, trace
    api/                   FastAPI app, auth, cursors
    scorer/                Lambda handler (pure scoring) + container entry
    obs/                   JSON logging, metrics, alerts, redaction
    cli.py                 `launchpad` (Typer)
  dbt/                     one project, profiles for duckdb + snowflake
  airflow/dags/            dispatcher.py, delivery.py (imports only launchpad.scheduler/pipeline facades)
  db/migrations/           one versioned SQL migration set (app DB)
  web/                     React + TS + Vite
  infra/aws/ infra/snowflake/ infra/k8s/
  tests/                   unit/ integration/ e2e/ parity/ bench/   (test names carry acceptance IDs)
  docs/
```

Rules:
- One Python distribution (`launchpad`) and one TS app (`web`). The Lambda image, API image, Airflow worker venv and Glue artifact bundle are all built from this one distribution.
- Spark code imports only `launchpad.normalize`, `launchpad.contracts` and `launchpad.canonical_json`. It must not import PG or boto3, so the Glue bundle stays small.

## 7. Weekly delivery at a glance

```mermaid
sequenceDiagram
    autonumber
    participant D as Dispatcher (15 min)
    participant P as Delivery pipeline
    participant PG as PostgreSQL
    participant OS as Object store
    D->>PG: at Wed 06:00 local cutoff: upsert scope row + delivery_work(tenant, week, trigger)
    D->>P: trigger run (stable run id)
    P->>PG: pin plan: intake head package + committed captures ≤ cutoff, config hash, build id → run_key
    P->>OS: normalize (attempt namespace) → typed Parquet + stage manifest
    P->>P: load warehouse namespace, dbt build, reconcile, gates
    alt gate fails
        P->>PG: hold (incident code), last good release stays active
    else gate passes
        P->>OS: export artifacts (put-if-absent), read back + verify
        P->>PG: TX: lock scope row → recheck → insert release + serving rows → advance pointer generation → audit_event
    end
```

The detailed state machines are in [05](05-control-plane-and-release.md).

## 8. Identifiers and canonical forms

| Thing | Form |
|---|---|
| Canonical JSON | Sorted keys, compact separators, UTF-8, no NaN. One implementation: `launchpad.canonical_json.dumps`. |
| `package_id` | `sha256(canonical(manifest.json))` as lowercase hex (spec §3) |
| `config_hash` | `sha256(canonical(validated config))` |
| `run_key` | `sha256(canonical({tenant, week_start, capture_ids (sorted), package_id, cutoff, config_hash, build_id}))` (spec §5) |
| `activation_key` | `sha256(canonical({run_key, operation, expected_generation, target_release}))` |
| Externally visible IDs (`release_id`, `run_id`, `attempt_id`, `capture_id`, `work_id`, operation, correlation) | Prefixed UUIDv7 with opaque lowercase base32 body (26 chars): `rel_…`, `run_…`, `att_…`, `cap_…`, `wrk_…`, `op_…` (one CLI/DAG invocation), `cor_…` (correlation ID, 07 §3.3). Never sequential integers. |
| Canonical HCP ID | Tenant-qualified: `{tenant}:{hcp_id}` inside the warehouse. The API shows `hcp_id` within the caller's tenant only. |
| Timestamps | UTC `timestamptz` at µs precision. Business dates are `date` in the tenant timezone. |
| `build_id` | `git describe --always --dirty` + image digest when containerized |

## 9. Object store layout

Buckets: `fdl-landing`, `fdl-normalized`, `fdl-releases` (prod: `{env}-fdl-*` with versioning, Object Lock off, block public access, SSE-KMS).

```text
fdl-landing/{tenant}/blobs/sha256/{aa}/{sha256}                      # content-addressed raw bytes (files + CRM pages)
fdl-landing/{tenant}/packages/{package_id}/manifest.json             # submitted package manifest (immutable)
fdl-landing/{tenant}/captures/{capture_id}/manifest.json             # capture manifest listing page blobs (immutable)
fdl-landing/{tenant}/plans/{run_key}/plan.json                       # pinned plan incl. canonical config (04 §1.2; immutable)
fdl-normalized/{tenant}/{week_start}/{run_id}/{attempt_id}/{dataset}/part-*.parquet
fdl-normalized/{tenant}/{week_start}/{run_id}/{attempt_id}/_stage_manifest.json
fdl-releases/{tenant}/{week_start}/{attempt_id}/{hcp_weekly.parquet|field_plan.csv|reconciliation.json|manifest.json}
```

All writes use `put_if_absent`, which maps to S3 `If-None-Match: *`. On a conflict, read back and compare SHA-256. A different checksum fails closed. Readers never list a prefix; they follow keys recorded in PG or in manifests.

## 10. Databases

- **PostgreSQL 16**, one server locally. Databases: `launchpad` (app) and `airflow` (Airflow metadata), each with its own user.
- App DB roles: `lp_migrator` (owner, migrations only), `lp_pipeline` (writes control and serving tables), `lp_api` (read-only on the serving/control views, RLS enforced, `NOBYPASSRLS`, no raw/staging access), `lp_readonly_ops` (CLI status/trace).
- Tables (spec §5): `tenant`, `input_package`, `source_cursor`, `source_capture`, `delivery_work`, `run`, `attempt`, `quality_result`, `release`, `active_release`, `serving_hcp_weekly`, `audit_event`. Additions fixed here: `scope_control` (per tenant/week row that serializes intake head and activation), `idempotency_record`, `alert_dedup`, `demo_clock` (rejected in prod). [05](05-control-plane-and-release.md) owns the DDL.

## 11. Technology baseline

Tested version matrix. The facts behind each choice are in [research-notes.md](research-notes.md). Exact patch versions are resolved once into `uv.lock` / `package-lock.json` and recorded in `docs/BUILD_STATUS.md`.

| Component | Pin | Reason |
|---|---|---|
| Python (app, Glue parity, API, CLI) | 3.11 | Glue 5.0 baseline (spec §2) |
| Spark | Glue **5.0** job runtime (Spark 3.5.4); local `pyspark==3.5.4`; local image `public.ecr.aws/glue/aws-glue-libs:5` | Exact parity with the spec baseline. Glue 5.1 (Spark 3.5.6) is a drop-in upgrade; Glue 6.0 (Spark 4/Py3.13) is out of scope. |
| Airflow | 3.1.8 in its own image with `constraints-3.1.8/constraints-3.11.txt` | Matches the spec's cited 3.1 semantics (T7). Upgrading to 3.4 is a one-line change and is recorded as an ADR-003 follow-up. |
| dbt | dbt-core and dbt-snowflake on the same minor (1.12.x); dbt-duckdb latest compatible | If dbt-duckdb does not resolve with DuckDB 2.x, pin `duckdb` 1.5.x. The lock decides; do not hand-edit. |
| PostgreSQL | 16 | Supported by Airflow 3.1 and RDS |
| Object store (local) | MinIO, pinned by image digest of the last community release | Community releases stopped in 2025-10. `make doctor` runs a conditional-write self-test (second `If-None-Match: *` PUT must return 412) and **fails** if it does not. There is no racy head-then-put fallback. Any S3-compatible store that passes the self-test can replace MinIO with no code change. |
| Lambda scorer | `public.ecr.aws/lambda/python:3.12` | python3.11 Lambda is deprecated 2027-06-30. Scorer code stays 3.11-compatible, and its tests run inside the image. |
| Frontend | Node 24 or 26 LTS, React 19, Vite 8, TypeScript 5.x (the latest version typescript-eslint supports), `@playwright/test`, `@axe-core/playwright` | TS 7 is deferred until the lint/type toolchain supports it. |
| Kubernetes | kind v0.33 with `kindest/node:v1.36.x`; EKS 1.36 | Same minor for the local smoke and the cloud target. Manifests are validated against 1.36 (`kubeconform`). |
| Terraform | AWS provider `~> 6.x` pinned in `.terraform.lock.hcl` | — |

Airflow runs in its own image with its own constraints, because those constraints pin SQLAlchemy 2.0, httpx 0.28 and pyspark 4.x, which clash with the app. The app distribution is installed into a **separate venv** in that image (`/opt/launchpad-venv`). DAG tasks call stage handlers through `@task.external_python(python="/opt/launchpad-venv/bin/python")`. DAG files import only Airflow and the stdlib. Runs are triggered with an explicit `dag_run_id`, and no logic depends on Airflow's `logical_date`.

Build-time verifications (`make doctor` / CI): MinIO returns 412 on a conditional PUT; boto3 `lambda.invoke` reaches the RIE through `endpoint_url` (the path matches `/2015-03-31/functions/function/invocations`); and Airflow returns 409 on a duplicate `dag_run_id` via `/api/v2`. If any check fails, record it in BUILD_STATUS and fix the adapter. Do not weaken the invariant.

## 12. Cross-cutting invariants (test-backed)

1. A candidate becomes visible only through the activation transaction. No other code path writes `active_release` or `serving_hcp_weekly`.
2. Every customer-scoped key, join, query and object path includes `tenant`.
3. Replay of a pinned plan never touches the live source, wall time or the latest intake head.
4. Raw and artifact objects are never overwritten. Historical rows are never updated in place, except for state transitions on `run`, `attempt` and `delivery_work`, and pointer moves on `active_release`, all of which are audited.
5. Identical physical copies never inflate totals. Divergent copies of the same version always hold.
6. Logs, manifests, metrics labels and UI never carry payloads, secrets, full page tokens or HCP-level labels in metrics.
7. Exit codes: `0` success, `2` invalid invocation, `3` deterministic hold, `4` operational failure.

## 13. Design document map and ownership

| Doc | Owns |
|---|---|
| [01-architecture](01-architecture.md) | Modes, ports, layout, IDs, storage layout, invariants (this file) |
| [02-contracts-and-time](02-contracts-and-time.md) | Tenant config schema, package/manifest and CSV contracts, business clock, bitemporal join rules |
| [03-intake-and-capture](03-intake-and-capture.md) | Package ingestion, CRM mock protocols, HTTP client, cursor and capture commit |
| [04-normalize-model-reconcile](04-normalize-model-reconcile.md) | Spark job, loaders, dbt models, gates, audit identities, outputs, score, digest |
| [05-control-plane-and-release](05-control-plane-and-release.md) | PG DDL, state machines, DAGs, manual ops, idempotency, commit protocol, reader resolution |
| [06-serving](06-serving.md) | API contract, auth/RLS, cursors, score preview + Lambda, UI design, K8s serving |
| [07-security-ops-performance](07-security-ops-performance.md) | Security controls, observability, incident codes, runbook structure, performance plan |
| [08-testing-and-acceptance](08-testing-and-acceptance.md) | Golden fixtures, test layers, fault injection, A01–A14 mapping, Playwright |
| [09-deployment-and-infra](09-deployment-and-infra.md) | Compose, Makefile/PS1 commands, CLI surface, AWS/Snowflake/K8s IaC, CI |
| [adr/](adr/) | ADR-001 temporal correctness, ADR-002 release atomicity, ADR-003 engine choice, ADR-004 on-demand computation, ADR-005 run modes |
| [research-notes](research-notes.md) | Verified external facts and version pins (§12 T-sources) |
