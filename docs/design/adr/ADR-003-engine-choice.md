# ADR-003: Engine choice

Status: Accepted (design phase). Related: [01-architecture](../01-architecture.md) §3, §11; [research-notes](../research-notes.md) §3, §7, §8.

## Context

The pipeline needs five engines with different jobs: heavy-ish file normalization, relational modeling with tests, a control/serving store with transactional guarantees, an independent audit, and a workflow scheduler. The spec fixes the roles (spec §2): Spark/Glue for normalization, SQL/dbt for modeling, PostgreSQL for control state, DataFusion for independent audit, Airflow for scheduling. The same code must run locally (Docker, laptop) and in AWS. Fixtures are small (thousands of rows), so local engines must be light; cloud must show a realistic path.

## Decision

1. **Normalization: PySpark**, one job module `launchpad.normalize.job.main`, run by `LocalSparkRunner` (`local[*]`, pyspark 3.5.x, JRE 17) and by `GlueRunner` (Glue 5.0 runtime, Spark 3.5.4, Python 3.11; one `StartJobRun` per tenant delivery). It imports no PG or boto3, so the Glue bundle stays small. Parity is checked in the Glue 5 local image.
2. **Modeling and joins: dbt** with one project and two profiles. Temporal joins, dedup and gate-ready aggregates live in SQL models, not in Spark.
3. **Warehouse: DuckDB locally (dbt-duckdb), Snowflake in the cloud (dbt-snowflake)**. Warehouse state is rebuilt per attempt in an attempt namespace and is never authoritative.
4. **Control and serving: PostgreSQL 16** (Compose locally, RDS in cloud). It holds release visibility, delivery state and the `serving_hcp_weekly` projection with RLS; the activation transaction needs row locks, unique constraints and RLS, which the warehouses do not provide.
5. **Independent audit: DataFusion** (Python, reads release Parquet) recomputes totals separately from dbt/Spark so a modeling bug cannot confirm itself.
6. **Orchestration: Apache Airflow 3.1.8**, LocalExecutor locally, in its own image with its constraints file and a separate app venv (`@task.external_python`), because Airflow's pinned SQLAlchemy, httpx and pyspark 4.x clash with the app. Airflow only calls stage handlers; it holds no business logic. Airflow 3.4.0 exists (2026-11) and supports Python 3.11; upgrade is a version-pin change recorded as a follow-up, not a redesign, because DAG files import only Airflow and the stdlib and runs use explicit `dag_run_id`.

## Alternatives considered

- **Pandas/Polars instead of Spark**: simpler locally, but the spec requires a Glue Spark job with a shared entry point and the cloud story needs it. Rejected.
- **Spark for the whole model (no dbt)**: harder to test relationally, no Snowflake path. Rejected.
- **Only DuckDB everywhere (MotherDuck or file)**: breaks the required Snowflake cloud path and X-Small cost story. Rejected.
- **Only Snowflake**: no free local run, needs credentials for CI. Rejected.
- **Warehouse as control store**: no row-level locks or conditional uniqueness for exactly-once activation. Rejected.
- **Auditor in the same engine as the model**: not independent. Rejected. DuckDB reading the Parquet was also rejected as auditor for the same reason (it is the local model engine).
- **Airflow 3.4.0 now**: supported and newer, but the spec cites 3.1 semantics and tests (T7) target them; the extra surface has no requirement. Deferred.
- **Airflow with the app installed in the same venv**: dependency conflicts (research notes §8). Rejected for the external-venv design.
- **Glue 5.1 / 6.0**: 5.1 is a drop-in (Spark 3.5.6) and allowed by a Terraform variable; 6.0 (Spark 4, Python 3.13) is out of scope.

## Consequences

- Two dependency sets exist: app (`uv.lock`) and Airflow (constraints). The Airflow image installs the wheel into `/opt/launchpad-venv`; a CI container job proves both import.
- Spark startup time (~10-20 s locally) is part of the warm-stack time budget measured by `make bench`.
- DuckDB and Snowflake SQL dialect differences are limited by one dbt project and a dbt macro layer; parity tests compare digests across engines where credentials exist (A13) and against fixtures locally.
- Pinned versions depend on lock resolution (dbt-duckdb with DuckDB 2.x unverified); fall back to duckdb 1.5.x per 01 §11.
- DataFusion object-store reads from MinIO/S3 are unverified (research notes §7); the auditor may use files fetched through the `ObjectStore` port.
