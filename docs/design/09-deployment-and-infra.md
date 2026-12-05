# 09 — Deployment and infrastructure

Status: Design. Binding input: [01-architecture](01-architecture.md) (modes §4, ports §5, layout §6, buckets §9, DB roles §10, version matrix §11). Facts: [research-notes](research-notes.md). Owned elsewhere and only referenced here: K8s probes/resources/rollout ([06](06-serving.md)), DDL and DAG logic ([05](05-control-plane-and-release.md)), security controls and runbooks ([07](07-security-ops-performance.md)), acceptance mapping ([08](08-testing-and-acceptance.md)).

01 has no port table, so ports are fixed here (§1.2). Anything not listed is not published to the host.

## 1. Docker Compose (`compose.yml`)
### 1.1 Profiles and project names

| Profile | Services | Used by |
|---|---|---|
| `demo` | postgres, minio, minio-init, db-migrate, mock-crm, scorer, api, web, app | `make up`, `make demo` |
| `test` | same set as `demo` (same definitions, different env file and project name) | `make verify`, CI integration, Playwright, bench |
| `airflow` | airflow-init, airflow-api-server, airflow-scheduler, airflow-dag-processor | `make airflow-demo` (combined with `demo`) |

Implementation: each core service lists `profiles: ["demo", "test"]`; Airflow services list `profiles: ["airflow"]`.

- Demo project: `COMPOSE_PROJECT_NAME=fdl-demo`, `--env-file .env`. Test project: `fdl-test`, `--env-file .env.test`, different host ports (§1.2, offset +10000) and its own volumes, so test runs never touch demo data.
- Every resource created by Compose carries label `com.fdl.scope=demo` (or `test`). Reset and removal use this label (§3.3).
- Tooling-only service `app` has `command: ["sleep","infinity"]`; CLI calls use `docker compose run --rm app launchpad ...` (one-off) or `exec app` (warm). It is the only place Spark/dbt/DuckDB run in demo/test.
- Hardened defaults for all services: `restart: "no"`, `read_only: true` where the image allows it (api, web, scorer, mock-crm), `tmpfs: /tmp`, ports bound to `127.0.0.1` only (spec §4 / 01 §4: demo secrets are fixtures).

### 1.2 Services
| Service | Image | Host port (demo / test) | Container port | Depends on (condition) | Healthcheck |
|---|---|---|---|---|---|
| postgres | `postgres:16` (digest pinned) | 5432 / 15432 | 5432 | none | `pg_isready -U postgres` every 5 s, 12 retries |
| minio | `fdl/minio` (pinned digest of last community release, see 01 §11; fallback: any S3 store passing the 412 self-test) | 9000 / 19000 (S3), 9001 / 19001 (console, demo only) | 9000, 9001 | none | `mc ready local` or `curl -f http://localhost:9000/minio/health/ready` |
| minio-init | `minio/mc` (pinned) one-shot | none | none | minio healthy | exits 0 when buckets exist |
| db-migrate | `fdl/app` one-shot | none | none | postgres healthy | exits 0 when migrations applied and roles set |
| mock-crm | `fdl/app` | 8081 / 18081 | 8081 | db-migrate not needed; none | `GET /healthz` |
| scorer | `fdl/scorer` (Lambda base + RIE) | 9100 / 19100 | 8080 | none | TCP check on 8080 via `curl -s -o /dev/null -XPOST .../2015-03-31/functions/function/invocations -d '{"healthcheck":true}'` (handler answers 200 for this event) |
| api | `fdl/app` | 8000 / 18000 | 8000 | db-migrate completed, scorer started, minio-init completed | `GET /healthz` (liveness) and `GET /readyz` (PG reachable), see [06](06-serving.md) |
| web | `fdl/web` (nginx serving the Vite build; proxies `/v1` to `api:8000`) | 8080 / 18080 | 8080 | api healthy | `GET /` returns 200 |
| app | `fdl/app` | none | none | db-migrate completed, minio-init completed | `launchpad doctor --quick` (config loads, PG and bucket reachable) |
| airflow-init | `fdl/airflow` one-shot | none | none | postgres healthy | exits 0 after `airflow db migrate` and deployment of `airflow` DB role check |
| airflow-api-server | `fdl/airflow` | 8088 / n.a. | 8080 | airflow-init completed | `GET /api/v2/monitor/health` |
| airflow-scheduler | `fdl/airflow` | none | none | airflow-init completed | `airflow jobs check --job-type SchedulerJob --local` |
| airflow-dag-processor | `fdl/airflow` | none | none | airflow-init completed | `airflow jobs check --job-type DagProcessorJob --local` |

Airflow notes (Airflow 3.1.8, LocalExecutor, one container per component):
- No triggerer: no deferrable operators are used (YAGNI). No Celery/Redis/flower. No separate worker; LocalExecutor runs tasks inside the scheduler container.
- Config by env: `AIRFLOW__CORE__EXECUTOR=LocalExecutor`, `AIRFLOW__DATABASE__SQL_ALCHEMY_CONN=postgresql+psycopg2://airflow:...@postgres:5432/airflow`, `AIRFLOW__CORE__LOAD_EXAMPLES=False`, `AIRFLOW__SCHEDULER__CATCHUP_BY_DEFAULT=False`, `AIRFLOW__CORE__DAGS_FOLDER=/opt/airflow/dags`, simple auth manager with one admin user (`AIRFLOW__CORE__SIMPLE_AUTH_MANAGER_USERS=${AIRFLOW_ADMIN_USER}:admin`) whose password comes from `.env` through the passwords file written by `airflow-init` (demo and test only; the cloud chart uses a real auth manager, see §5.4), `AIRFLOW__API_AUTH__JWT_SECRET` and execution-API JWT secret from the env file (fixture values).
- DAG tasks use `@task.external_python(python="/opt/launchpad-venv/bin/python")` (01 §11); the app wheel is baked into `/opt/launchpad-venv`.
- Triggers use explicit `dag_run_id`; `make doctor` checks the 409 duplicate behavior against `/api/v2` (needs a JWT from `POST /auth/token`, handled by the doctor check).
- The airflow DB role/DB are created by the postgres bootstrap, not by Airflow.

### 1.3 PostgreSQL bootstrap (explicit)
`infra/compose/postgres-init/` is bind-mounted read-only to `/docker-entrypoint-initdb.d/` and runs once on a fresh volume:
1. `00-roles.sql`: creates roles `lp_migrator`, `lp_pipeline`, `lp_api` (`NOBYPASSRLS`, `NOINHERIT`), `lp_readonly_ops`, `airflow` with passwords from env (`psql -v` variables via a `00-roles.sh` wrapper reading `LP_*_PASSWORD`).
2. `01-databases.sql`: `CREATE DATABASE launchpad OWNER lp_migrator;` `CREATE DATABASE airflow OWNER airflow;` revokes `PUBLIC` connect on both.
3. Table grants are not in bootstrap; `db-migrate` (`launchpad` via `lp_migrator`) applies `db/migrations/*.sql` and the grants/RLS policies defined by [05](05-control-plane-and-release.md). `db-migrate` is idempotent (version table) and exits non-zero on drift.

A fresh volume is required to re-run the init scripts; `make down` keeps volumes, `make reset-demo` removes them (§3.3).

### 1.4 MinIO and buckets
`minio-init` runs `mc alias set`, then creates `fdl-landing`, `fdl-normalized`, `fdl-releases` with `mc mb --ignore-existing`, enables versioning (matches prod), and creates a service user `fdl-app` with a policy limited to those buckets (no admin). It exits 0 if all exist. Root credentials are used only here.

### 1.5 Volumes, networks, env files
| Name | Mounted in | Purpose | Bootstrap |
|---|---|---|---|
| `pgdata` | postgres | PG data | init scripts on first start |
| `miniodata` | minio | objects | `minio-init` job |
| `duckdb_work` | app, airflow venv tasks | per-attempt DuckDB files, Spark scratch | created empty; reset with demo |
| `var_demo` (bind `./var`) | app, api | `var/alerts.jsonl`, published artifacts for inspection (CLI-only, spec §2) | `make up` creates `./var`; WSL filesystem required |
| `airflow_logs` | airflow-* | task logs | created empty |
| `./fixtures` (ro bind) | mock-crm, app | golden packages and CRM pages | checked in |
| `./airflow/dags` (ro bind) | airflow-* | DAG files | checked in |

Networks: one bridge network `fdl` (service names resolve; no `network_mode: host`). Only the published ports above leave the project. The kind smoke joins this network directly (§5.3).

Env files (committed `*.example`, real copies git-ignored): `.env.example` -> `.env` (demo), `.env.test.example` -> `.env.test`. **Every demo/test credential lives only in these files**: PostgreSQL superuser and each role password (`LP_PG_*`), MinIO root and app user (`MINIO_ROOT_USER/PASSWORD`, `LP_S3_ACCESS_KEY/SECRET`), Airflow admin user and password (`AIRFLOW_ADMIN_USER/PASSWORD`, used by the simple auth manager instead of all-admins) and its JWT secrets, site users' passwords (`LP_USER_PASSWORD__*`, 06 §1.5), per-tenant CRM secrets (`ALDER_CRM_SECRET`, `BIRCH_CRM_SECRET`), the JWT signing/public keys and cursor HMAC keys. Other keys: `LAUNCHPAD_MODE`, `LP_S3_ENDPOINT_URL=http://minio:9000`, `LP_SCORER_ENDPOINT_URL=http://scorer:8080`, `LP_CRM_BASE_URL=http://mock-crm:8081`. The examples hold the placeholder `__GENERATE__`; `launchpad env init` (run by `make up`/`make verify` when the file is missing) copies the example and replaces each placeholder with `fixture-` + 24 random hex characters (keys: a fresh EC P-256 pair), so no shared password is ever published. All values carry the `fixture-` sentinel (01 §4). Demo and test reject real AWS variables (`AWS_ACCESS_KEY_ID` not starting with `fixture-` aborts startup, 01 §4); `make up` also fails if `AWS_*` is exported in the shell, as Compose would not pass them but the check keeps the rule visible.

### 1.6 Deployment diagram: local (demo/test)

```mermaid
flowchart LR
    subgraph Host["Developer host (WSL2 / Linux / macOS)"]
        BR["Browser :8080"]
        CLIH["make / scripts/*.ps1"]
        VAR[("./var<br/>alerts + inspection")]
    end
    subgraph NET["Docker network fdl (project fdl-demo | fdl-test)"]
        WEB["web nginx :8080"] --> API["api :8000"]
        API --> PG[("postgres:16<br/>DB launchpad + airflow")]
        API -->|"lambda.invoke endpoint_url"| SC["scorer (RIE) :8080"]
        APP["app: launchpad CLI<br/>Spark local, dbt-duckdb, DataFusion"] --> PG
        APP --> MINIO[("minio :9000<br/>fdl-landing / normalized / releases")]
        APP --> CRM["mock-crm :8081"]
        INIT["minio-init, db-migrate<br/>(one-shot)"] -.-> MINIO & PG
        subgraph AFP["profile airflow"]
            AAPI["airflow-api-server :8080"]
            ASCH["scheduler (LocalExecutor)"]
            ADP["dag-processor"]
            ASCH -->|"external_python /opt/launchpad-venv"| APP
        end
        AAPI & ASCH & ADP --> PG
    end
    BR --> WEB
    CLIH -->|"docker compose run/exec"| APP
    APP --> VAR
```

## 2. Images
One Python distribution (`launchpad`) is built once into a wheel by the builder stage and reused by every image. All Python images install from `uv.lock` (`uv sync --frozen --no-dev`, or `--extra spark --extra dbt` where needed). BuildKit cache mounts (`--mount=type=cache,target=/root/.cache/uv`) and a dependency-before-source layer order give the build cache; CI uses `docker/build-push-action` with `cache-from/to type=gha`.

| Image | Base | Contains | Used by |
|---|---|---|---|
| `fdl/app` | `python:3.11-slim` + `openjdk-17-jre-headless` (JRE 17 for Spark 3.5.x, matches Glue) | `launchpad` wheel, `pyspark==3.5.x` (lock decides, 01 §11), dbt-core/dbt-duckdb/dbt-snowflake, `dbt/` project, `db/migrations`, `configs/`, `contracts/`, DataFusion, uvicorn | app, api, mock-crm, db-migrate, CI integration, EKS `api` Deployment |
| `fdl/web` | build: `node:24` (or 26 LTS per 01 §11); runtime: `nginxinc/nginx-unprivileged` | `web/dist`, nginx conf proxying `/v1` | web, EKS `web` |
| `fdl/scorer` | `public.ecr.aws/lambda/python:3.12` (01 §11) | `launchpad.scorer` + its minimal deps only (no PG, no boto3 beyond the base image, no Spark); handler `launchpad.scorer.handler.handler` | scorer (RIE), AWS Lambda (pushed to ECR) |
| `fdl/airflow` | `apache/airflow:3.1.8-python3.11` | Airflow installed with `constraints-3.1.8/constraints-3.11.txt`; separate venv `/opt/launchpad-venv` with the `launchpad` wheel (own lock, no constraints clash); `airflow/dags` baked for K8s, bind-mounted in Compose | airflow-*, EKS Airflow chart `images.airflow` |
| `fdl/glue-parity` (CI/parity only) | `public.ecr.aws/glue/aws-glue-libs:5` | repo bind-mounted at `/home/hadoop/workspace`; runs `tests/parity` | `make verify` parity step (skipped with explicit reason when Docker image pull is not possible) |
| `postgres:16`, `fdl/minio`, `minio/mc` | upstream, digest pinned in `compose.yml` | none | infrastructure |

Rules:
- Image tags are `fdl/<name>:<build_id>` (01 §8) and `:dev`; digests are recorded in release manifests through `build_id`.
- Glue artifact bundle (`launchpad_normalize.zip` containing `launchpad.normalize`, `launchpad.contracts`, `launchpad.canonical_json`, plus the Glue entry `job.py`) is built by `make glue-bundle` from the same wheel via `uv build` + `zip`; its SHA-256 is an input to Terraform (§4.2).
- One Dockerfile per image in `docker/` (`app.Dockerfile`, `web.Dockerfile`, `scorer.Dockerfile`, `airflow.Dockerfile`), with a shared `builder` stage in `app.Dockerfile` that produces the wheel (`docker build --target wheel`).
- Non-root user in every image. `HEALTHCHECK` is not duplicated in Dockerfiles; Compose owns it.

## 3. Make targets and Windows equivalents
`make` is optional; every target is a thin wrapper over a script `scripts/<name>.sh` and an equivalent `scripts/<name>.ps1`, and over plain `docker compose` where listed. Run from the repo root inside the WSL filesystem (bind mounts and file watching are unreliable on `/mnt/c`); `make doctor` warns when the repo path starts with `/mnt/`.

### 3.1 Targets
| Target | PowerShell / plain equivalent | What it does | Exit behavior |
|---|---|---|---|
| `make doctor` | `scripts/doctor.ps1` (calls `docker compose run --rm app launchpad doctor` after prerequisite checks) | Host: `docker info`, Compose >= 2.24, free disk >= 10 GB, 4 CPU/8 GiB warning, repo not on `/mnt/`, `AWS_*` not set. Stack (needs `up`): MinIO conditional-write self-test (second `If-None-Match: *` PUT returns 412), boto3 `lambda.invoke` to RIE with `endpoint_url` reaches `/2015-03-31/functions/function/invocations`, Airflow returns 409 on duplicate `dag_run_id` (only if `airflow` profile is up), PG roles and RLS present, version matrix (Python, Spark, dbt, JRE) matches lock | 0 all pass; 4 any failed check (the fallback is never weakened, 01 §11); prints a table PASS/FAIL/SKIP with reason |
| `make up` | `scripts/up.ps1`; `docker compose --env-file .env --profile demo up -d --build --wait` | Creates `.env` from example if missing, builds images, starts demo profile, waits for healthchecks, runs `make doctor` stack checks, prints URLs | 0 healthy; 4 on timeout (prints failing service logs) |
| `make demo` | `scripts/demo.ps1`; `docker compose --profile demo run --rm app launchpad demo run` | Runs the scripted six-minute demo (`scripts/demo.py` is invoked by the `launchpad demo run` wrapper, not a new CLI surface beyond §4.3): W1 deliver, W2 break/hold, correct, replay, trace. Prints IDs and the exact assertions it checks. Assumes `up` was run (it runs `up` if not) | 0 every assertion passed; 3 never (holds are expected inside the script); 4 assertion or operational failure |
| `make airflow-demo` | `scripts/airflow-demo.ps1`; `docker compose --profile demo --profile airflow up -d --build --wait` then `docker compose run --rm app launchpad demo run --runner airflow` | Same scenario, but advances `DemoClock` and lets the dispatcher DAG trigger runs; polls the Airflow REST API; prints Airflow run IDs | same as `demo` |
| `make verify` | `scripts/verify.ps1` | Project `fdl-test`: `up` with `.env.test`, then in order: ruff, mypy, tsc, unit, integration, dbt build (duckdb), parity (if Glue image available), Playwright (a11y included), `launchpad audit-release` on fixtures. Core and Serving local acceptance only; never touches AWS | 0 all pass; non-zero from the first failing group (pytest exit mapped: 1 -> 4); skips are printed and recorded for `docs/BUILD_STATUS.md` |
| `make bench` | `scripts/bench.ps1` | Project `fdl-test`: records host resources, cold vs warm; end-to-end Core fixture demo timing, API p95 over 500 list requests at concurrency 5 on a 5,000-row release, Lambda p95 over 100 requests after warm-up plus cold sample. Writes `var/bench/*.json`. Method owned by [07](07-security-ops-performance.md) | 0 when it ran and produced results (missed targets are reported as gaps in the JSON/summary, never as pass); 4 if it could not run |
| `make kind-smoke` | `scripts/kind-smoke.ps1` | §5.3 | 0 pass; 4 fail |
| `make cloud-plan` | `scripts/cloud-plan.ps1` | §4.4; no credentials required for fmt/validate | 0 pass (plan step reported SKIPPED without creds); 4 on fmt/validate failure |
| `make cloud-smoke` | `scripts/cloud-smoke.ps1` | A13 live verification. Refuses to run unless `LAUNCHPAD_MODE=prod`, `FDL_CLOUD_CONFIRM=<account-id>` equals the caller account, and `terraform output` exists. Reports Glue/S3/Snowflake, Lambda, and AWS Kubernetes separately as PASS/FAIL/NOT RUN with reason | 0 all attempted pass; 4 any FAIL; 2 missing confirmation input |
| `make down` | `scripts/down.ps1`; `docker compose --profile demo --profile airflow --profile test down` | Stops and removes containers and networks; **keeps** volumes | 0 |

Additional helper targets (small, not in the spec list): `make glue-bundle`, `make fmt`, `make lint`, `make reset-demo`, `make destroy-demo`.

### 3.2 Plain-command quick path (no Make, no PowerShell)

```text
cp .env.example .env
docker compose --profile demo up -d --build --wait
docker compose --profile demo run --rm app launchpad doctor
docker compose --profile demo run --rm app launchpad demo run
docker compose --profile demo --profile airflow up -d --build --wait   # adds Airflow
docker compose --profile demo --profile airflow --profile test down
```

### 3.3 Reset and removal (scoped, explicit)
- `make reset-demo`: stops the demo project, deletes only volumes with label `com.fdl.scope=demo` (`docker volume ls -q --filter label=com.fdl.scope=demo | xargs docker volume rm`), truncates `./var/alerts.jsonl` and `./var/published/`, then runs `up`. It never touches the `test` project, other Compose projects, or `docker system prune`. It prints what it will delete and requires `--yes` (PowerShell: `-Yes`) when stdin is not a TTY.
- `make destroy-demo`: `reset-demo` volumes plus removal of `fdl/*` images and the `.env` copy is **not** performed; it removes containers, networks, volumes and images labeled `com.fdl.scope` only. Explicit command, never invoked by another target. Equivalent: `docker compose -p fdl-demo --profile demo --profile airflow down -v --rmi local`.
- Test project is removed with `docker compose -p fdl-test --profile test down -v` (called by `make verify` at start for a clean slate, and by CI).

## 4. Infrastructure as code
### 4.1 Layout

```text
infra/aws/
  versions.tf            # required_version >= 1.9; aws ~> 6.0 (lock pins 6.75.x or later resolved), snowflake provider NOT used here
  providers.tf  variables.tf  main.tf  outputs.tf  terraform.tfvars.example
  modules/{storage,glue,iam,scorer,alerts,budget}/
  .terraform.lock.hcl    # committed
infra/snowflake/
  00_bootstrap_admin.sql  # run once by an admin (ACCOUNTADMIN/SECURITYADMIN)
  10_objects.sql          # run by FDL_LOADER_ADMIN after step 2 trust
  README.md               # the two-step trust procedure
infra/k8s/
  base/  overlays/{kind,aws}/
```

Terraform covers AWS only. Snowflake objects are SQL scripts (spec §9 "bootstrap SQL") so no second provider needs to be pinned; this keeps `cloud-plan` credential-free. The two-step trust (§4.3) is a documented sequence between Terraform and SQL.

### 4.2 AWS resources (all names prefixed `${var.env}-fdl-`)
| Module | Resources |
|---|---|
| `storage` | 3 S3 buckets (`landing`, `normalized`, `releases`): versioning on, `aws_s3_bucket_public_access_block` (all four true), SSE-KMS with one customer KMS key (`aws_kms_key` with rotation), `bucket_key_enabled`, TLS-only policy (`aws:SecureTransport`), **conditional-write policy** denying `s3:PutObject` without `If-None-Match` on prefixes `*/blobs/*`, `*/packages/*`, `*/captures/*`, `*/_stage_manifest.json`, `fdl-releases/*` (`Condition: Null s3:if-none-match = true` -> Deny), lifecycle: abort incomplete MPU after 1 day, noncurrent versions expire after 30 days. Object Lock off (01 §9). Artifact bucket `artifacts` (private, same controls) holding the Glue bundle and `job.py`. |
| `glue` | `aws_glue_job` `${env}-fdl-normalize` (Glue 5.0 runtime `glue_version = "5.0"` default, variable allows `"5.1"`; `worker_type = "G.1X"`, `number_of_workers = var.glue_workers` (2 to 5), `max_retries = 0`, `timeout = var.glue_timeout_minutes`, `execution_class = "STANDARD"`), `--extra-py-files` pointing at the bundle (key contains the SHA-256), `--job-language python`, `--enable-metrics`, `--enable-job-insights false`. **One job definition; one `StartJobRun` per tenant delivery** with arguments `--plan_ref`, `--attempt_id`. `aws_glue_security_configuration` (S3 + CloudWatch KMS). Log group with 14-day retention. |
| `iam` | Five separate roles, no shared policies: `glue` (read `landing/*`, read/write `normalized/{tenant}/*`, read artifacts bucket, logs, KMS use), `loader` (Snowflake-integration reader role is separate, see §4.3; this role reads `normalized/*`, runs Glue `StartJobRun/GetJobRun` for this job only, `sns:Publish` none), `publisher` (write-only `releases/*` with `s3:PutObject`, `s3:GetObject` for verify; no delete; update to PG via network, not IAM), `serving` (EKS IRSA/Pod Identity: `lambda:InvokeFunction` on the scorer ARN only, read `secretsmanager:GetSecretValue` for its own secrets, **no S3**), `scorer` (Lambda execution role: logs only). Plus `snowflake_stage_reader` (the integration role, §4.3) and `airflow` (IRSA: Glue start/get, `sns:Publish`, secrets read, S3 read on landing/normalized/releases). No `*` resource except `logs:CreateLogStream/PutLogEvents` scoped to the log group ARNs. Permission boundary variable `permissions_boundary_arn` optional. |
| `scorer` | `aws_ecr_repository` `${env}-fdl-scorer` and `${env}-fdl-app`, `fdl-web`, `fdl-airflow` (scan on push, immutable tags, lifecycle keep 10), `aws_lambda_function` (package_type Image, `image_uri` from variable `scorer_image_uri` with digest, `memory_size = 256`, `timeout = 3` (API client read timeout 2 s, [06](06-serving.md) §4.3), `reserved_concurrent_executions = var.scorer_max_concurrency` (default 5), architectures from variable), `aws_lambda_permission` none for public; no function URL; log group retention 14 days. Lambda is not in a VPC (no data access; it receives rows and returns scores, ADR-004). |
| `alerts` | `aws_sns_topic` (KMS), subscription email from `var.alert_email` (optional), topic policy limited to `airflow` and `loader` roles. |
| `budget` | `aws_budgets_budget` monthly `var.monthly_budget_usd` with 50/80/100% notifications to `var.alert_email`; `aws_cloudwatch_metric_alarm` on Glue job failures; Secrets Manager secrets `${env}/fdl/pg`, `${env}/fdl/snowflake`, `${env}/fdl/token-issuer` as containers **without values** (`aws_secretsmanager_secret` only; values set out of band with `aws secretsmanager put-secret-value`, so no secret in state). |
| (root) RDS | `aws_db_instance` PostgreSQL 16, `db.t4g.micro` (variable), `publicly_accessible = false`, private subnets from variables, own security group allowing 5432 from the EKS node/pod SG only, `storage_encrypted`, `manage_master_user_password = true`, backup retention 1 (sandbox), `deletion_protection = var.protect` (default `false` for sandbox, `true` otherwise), `skip_final_snapshot` inverse. |
| (root) EKS | Not created by this Terraform: the spec requires only a documented path to an *existing* AWS Kubernetes cluster. Inputs `eks_oidc_provider_arn` and `eks_cluster_name` (optional) drive IRSA trust. |

Validated variables (each with `validation {}` and clear `error_message`): `env` (`^[a-z][a-z0-9-]{1,10}$`, one of `sandbox|stage|prod`), `region` (non-empty), `account_id` (12 digits, plan fails if it differs from `data.aws_caller_identity`), `tenants` (list, each `^[a-z][a-z0-9]{1,15}$`), `vpc_id`, `private_subnet_ids` (>= 2), `glue_workers` (2..5), `glue_timeout_minutes` (5..60), `scorer_max_concurrency` (1..20), `monthly_budget_usd` (> 0 and <= 500 in sandbox), `snowflake_storage_aws_iam_user_arn` and `snowflake_storage_external_id` (optional, empty on first apply; see §4.3), `scorer_image_uri` (`@sha256:` digest required), `glue_bundle_sha256` (64 hex), `kms_deletion_window_days` (7..30), `protect` (bool), `permissions_boundary_arn` (optional), `tags` (map, must include `owner`).

Providers pinned: `required_providers { aws = { source = "hashicorp/aws", version = "~> 6.0" } }`, `required_version = "~> 1.9"`; `.terraform.lock.hcl` committed with hashes for linux_amd64, linux_arm64, darwin_arm64, windows_amd64 (`terraform providers lock -platform=...`). State: local backend by default with `backend.tf.example` for S3 + DynamoDB lock; no backend is configured in committed code so `-backend=false` works.

### 4.3 Snowflake bootstrap (outline)
`00_bootstrap_admin.sql` (ACCOUNTADMIN, parametrized with `{{ENV}}` placeholders replaced by a `sed`/PowerShell template step):
1. Roles: `FDL_LOADER` (COPY and dbt build), `FDL_READONLY` (audit/read), `FDL_ADMIN` (owns objects; granted to `SYSADMIN`). No grant to `ACCOUNTADMIN`-owned objects at runtime.
2. `CREATE WAREHOUSE FDL_WH WAREHOUSE_SIZE='XSMALL' AUTO_SUSPEND=60 AUTO_RESUME=TRUE INITIALLY_SUSPENDED=TRUE MIN_CLUSTER_COUNT=1 MAX_CLUSTER_COUNT=1;` plus `CREATE RESOURCE MONITOR FDL_RM WITH CREDIT_QUOTA=<var> TRIGGER ON 80 PERCENT DO NOTIFY TRIGGER ON 100 PERCENT DO SUSPEND;` assigned to the warehouse.
3. `CREATE DATABASE FDL_{ENV}; CREATE SCHEMA FDL_{ENV}.STAGING;` Per-attempt schemas `FDL_{ENV}.<UPPER(attempt_id)>` (e.g. `ATT_01J9XYZ`, [04](04-normalize-model-reconcile.md) §3) are created by the loader and dropped by the retention job (Snowflake has no nested schemas). `FDL_LOADER` gets `CREATE SCHEMA` on database `FDL_{ENV}` only, never account-wide.
4. Service user `FDL_LOADER_SVC` (`TYPE=SERVICE`, key-pair auth, `DEFAULT_ROLE=FDL_LOADER`, `DEFAULT_WAREHOUSE=FDL_WH`), public key from variable; no password.
5. Storage integration, step 1: `CREATE STORAGE INTEGRATION FDL_S3_INT TYPE=EXTERNAL_STAGE STORAGE_PROVIDER='S3' ENABLED=TRUE STORAGE_AWS_ROLE_ARN='<snowflake_stage_reader role ARN>' STORAGE_AWS_EXTERNAL_ID='<our chosen external id>' STORAGE_ALLOWED_LOCATIONS=('s3://<env>-fdl-normalized/');` The external ID is chosen by us (random, from Terraform `random_id` or a variable) so `CREATE OR REPLACE` never regenerates it (research notes §4).
6. `DESC INTEGRATION FDL_S3_INT;` -> copy `STORAGE_AWS_IAM_USER_ARN` into Terraform variable `snowflake_storage_aws_iam_user_arn`; `STORAGE_AWS_EXTERNAL_ID` must equal our chosen value.

Two-step trust order: (a) `terraform apply` with the two Snowflake variables empty creates the role with a placeholder trust that only the account root can assume (role exists, ARN known); (b) run `00_bootstrap_admin.sql` using that ARN; (c) re-apply Terraform with the IAM user ARN and external ID so the trust policy is `Principal.AWS = <STORAGE_AWS_IAM_USER_ARN>`, `Condition.StringEquals sts:ExternalId = <id>`; (d) run `SELECT SYSTEM$VALIDATE_STORAGE_INTEGRATION(...)` (in `10_objects.sql` comments and `cloud-smoke`).

`10_objects.sql` (run as `FDL_ADMIN`): `CREATE FILE FORMAT STAGING.PARQUET_STRICT TYPE=PARQUET USE_LOGICAL_TYPE=TRUE BINARY_AS_TEXT=FALSE;` `CREATE STAGE STAGING.NORMALIZED_STAGE URL='s3://<env>-fdl-normalized/' STORAGE_INTEGRATION=FDL_S3_INT FILE_FORMAT=STAGING.PARQUET_STRICT;` grants: `USAGE` on warehouse, database, schemas; `USAGE` on stage and `READ`; `FDL_LOADER` owns the `ATT_*` schemas it creates; `FDL_READONLY` gets `SELECT` on future tables in database `FDL_{ENV}` (`GRANT SELECT ON FUTURE TABLES IN DATABASE`); `FDL_LOADER` granted to the service user only. `USAGE` on the integration to `FDL_ADMIN` only (stage creation), not to `FDL_LOADER`. COPY statements follow research notes §4 (explicit `FILES`, `ON_ERROR=ABORT_STATEMENT`, `MATCH_BY_COLUMN_NAME=CASE_INSENSITIVE`, no `FORCE`); owned by [04](04-normalize-model-reconcile.md).

### 4.4 `make cloud-plan`
Runs in `infra/aws` inside the pinned `hashicorp/terraform` container (or host Terraform if present): 
1. `terraform fmt -check -recursive`
2. `terraform init -backend=false -input=false`
3. `terraform validate`
4. If `AWS_PROFILE`/`AWS_ACCESS_KEY_ID` (or `AWS_WEB_IDENTITY_TOKEN_FILE`) is present **and** `FDL_CLOUD_PLAN=1`: `terraform init -input=false` (real backend or local) and `terraform plan -input=false -var-file=terraform.tfvars -out=plan.tfplan`; otherwise prints `plan: SKIPPED (no credentials)`.
Validation never needs credentials: provider blocks set `skip_credentials_validation = true`, `skip_requesting_account_id = true`, `skip_metadata_api_check = true` only when `var.offline = true` (default `false`; `cloud-plan` passes `-var offline=true -var-file=ci.tfvars` for the validate-only path, where `ci.tfvars` holds dummy values that satisfy variable validations). Exit codes as §3.1. Plan or apply is never run by CI.

### 4.5 Deployment diagram: prod (AWS + Snowflake)

```mermaid
flowchart TD
    subgraph SRC["Synthetic sources"]
        CRM["mock CRM (Airflow network)"]
        PKG["package drop (CLI ingest)"]
    end
    subgraph AWS["AWS account (region)"]
        ECR["ECR: app, web, airflow, scorer"]
        subgraph S3["S3 (versioned, SSE-KMS, block public access, conditional writes)"]
            L[("landing")] 
            N[("normalized")]
            R[("releases")]
            A[("artifacts: Glue bundle")]
        end
        GLUE["Glue job per tenant delivery<br/>(Spark 3.5, Glue 5.x)"]
        SM["Secrets Manager"]
        SNS["SNS alerts"]
        LAM["Lambda scorer (container, private, IAM invoke)"]
        subgraph VPC["VPC (private subnets)"]
            RDS[("RDS PostgreSQL 16<br/>private, launchpad + airflow DBs")]
            subgraph EKS["EKS 1.36 (existing cluster)"]
                API["api Deployment"]
                WEB["web Deployment"]
                AIR["Airflow (official Helm chart)"]
            end
        end
    end
    SF["Snowflake: XSMALL warehouse AUTO_SUSPEND=60,<br/>storage integration + stage, dbt-snowflake"]
    PKG --> L
    CRM --> L
    AIR -->|StartJobRun| GLUE
    GLUE --> N
    N -->|"STORAGE_INTEGRATION (external id trust)"| SF
    AIR -->|dbt build / COPY INTO| SF
    AIR --> R
    AIR --> RDS
    API --> RDS
    API -->|lambda:InvokeFunction| LAM
    WEB --> API
    AIR --> SNS
    EKS --> SM
    ECR -.-> EKS
    ECR -.-> LAM
    GLUE -.- A
```

## 5. Kubernetes (`infra/k8s`)
Cluster-level layout only; Deployment/Service specifics (limits, probes, rollout) are owned by [06](06-serving.md).

### 5.1 Layout

```text
infra/k8s/base/        kustomization.yaml, namespace.yaml, api/, web/ (manifests from 06), configmap.yaml (non-secret), serviceaccount.yaml
infra/k8s/overlays/kind/   images -> local kind-loaded tags; env LAUNCHPAD_MODE=test; Service type NodePort; no secrets (fixture Secret generated by script)
infra/k8s/overlays/aws/    images -> ECR digests (kustomize `images:`), LAUNCHPAD_MODE=prod, ServiceAccount annotated for IRSA (role ARN placeholder), Ingress (ALB or nginx, TLS from cert-manager or ACM annotations), ExternalSecret/SecretProviderClass reference (no values)
```

No secret values in rendered manifests (spec §4): both overlays reference Secrets by name only; the kind script creates the fixture Secret with `kubectl create secret` at run time; AWS uses Secrets Manager via the CSI driver or External Secrets (operator installed out of band, doc only).

### 5.2 Static validation (independent of a live cluster)
`make verify` and CI render and validate: `kubectl kustomize infra/k8s/overlays/{kind,aws} | kubeconform -strict -summary -kubernetes-version 1.36.0 -ignore-missing-schemas=false` (CRD kinds such as ExternalSecret use the datree CRD catalog; if absent they are listed in `-skip` explicitly, and the list is printed). Also `grep -R "password\|secret_key"` over the rendered output must find only `secretKeyRef` names (gitleaks covers values).

### 5.3 kind smoke (`make kind-smoke`)
1. Preconditions: `kind` v0.33, `kubectl`, Compose `demo` project up (postgres, minio, scorer, mock-crm).
2. `kind create cluster --name fdl-smoke --image kindest/node:v1.36.x` (config sets `extraPortMappings` 8080 -> 30080).
3. Build images, `kind load docker-image fdl/app:dev fdl/web:dev`. Bridge to Compose (single documented method, same as [06](06-serving.md) §6): `docker network connect fdl-demo_fdl fdl-smoke-control-plane`; read the Compose `postgres` and `scorer` container IPs with `docker inspect`; apply headless Services `pg` and `scorer` with manual `Endpoints` at those IPs; `pg_hba` already allows the Compose subnet. Works identically on Docker Desktop and Linux (no `host.docker.internal`).
4. Generate fixture Secret and `kustomize build overlays/kind | kubectl apply -f -`; `kubectl rollout status` with 120 s timeout; run a rolling update by patching the image tag and wait for completion (spec: rolling update policy).
5. Smoke asserts: `GET http://localhost:30080/readyz` 200; one authorized `/v1` list request against the seeded release returns rows; unauthorized returns 401.
6. Teardown: `kind delete cluster --name fdl-smoke` always (trap), even on failure. Never touches Compose resources.

### 5.4 Airflow on EKS (documentation only)
No manifests are shipped. `docs/` gets a short section: official Helm chart `apache-airflow/airflow` (chart version matching Airflow 3.1.8), values file `infra/k8s/airflow-values.example.yaml` (executor `LocalExecutor` or `KubernetesExecutor`, `images.airflow` = ECR `fdl-airflow` digest, `dags.gitSync` or baked DAGs, `data.metadataSecretName` pointing at the RDS DSN secret, auth manager set to a real provider, not `SIMPLE_AUTH_MANAGER_ALL_ADMINS`, service account annotated with the `airflow` IAM role). Ingress/TLS for API and web is documented with ALB + ACM annotations in the `aws` overlay. A13 reports AWS Kubernetes separately (NOT RUN when no authorized cluster).

## 6. CI (`.github/workflows/ci.yml`, plus `cloud.yml`)
Triggers: `pull_request` and `push` to `main`. Runner `ubuntu-latest` (Docker preinstalled; 4 vCPU/16 GB). No cloud credentials are configured anywhere in CI; `cloud.yml` is `workflow_dispatch` only and is not required for merge.

| Job | Steps | Covers acceptance (mapping and IDs owned by [08](08-testing-and-acceptance.md)) |
|---|---|---|
| `lint` | `uv sync --frozen`; `ruff check`, `ruff format --check` | hygiene (no A-ID) |
| `types` | `mypy --strict src`; `npm ci`; `tsc --noEmit` | hygiene |
| `lockfiles` | `uv lock --check`; `npm ci` (fails if lock differs); `terraform providers lock` diff check; Docker digests pinned (grep for unpinned `FROM`/`image:`) | reproducibility (A14 packaging) |
| `unit` | `pytest tests/unit` (pure functions, mode guards, canonical JSON, timebase, gates) | A01-A06 unit parts, mode guards |
| `integration` | `docker compose --profile test up -d --build --wait`; `pytest tests/integration` (PG, MinIO, mock-crm, scorer RIE, Airflow profile for the dispatcher test); runs the `doctor` stack checks (412, RIE path, 409) | A01-A12 integration subset (replay, correction, fault drills, idempotent activation, scorer) |
| `dbt` | `dbt build --target duckdb` on golden fixtures (inside `fdl/app`); `dbt parse --target snowflake` offline | A03-A05 model and reconcile |
| `parity` | Glue 5 local image runs `tests/parity` (normalize output equals local pyspark output) | A04 parity; skip is printed with reason when the image cannot be pulled |
| `playwright` | compose test profile; `npx playwright install --with-deps chromium`; `npx playwright test` including `@axe-core/playwright` on the two core pages and keyboard tests; screenshots stored with credentials redacted | A09-A11 serving and UI |
| `containers` | `docker buildx build` for app, web, scorer, airflow with GHA cache; `docker run` smoke (`launchpad --help`, scorer RIE handler invocation, airflow `dags list-import-errors`); Trivy optional is omitted (YAGNI) | A12 packaging; scorer in image |
| `secrets` | `gitleaks/gitleaks-action` full history, config `.gitleaks.toml` allowing `fixture-` sentinel values | security (spec §4) |
| `terraform` | `make cloud-plan` validate path in the pinned Terraform container (no creds) | A13 prepared, definitions validate |
| `kubeconform` | render both overlays and validate against 1.36.0 (§5.2) | A12 manifests |
| `kind` (optional, nightly + manual) | `make kind-smoke` | A12 live kind |

`bench` and `cloud-smoke` are not CI-required (resource-dependent and credentialed). `needs:` graph: `lint`, `types`, `lockfiles`, `secrets`, `terraform`, `kubeconform` run in parallel; `unit` after `lint`; `integration`, `dbt`, `playwright`, `containers` after `unit`.

## 7. Cost estimate and sandbox teardown
Assumptions: region us-east-1 list prices as of 2026-12 (verify before use; estimates are bounds, not quotes); one sandbox account; Core lifecycle run of 2 tenants x 3 deliveries (W1, W2 hold, corrected W2) = 6 Glue runs; fixture size ~5,000 rows per tenant; the sandbox lives <= 3 days; no NAT gateway (VPC endpoints or public egress for Glue only through the AWS network; RDS and EKS are the only VPC consumers); existing EKS cluster is reused (control plane cost excluded, noted).

| Item | Basis | Estimate (USD) |
|---|---|---|
| Glue | 6 runs x 2 G.1X workers x ~3 min billed (1 min minimum, ~0.44 per DPU-hour, 1 DPU each) | ~0.15 |
| Snowflake | X-Small = 1 credit/h, 60 s min per resume, ~12 resumes x ~2 min = ~0.4 credit at ~$3/credit | ~1.5 (cap via resource monitor, e.g. 2 credits) |
| RDS `db.t4g.micro` | ~$0.016/h x 72 h + 20 GB gp3 | ~1.5 |
| S3 + KMS | < 1 GB, a few thousand requests, 1 CMK ($1/month prorated) | ~0.5 |
| Lambda | 200 invocations, 256 MB | < 0.01 |
| ECR, CloudWatch logs, SNS, Secrets Manager (3 secrets prorated) | small | ~1.0 |
| EKS | existing cluster; if a new one is needed: control plane $0.10/h x 72 h + 2 small nodes | ~7 + ~6 (excluded by default) |
| **Total, no new EKS** | | **~5 (bound: under 15)**; monthly budget variable defaults to 20 |

Billed units tracked per run (spec §6 performance): Glue DPU-seconds from `GetJobRun`, Snowflake credits from `QUERY_HISTORY`/`WAREHOUSE_METERING_HISTORY`, stored in `reconciliation.json` run metadata by [04](04-normalize-model-reconcile.md); `cloud-smoke` prints the sum.

Sandbox teardown (`docs/sandbox-teardown.md`, mirrored by `scripts/cloud-teardown.sh|.ps1`, never invoked by other targets):
1. Empty versioned buckets (`aws s3api delete-objects` on all versions and delete markers; Terraform `force_destroy = var.sandbox` set true only when `env=sandbox`).
2. `terraform destroy -var-file=terraform.tfvars` (requires `FDL_CLOUD_CONFIRM=<account-id>` exact match).
3. Snowflake: `DROP DATABASE FDL_SANDBOX; DROP WAREHOUSE FDL_WH; DROP STORAGE INTEGRATION FDL_S3_INT; DROP RESOURCE MONITOR FDL_RM; DROP USER FDL_LOADER_SVC; DROP ROLE ...` from `infra/snowflake/99_teardown.sql`.
4. Delete Secrets Manager secrets with `--force-delete-without-recovery` (sandbox only), delete ECR repos (`force_delete = true` in sandbox), delete kind/EKS namespace `fdl` (`kubectl delete namespace fdl`), uninstall the Airflow Helm release.
5. Verify: `aws resourcegroupstaggingapi get-resources --tag-filters Key=project,Values=fdl` returns empty; Snowflake `SHOW WAREHOUSES LIKE 'FDL%'` returns none; Cost Explorer check next day.
All resources carry tag `project=fdl`, `env`, `owner`.

## 8. CLI surface (`launchpad`, Typer)
Global options on every command: `--config-dir PATH` (default `configs/`), `--json` (machine-readable output on stdout, logs on stderr), `--verbose`. Mode comes only from `LAUNCHPAD_MODE`; there is no `--mode` flag. Common args: `TENANT` is a tenant key (e.g. `alder`), `WEEK` is the Monday date `YYYY-MM-DD` in the tenant timezone. Exit codes (01 §12): `0` success, `2` invalid invocation (bad args, config invalid, mode refusal), `3` deterministic hold (operation completed correctly but the candidate was held, or a precondition for the operator command failed deterministically), `4` operational failure (dependency down, timeout, unexpected). Read-only commands exit 0 when the query worked, even when reporting held state.

### 8.1 Pipeline and operator commands
| Command | Args / options (sketch) | Mode restriction | Exit |
|---|---|---|---|
| `discover` | `TENANT PATH_OR_SOURCE [--max-distinct N]` | all (read-only) | Profiles synthetic inputs: headers, observed types, row/null/duplicate counts, bounded distributions. Output shape owned by [02](02-contracts-and-time.md). 0 ok; 2 unknown tenant/bad path; 4 source unreachable |
| `validate-config` | `[PATH...] [--all]` | all | Validates tenant config(s) against the Pydantic model and computes `config_hash`. 0 valid; 2 invalid (prints JSON-pointer errors) |
| `ingest-package` | `TENANT PATH [--week WEEK]` | all | Intake validation, content-addressed upload, intake-head advance ([03](03-intake-and-capture.md)). 0 accepted or identical duplicate; 3 rejected deterministically (manifest/checksum/row-count violation, revision conflict). A wrong CSV header is **not** an intake rejection: it is accepted here and held at normalization (`CONTRACT_HEADER`, spec §3); 4 operational |
| `deliver` | `TENANT WEEK [--trigger scheduled\|manual] [--attempt-note TEXT]` | all | Runs the full pipeline once for the pinned plan through stage handlers, in-process (no Airflow). 0 released (or already released, idempotent); 3 held (code printed); 4 operational |
| `status` | `[TENANT] [--week WEEK] [--limit N]` | all (read-only) | Per tenant/week: delivery state, active release id, stale flag, hold reason code, last run. 0 always when the query works |
| `trace` | `RELEASE_ID \| (TENANT WEEK [--hcp HCP_ID])` | all (read-only) | Prints lineage: pinned plan, package, captures, run, attempts, gates, activation events, audit rows (no payloads). 0; 2 unknown id; 4 operational |
| `replay` | `RUN_ID` | all | Re-executes a pinned plan with no live source, wall clock or newer intake head, under the same build (else exit 2); never activates; compares the semantic digest with the original release. 0 identical; 3 digest differs (a finding) or held; 4 operational |
| `correct` | `TENANT WEEK --revision N --cutoff ISO --parent REL_OR_RUN_ID --reason TEXT` | all | The corrected package is ingested first with `ingest-package`. Runs a correction through the normal gates and activation ([05](05-control-plane-and-release.md) §4). 0 corrected release active; 3 held/refused; 2 precondition; 4 operational |
| `backfill` | `TENANT WEEK --revision N --cutoff ISO --reason TEXT` | all | **Dry-run only** (spec §5): builds a candidate to `candidate_ready`, prints the diff against the active release, never moves the pointer. Activate later with `promote` (05 §4). 0 done; 3 held; 4 operational |
| `promote` | `TENANT WEEK --run RUN_ID --expected-generation N --reason TEXT [--dry-run]` | all | Activates a `candidate_ready` run through the single activation path (05 §5). 0 activated or already active; 3 refused by recheck (stale generation, head moved, mode mismatch); 2 precondition; 4 operational |
| `rollback` | `TENANT WEEK --to RELEASE_ID --expected-generation N --reason TEXT` | all | Moves the active pointer to an earlier committed release, audited. 0; 3 refused; 4 operational |
| `capture` | `TENANT --upper ISO` (forward) \| `recapture --tenant T --from LO --to HI --reason TEXT` (dry-run) \| `recapture --commit CAPTURE_ID --diff-sha256 H --signed-by NAME [--accept-changed]` | all | Forward capture and signed historical recapture ([03](03-intake-and-capture.md) §4, §6). 0 committed/noop/dry-run done; 3 deterministic capture failure; 4 transient/busy |
| `audit-release` | `RELEASE_ID \| --path DIR_OR_URI [--tenant T]` | all (read-only) | DataFusion recomputation from release Parquet; compares totals and digest to `reconciliation.json`/manifest. 0 matches; 3 mismatch; 4 operational. Mismatch is exit 3 because it is a deterministic finding |

### 8.2 Support commands
| Command | Args / options | Mode restriction | Notes |
|---|---|---|---|
| `token mint` | `--tenant T --role reviewer\|operator [--brands B,..] [--territories T,..] [--ttl 15m] [--sub NAME]` | `demo`, `test` only; **refuses in prod (exit 2)** | Prints a JWT signed with the fixture key; used by demo, tests and the web login stub; 01 §4 |
| `demo clock` | `show \| set ISO_INSTANT \| advance DURATION \| to-cutoff TENANT WEEK` | `demo` only (`test` uses `FrozenClock`; refuses in `test` and `prod`, exit 2) | Writes `demo_clock` row; prints new virtual now |
| `demo run` | `[--runner cli\|airflow] [--no-pause]` | `demo` only | Executes `scripts/demo.py` scenario and prints IDs plus assertions (backs `make demo` / `make airflow-demo`). Exit 0/4 |
| `stage` (internal, hidden from `--help`) | `NAME --run-id RUN_ID --attempt-id ATT_ID [--plan-ref KEY]` where `NAME` in `{capture, pin_plan, normalize, load, dbt_build, reconcile, export_verify, activate, finalize}` (05 §3) | all; used by Airflow `external_python` calling `launchpad.pipeline` directly or by `launchpad stage` in tests | Runs exactly one stage handler idempotently and prints a JSON stage result; same exit codes (3 hold stops downstream); not for operators |
| `tenant register` | `CONFIG_PATH` | all | Validates the config and upserts the `tenant` row (timezone, `first_week_start`, `config_hash`, config ref). Exit 0/2 |
| `retention report` | `[--tenant T]` | all (read-only) | Cleanup-eligibility report (05 §7); never deletes. Exit 0 |
| `doctor` | `[--quick] [--airflow]` | all (read-only) | Stack self-tests listed in §3.1; `--quick` is the container healthcheck (config load, PG and bucket reachability). 0 all pass; 4 any failed check |
| `db migrate` | `[--check]` | all | Applies migrations as `lp_migrator`; `--check` exits 3 when pending. Used by `db-migrate` service only |
| `serve api` / `serve mock-crm` | `[--host H --port P]` | `serve mock-crm` refuses in prod (exit 2) | Entry points used by Compose `command:` (uvicorn wrappers) |

Mode guards apply in `launchpad.settings` before command bodies run (01 §4); `prod` additionally rejects `demo`, `token mint`, fault flags and fixture credentials with exit 2 and a one-line reason.

## 9. Spec traceability
| Spec item | Where in this doc |
|---|---|
| §2 local profile: Compose, S3-compatible store, Compose PG, HTTP mock, Spark local, dbt-duckdb | §1, §2 |
| §2 cloud implementation table (S3, Glue, Snowflake X-Small auto-suspend, Airflow, private PG, FastAPI/web on K8s, Lambda) | §4, §4.5, §5 |
| §2 Windows Docker Desktop + WSL2 | §3 preface, doctor check |
| Cloud security (private DB, no public S3, SSE, separated roles, prefixes, Snowflake least privilege, secret injection, no secret values in manifests) | §4.2, §4.3, §5.1 |
| Performance/cost limits (limits before provision, one Glue job per delivery, auto-suspend, teardown, billed units) | §4.2 `budget`/`glue`, §4.3, §7 |
| K8s: images, Service, limits, probes, rolling update; kind smoke; ingress/TLS path; static render | §5 (details in 06) |
| A12 kind/K8s | §5.2, §5.3, §6 `kubeconform`, `kind` |
| A13 live sandbox, separate PASS/FAIL/NOT RUN | §3.1 `cloud-smoke`, §5.4 |
| §9 layout, make targets, CLI, exit codes | §3, §8 |
| §9 reset scoped to demo, explicit removal, bootstrap volumes | §1.3-§1.5, §3.3 |
| §9 Terraform providers pinned, k8s manifests checked against documented version | §4.2, §5.2 |
| §9 cost estimate and teardown | §7 |
| §10 repo in WSL filesystem | §3, doctor |
| 01 §11 version matrix, Airflow external venv, build-time checks | §1.2, §2, §3.1 `doctor` |

## 10. Review notes (all resolved in the [decision log](README.md#decision-log))
1. 01 states ports are fixed there but contains no port table; this doc fixes them (5432, 9000/9001, 8081, 9100, 8000, 8080, 8088; test = +10000). 06 must use `api:8000`, `web:8080`, `scorer:8080` (internal) or amend here.
2. `demo run` and `db migrate`/`serve` are CLI additions beyond the spec's list (needed for `make demo` and Compose); 01 §4 does not forbid them and are accepted (README D8).
3. Airflow auth: `SIMPLE_AUTH_MANAGER_ALL_ADMINS` is used in demo/test only; the prod auth manager choice is deferred to the Helm values (07 may own it).
4. Glue version: Terraform defaults `glue_version = "5.0"` per 01 §11, while research-notes recommend 5.1; the variable allows both and `make doctor` parity uses `aws-glue-libs:5`. Accepted: 5.0 default (README D15).
5. MinIO image: no verified prebuilt pinned digest exists (research notes §5); the implementer must build or mirror the last community release and record the digest in BUILD_STATUS; the 412 self-test gates it.
6. kind-to-Compose bridge (`host.docker.internal` on Linux) needs verification on the implementer's host; documented fallback is `172.17.0.1`.
7. Compose `test` profile reuses identical service definitions and relies on `.env.test` ports; if 08 needs an in-process ASGI mock-crm instead, the `mock-crm` service stays but is unused by pytest.
8. Cost figures use list-price recollection, not fetched price pages; verify before presenting in the README.
