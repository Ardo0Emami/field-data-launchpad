# Research notes (verified 2026-12-04)
Legend: V = verified from source fetched today; UNVERIFIED = from memory, confirm before relying.

## 1. Veeva Vault VQL
- V: `POST /api/{version}/query` (e.g. `https://myvault.veevavault.com/api/v24.1/query`); body field `q` (<=50,000 chars), form-urlencoded or multipart; GET with `?q=` also allowed but may exceed URL limit. https://general.veevavault.dev/qualityone/vault-api/api-reference/24.1/vault-query-language-vql/submitting-a-query
- V: Auth header `Authorization: {SESSION_ID}` (session id from /auth); `Accept: application/json` default.
- V: Envelope: `responseStatus`, optional `queryDescribe`, `responseDetails{pagesize,pageoffset,size,total,previous_page,next_page}`, `data[]`. Example pagesize 1000. (same URL)
- UNVERIFIED: `next_page` is a relative URL path (with page token) followed with GET using same Authorization header; not a new POST. Source page is silent. Best knowledge: yes, GET.
- UNVERIFIED: page URL/token lifetime (believed short-lived, minutes); max pagesize believed 1000 default / 100000? via PAGESIZE clause. Design: treat next_page as ephemeral, persist only `pageoffset` + query for resume; re-issue query with PAGEOFFSET on expiry.
- Doc deep links at developer.veevavault.com redirect to general.veevavault.dev/vault-api/ (fetch blocked by redirect).

## 2. Salesforce REST query
- V (via search snippets; official page returned HTTP 403 to fetch): `GET /services/data/vXX.X/query?q=<SOQL>`; response `totalSize`, `done`, `records`, `nextRecordsUrl` (present when done=false); follow with GET on `nextRecordsUrl` until `done=true`. https://developer.salesforce.com/docs/platform/api-rest/guide/resources-query-more-results.html
- V: QueryAll `nextRecordsUrl` uses `/query/` path. https://developer.salesforce.com/docs/atlas.en-us.api_rest.meta/api_rest/resources_queryall_more_results.htm
- UNVERIFIED: default batch 2000 rows (200-2000 via `Sforce-Query-Options: batchSize=`); query locator valid ~15 min idle (docs mention locator timeouts), max 10 open cursors per user. Design: checkpoint last Id (`WHERE Id > :last ORDER BY Id`) not the locator.
- Auth: `Authorization: Bearer <access_token>`.

## 3. AWS Glue (as of Dec 2026 - newer than assumed!)
- V: Glue 5.0 = Spark 3.5.4, Python 3.11, Scala 2.12.18, Java 17. https://docs.aws.amazon.com/glue/latest/dg/release-notes.html
- V: Glue 5.1 = Spark 3.5.6, Python 3.11, Scala 2.12.18, Java 17 (Iceberg 1.10.0, Delta 3.3.2, Hudi 1.0.2). (same URL)
- V: Glue 6.0 = Spark 4.1.1, Python 3.13, Scala 2.13.17, Java 17; is default for new jobs. (same URL)
- V: Local images (ECR Public / Docker Hub `amazon/aws-glue-libs`): 5.0 -> `public.ecr.aws/glue/aws-glue-libs:5` (tracks 5.0.x only); 5.1 -> `:5.1`; 6.0 -> `:6.0`. Images x86_64 + arm64, user `hadoop`, need >=10 GB disk; workspace mount `/home/hadoop/workspace`, run `spark-submit`/`pyspark`/`pytest`. https://docs.aws.amazon.com/glue/latest/dg/develop-local-docker-image.html
- V: Local container does NOT support job bookmarks, Glue Parquet writer, Glue Data Quality. (same URL)
- Choice for pinned Python 3.11 + pyspark 3.5.x: Glue 5.1 (Spark 3.5.6) best match; pyspark 3.5.10 on PyPI (2026-11-22) is API-compatible.

## 4. Snowflake
- V: `COPY INTO <table> ... FILES=(...)` up to 1000 file names; with default ON_ERROR=ABORT_STATEMENT a missing listed file aborts. https://docs.snowflake.com/en/sql-reference/sql/copy-into-table
- V: ON_ERROR: CONTINUE | SKIP_FILE | SKIP_FILE_<n> | 'SKIP_FILE_<n>%' | ABORT_STATEMENT; default ABORT_STATEMENT for bulk COPY (SKIP_FILE for Snowpipe). Aborted statements do not appear in COPY_HISTORY; look in QUERY_HISTORY.
- V: `MATCH_BY_COLUMN_NAME` = CASE_SENSITIVE | CASE_INSENSITIVE | NONE (default NONE); order-independent; not usable with VALIDATION_MODE or SELECT-transform.
- V: Load metadata 64 days: file status unknown if LAST_MODIFIED >64d old AND table's initial load >64d ago AND prior load (if any) >64d ago; unknown files skipped unless `LOAD_UNCERTAIN_FILES=TRUE`. `FORCE=TRUE` reloads everything (duplicates risk).
- V: Query ID: SQL `LAST_QUERY_ID()` (default -1) https://docs.snowflake.com/en/sql-reference/functions/last_query_id ; UNVERIFIED: Python connector `cursor.sfqid` right after execute(); COPY result rows (file, status, rows_loaded) are the result set.
- V: Storage integration steps: IAM policy (s3:GetObject, GetObjectVersion, ListBucket, GetBucketLocation) -> IAM role (trusted: another account, external ID placeholder) -> `CREATE STORAGE INTEGRATION ... TYPE=EXTERNAL_STAGE STORAGE_PROVIDER='S3' ENABLED=TRUE STORAGE_AWS_ROLE_ARN STORAGE_ALLOWED_LOCATIONS` (ACCOUNTADMIN or CREATE INTEGRATION; optional own STORAGE_AWS_EXTERNAL_ID) -> `DESC INTEGRATION` -> read `STORAGE_AWS_IAM_USER_ARN` + `STORAGE_AWS_EXTERNAL_ID` -> role trust policy: Principal AWS = that ARN, `sts:AssumeRole`, Condition StringEquals `sts:ExternalId`. https://docs.snowflake.com/en/user-guide/data-load-s3-config-storage-integration
- V: CREATE OR REPLACE integration w/o explicit external ID generates a new one -> trust breaks. Set STORAGE_AWS_EXTERNAL_ID explicitly in Terraform. IAM user ARN is shared by all S3 integrations in the account.
- Optional check: `SYSTEM$VALIDATE_STORAGE_INTEGRATION`.

## 5. S3 / MinIO conditional writes
- V: `If-None-Match: *` and `If-Match: <etag>` on PutObject, CompleteMultipartUpload, CopyObject; require SigV4. https://docs.aws.amazon.com/AmazonS3/latest/userguide/conditional-writes.html
- V: If-None-Match: object exists -> `412 Precondition Failed`; first concurrent writer wins, others 412. Versioned bucket: only current version matters; delete marker counts as absent.
- V: `409 Conflict` if a concurrent DELETE completes before the conditional write finishes: PutObject may be retried; for CompleteMultipartUpload must restart with CreateMultipartUpload.
- V: If-Match: ETag mismatch -> 412; key missing/delete-marker/concurrent delete -> 404.
- V: In-progress multipart uploads are ignored; if another client wrote the key meanwhile, CompleteMultipartUpload with either header fails 412.
- V: Permissions: If-None-Match needs s3:PutObject; If-Match needs s3:PutObject + s3:GetObject. Bucket policies can enforce conditional writes.
- V (search): MinIO documents If-None-Match support on PutObject, CopyObject, GetObject, HeadObject, CreateMultipartUpload; initial merge reported Feb 2023. https://docs.min.io/aistor/developers/s3-api-compatibility/ , https://www.min.io/blog/leading-the-way-minios-conditional-write-feature-for-modern-data-workloads
- UNVERIFIED: exact first release with PutObject If-None-Match; whether CompleteMultipartUpload honors it on MinIO. Test both in CI with real MinIO image.
- V (GitHub API): minio/minio latest release tag `RELEASE.2025-10-15T17-29-55Z` (2025-10-16); no newer release in 14 months -> community project is source-only/maintenance. Prebuilt image availability on Docker Hub/Quay UNVERIFIED (hub tags API returned nothing; quay needs auth). https://github.com/minio/minio/releases
- Practical: small files (<5 GB) use single PutObject with If-None-Match (avoids MPU question).

## 6. Lambda container images / RIE
- V: AWS base images include RIE; Python 3.12+ and later base images are AL2023 (minimal, microdnf); earlier (3.11) are Amazon Linux 2. https://docs.aws.amazon.com/lambda/latest/dg/runtimes-images.html
- V: Runtimes table: python3.11 (AL2) deprecation Jun 30 2027, block create Jul 29 2027, block update Aug 31 2027; python3.12 deprecation Oct 31 2028; python3.13/3.14/3.15 deprecation Jun 30 2029. https://docs.aws.amazon.com/lambda/latest/dg/lambda-runtimes.html
- V: AL2 reached EOL 2026-06-30; python3.11 still gets patches until its deprecation date. (same URL)
- V: Image max 10 GB uncompressed; read-only FS, /tmp 512 MB-10 GB; one architecture per image; Docker >=20.10.10 to run AL2023 images locally.
- Image tags: `public.ecr.aws/lambda/python:3.11|3.12|3.13|3.14` (3.12/3.13/3.14 existence V via runtime table; exact tags UNVERIFIED but standard).
- UNVERIFIED (well-known): RIE local invoke = `docker run -p 9000:8080 <img> handler`; `POST http://localhost:9000/2015-03-31/functions/function/invocations` with event JSON body.

## 7. DataFusion Python
- V: `ctx = SessionContext(); df = ctx.read_parquet("file.parquet")`; or `ctx.register_parquet("name","file.parquet")` then `ctx.table("name")` / `ctx.sql(...)`. https://datafusion.apache.org/python/user-guide/io/parquet.html
- V (PyPI): `datafusion` latest 55.0.0 (2026-10-12), requires_python >=3.10 -> 3.11 OK. https://pypi.org/project/datafusion/
- Companion: pyarrow 26.0.1 requires >=3.11.
- UNVERIFIED: S3/MinIO reads need `ctx.register_object_store` (AmazonS3 store) or pre-fetched local files; confirm API for 55.x.

## 8. Airflow
- V (PyPI): latest apache-airflow 3.4.0 (2026-11-06), requires_python `>=3.11,!=3.15` ; 3.4 supports Python 3.11-3.14, Postgres 14-18, Kubernetes 1.31-1.37. https://airflow.apache.org/docs/apache-airflow/stable/installation/prerequisites.html
- V (PyPI): 3.1.x latest patch is 3.1.8 (2026-03-11); 3.2.x, 3.3.x, 3.4.0 exist. Airflow 3.1 Python range UNVERIFIED (believed 3.9-3.13).
- V: catchup default OFF (`scheduler.catchup_by_default=False`); only latest interval run created. https://airflow.apache.org/docs/apache-airflow/stable/core-concepts/dag-run.html
- V: Docs warn manual-run data_interval is not necessarily derived from supplied logical_date; default logical date when unsupplied = current UTC time. CLI: `airflow dags trigger --logical-date <d> <run_id>` (docs: https://airflow.apache.org/docs/apache-airflow/3.1.0/core-concepts/dag-run.html).
- UNVERIFIED (docs silent): Airflow 3 `logical_date` is nullable for API-triggered runs (`logical_date: null` allowed, run keyed by run_id); `POST /api/v2/dags/{dag_id}/dagRuns` body `{dag_run_id, logical_date, conf, note}`; duplicate `dag_run_id` -> HTTP 409 Conflict; TriggerDagRunOperator `trigger_run_id=` param, duplicate run_id raises DagRunAlreadyExists unless `reset_dag_run=True`. Verify via OpenAPI at /api/v2/openapi.json on running instance.
- Constraints URL: `https://raw.githubusercontent.com/apache/airflow/constraints-<AIRFLOW_VER>/constraints-<PY_MINOR>.txt` (V: 3.1.8 and 3.4.0 /constraints-3.11.txt both exist).
- V constraints 3.1.8/py3.11: pydantic 2.12.5, fastapi 0.117.1, SQLAlchemy 2.0.48, alembic 1.18.4, httpx 0.28.1, PyJWT 2.11.0, boto3 1.42.61, pyspark 4.1.1, pyarrow 18.1.0, uvicorn 0.41.0, psycopg2-binary.
- V constraints 3.4.0/py3.11: pydantic 2.14.2, fastapi 0.162.0, SQLAlchemy 2.0.55 (NOT 2.1), alembic 1.20.1, httpx 0.28.1, PyJWT 2.15.1, boto3 1.43.117, duckdb 2.0.0, psycopg 3.3.6, pyarrow 25.0.1, uvicorn 0.54.0.
- Conflicts: Airflow pins SQLAlchemy 2.0.x (PyPI latest 2.1.10 incompatible), httpx 0.28.1 (PyPI 0.29.0), boto3/fastapi/pyarrow older than latest. Constraints from older Airflow also pin pyspark 4.x (3.1.8) - clashes with pyspark 3.5.x.

## 9. Latest versions on PyPI/npm/GitHub (2026-12-04) - py3.11 compatible unless noted
- apache-airflow 3.4.0 (3.1.8 latest 3.1.x); pyspark 4.3.0 latest, 3.5.x latest 3.5.10 (2026-11-22, V); pyspark 4.x requires >=3.11.
- dbt-core 1.12.8 (2026-12-02, >=3.10); dbt-snowflake 1.12.6 (2026-12-03); dbt-duckdb 1.11.1 (2026-10-26, >=3.10). Adapters version-aligned to core minor: snowflake 1.12.x <-> core 1.12.x; dbt-duckdb 1.11 line - alignment with core 1.12 UNVERIFIED (check `pip install --dry-run`; adapter minor lags core).
- duckdb 2.0.1 (2026-11-20, >=3.11); NOTE major 2.0 jump (1.5.6 last 1.x) - dbt-duckdb compatibility with duckdb 2.x UNVERIFIED.
- pydantic 2.14.4; fastapi 0.165.1 (>=3.11); uvicorn 0.55.0; psycopg 3.3.9; sqlalchemy 2.1.10 (>=3.11); alembic 1.20.1; httpx 0.29.0; boto3 1.44.19; PyJWT 2.15.1; uv 0.13.13; datafusion 55.0.0; pyarrow 26.0.1; minio-py 7.2.20.
- Node LTS: v26.14.0 "Lithium" (2026-11-30; Node 26 LTS, EOL 2029-04-30); Node 24 LTS EOL 2028-04-30. https://nodejs.org/dist/index.json , https://endoflife.date/nodejs
- npm latest: react 19.3.1; vite 8.4.1 (node ^20.19 || >=22.12); typescript 7.0.2 (major jump, native compiler - toolchain compat UNVERIFIED); @playwright/test 1.65.2 (node>=20); @axe-core/playwright 4.14.1 (node>=22.12).
- kind v0.33.0 (2026-08-26) default node image kindest/node:v1.37.0 (also v1.36.4). https://github.com/kubernetes-sigs/kind/releases
- Amazon EKS (endoflife.date): 1.37 EOL 2027-12-01; 1.36 2027-08-02; 1.35 2027-03-27; 1.34 2026-12-02 (expiring now); 1.33 2026-07-29 (past). EKS support for 1.37 vs endoflife dates UNVERIFIED vs AWS docs - pick 1.36 (or 1.35) for kind/EKS parity. https://endoflife.date/amazon-eks
- Terraform AWS provider v6.75.0 (2026-12-03). https://github.com/hashicorp/terraform-provider-aws/releases
- PostgreSQL supported majors: 14 (check EOL), 15, 16 (16.16), 17 (17.12), 18 (18.7); 19 listed (19.0, EOL 2031-11-19, may be pre-release). https://endoflife.date/postgresql. Airflow 3.4 supports PG 14-18.
- Surprising: TypeScript 7, DuckDB 2.0, Glue 6.0 (Spark 4.1/Py3.13), Airflow 3.4 already out.

## Design implications
- Pin Python 3.11 for app/Lambda/Glue-parity; it is the only version common to Glue 5.0/5.1 (Py3.11), Airflow 3.1-3.4, DataFusion, pyspark 3.5, dbt.
- Do NOT share one Python env between Airflow and the app/dbt/Spark: Airflow constraints pin SQLAlchemy 2.0.x, httpx 0.28.1, older fastapi/boto3/pyarrow; app can use newer pins. Use separate images/venvs (uv).
- Run dbt and Spark outside the Airflow image (KubernetesPodOperator/DockerOperator, or BashOperator calling a separate venv); Airflow 3.1.8 constraints pin pyspark 4.1.1, conflicting with pyspark 3.5.x.
- Spark target: Glue 5.1 (Spark 3.5.6, Py3.11, Scala 2.12); local = `public.ecr.aws/glue/aws-glue-libs:5.1`, pyspark==3.5.10 for unit tests. Glue 6.0 (Spark 4/Py3.13) is a later migration; avoid Scala 2.13 jar mismatch.
- Airflow: prefer 3.4.0 for new build (Py3.11-3.14, PG 14-18) unless org needs older; install with constraints-3.4.0/constraints-3.11.txt; if staying on 3.1, use 3.1.8.
- Trigger runs by explicit `dag_run_id`; rely on 409 duplicate for idempotency but verify against the live OpenAPI; do not depend on logical_date (nullable/UNVERIFIED); keep catchup=False.
- MinIO conditional writes: documented for PutObject If-None-Match but release/MPU behavior UNVERIFIED and upstream community repo has no release since 2025-10; add a startup self-test (PUT twice, expect 412) and fall back to head-then-put plus DB-level uniqueness if it fails. Use single PutObject (not MPU) for manifests/commit markers.
- Real S3 prod: use If-None-Match: * on manifest/commit-marker keys; handle 412 (already done = success if content hash equal) and 409 (retry PutObject).
- Lambda: choose python3.12 or 3.13 AL2023 base image (deprecation Oct 2028 / Jun 2029), not 3.11 (AL2, deprecation Jun 30 2027). Mismatch with Py3.11 elsewhere: keep Lambda code to deps that build on both, test in the Lambda image; if strict parity wanted, accept 3.11 with a 2027 migration.
- Local Lambda test: RIE on :9000 `/2015-03-31/functions/function/invocations` (UNVERIFIED but standard).
- Source extractors: Vault: POST /query then GET next_page (UNVERIFIED) with checkpointed pageoffset; Salesforce: GET nextRecordsUrl until done, checkpoint by Id for resume past cursor expiry.
- Snowflake load: explicit FILES list (<=1000 per COPY), ON_ERROR=ABORT_STATEMENT, MATCH_BY_COLUMN_NAME=CASE_INSENSITIVE, no FORCE; capture query ID via `cursor.sfqid`/LAST_QUERY_ID; new-file loads only within 64 days of last-modified or set LOAD_UNCERTAIN_FILES deliberately (backfills of old files).
- Terraform: set STORAGE_AWS_EXTERNAL_ID explicitly on the storage integration and in the role trust policy (two-step apply: integration -> role trust); avoids CREATE OR REPLACE ID drift.
- dbt: pin dbt-core and dbt-snowflake same minor (1.12.x); dbt-duckdb/duckdb 2.x compatibility must be checked in a lockfile resolve before committing; fall back to duckdb 1.5.6 if resolve fails.
- kind: kind v0.33.0 with kindest/node v1.36.4 (or v1.37.0); EKS target 1.36/1.37; PG 17 or 18 for app DB (Airflow 3.4 OK).
- Frontend: Node 26 LTS (>=22.12 satisfies Vite 8 and axe-core/playwright); defer TypeScript 7 adoption unless lint/type tooling (typescript-eslint, vite plugins) is confirmed compatible; else pin TS 5.x/6.x.
