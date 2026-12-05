# 04 - Normalize, model, reconcile, outputs

Status: design, implementation-ready. Binding inputs: [01-architecture](01-architecture.md) and spec lines 63-74, 88-100, 149-158. PostgreSQL DDL (`run`, `attempt`, `quality_result`) is owned by [05](05-control-plane-and-release.md) and referred to by name only. Tenant config, CSV wire names and the business-week functions are owned by [02](02-contracts-and-time.md); CRM page shapes by [03](03-intake-and-capture.md).


## 1. Spark job `launchpad.normalize.job.main`
### 1.1 Entry points and I/O
- `main(argv)` parses `--plan_uri --attempt_id --allowed_prefixes --output_uri`, builds a `SparkSession`, calls `run_job(spark, plan, io)`. `launchpad.normalize.local` (LocalSparkRunner, `local[*]`, s3a pointed at MinIO or a local directory) and `launchpad.normalize.glue_entry` (calls `awsglue.utils.getResolvedOptions`, then `main`) are the only two callers. **Same `run_job`, same transforms.**
- Imports allowed: `launchpad.normalize`, `launchpad.contracts`, `launchpad.canonical_json`, pyspark, stdlib (01 section 6). No PG, no boto3. All object access goes through `normalize.io.HadoopFsIO` (py4j Hadoop `FileSystem`, works for `file://` and `s3a://`): `read_bytes(uri)`, `write_text(uri, s)`, `list(uri)`, `sha256(uri)`.
- Cloud rule: the job downloads the plan from `--plan_uri` and must refuse any URI (plan, blob key, output) that does not start with an allowed prefix (`fdl-landing/{tenant}/`, `fdl-normalized/{tenant}/{week_start}/{run_id}/{attempt_id}/`), contains `..`, `//` after the scheme, or a different tenant. Violation is an operational failure (exit 4), not a data hold.
- `GlueRunner` (outside Spark code): `start_job_run`, poll with `Sleeper`, then return `RunnerInfo{kind, glue_job_run_id, state, execution_seconds, dpu_seconds, error_message}`; the pipeline stores it on the `attempt` record. `LocalSparkRunner` returns `{kind:"local"}`. The job-written manifest is immutable and carries no runtime info.
- Spark confs: `spark.sql.session.timeZone=UTC`, `spark.sql.parquet.outputTimestampType=TIMESTAMP_MICROS`.

### 1.2 Pinned plan (`plan.json`, canonical JSON, stored by the pipeline at `fdl-landing/{tenant}/plans/{run_key}/plan.json`)
```json
{"schema_version":1,"tenant":"alder","week_start":"2026-11-16","run_key":"...","build_id":"...",
 "bounds":{"week_start_utc":"2026-11-16T05:00:00.000000Z","week_end_utc":"2026-11-23T05:00:00.000000Z",
           "observe_at_utc":"2026-11-23T04:59:59.999999Z","cutoff_utc":"2026-11-25T11:00:00.000000Z"},
 "package":{"package_id":"...","files":{"identity":{"key":"alder/blobs/sha256/ab/ab...","sha256":"...","bytes":1,"rows":1},
            "territory":{},"eligibility":{},"rx_weekly":{}}},
 "captures":[{"capture_id":"cap_...","manifest_key":"alder/captures/cap_.../manifest.json"}],
 "config_hash":"...",
 "config":{"...":"the full validated TenantConfig as canonical JSON (02 §1): files.aliases, files.additive_columns, files.delimiter, files.allow_empty, scope.*, source.id_namespace"},
 "event_types":["ENGAGED","SENT"]}
```
The plan is identical for every attempt of a run (spec §5: a retry gets a new attempt namespace without changing the pinned plan), so `attempt_id` and the output prefix are job arguments, never plan fields. The plan is the only data input; the job never reads PG, the live CRM, the clock or the intake head (01 invariant 3). `observe_at_utc` is `week_end_utc - 1 microsecond`, computed by `launchpad.timebase` in the pipeline, never in Spark. Values illustrative; wire names are owned by 02.

### 1.3 Declared schemas (`launchpad.normalize.schemas.DATASETS`, never inferred)
Logical types: `str`, `i32`, `i64`, `bool`, `date`, `ts` (UTC, microsecond). Every dataset has `tenant str NOT NULL` first. `row_index` is the 1-based logical-record index after the header (quoted embedded newlines count as one record). CRM records carry `capture_id`, `page_index` (1-based page in capture manifest order) and `record_index` (1-based within page).
| Dataset | Columns (in order, after `tenant`) |
|---|---|
| `identity` | `id_namespace str, external_hcp_id str, hcp_id str, valid_from ts, valid_to ts NULL, row_index i32` |
| `territory` | `hcp_id, brand, territory (str), valid_from ts, valid_to ts NULL, row_index` |
| `eligibility` | `hcp_id, brand, channel, status (str: ALLOW/DENY/UNKNOWN), valid_from ts, valid_to ts NULL, row_index` |
| `rx_weekly` | `external_hcp_id, brand (str), week_start date, rx_count i32, row_index` |
| `crm_records` | `source str, event_id str, source_updated_at ts, event_at ts, external_hcp_id str, brand str, channel str, event_type str, is_deleted bool, payload_hash str, capture_id str, page_index i32, record_index i32` (structurally valid physical records only) |
| `classification` | `subject str (crm_record/rx_row), class str, capture_id str NULL, page_index i32 NULL, record_index i32, source str NULL, event_id str NULL, source_updated_at ts NULL, brand str NULL, external_hcp_id str NULL, rx_count i32 NULL, reason_code str NULL` (one row per physical CRM record and per rx row) |
| `rejected` | `class str, reason_code str NOT NULL, capture_id str NULL, logical_name str NULL, page_index i32 NULL, record_index i32, ref str` (`ref` = `{source}:{event_id}` or `{external_hcp_id}/{brand}`) |

Parsing rules (`normalize.parse`, applied per file):
1. Read the blob via `HadoopFsIO`, verify sha256 and byte count against the plan (`OBJECT_CHECKSUM`), reject > 10 MiB or > 100,000 logical records, decode strict UTF-8, parse with Python `csv` (delimiter `config.files.delimiter`, quoting on, `strict=True`) on the driver. Then `spark.createDataFrame(rows, all-string schema)`; **all typing, vocab checks, interval checks and classification are Spark DataFrame operations** (`F.when`, `rlike`, windows, joins).
2. Header: apply `config.files.aliases[logical_name]` wire-to-canonical aliases (only wire names are accepted when an alias is declared). `canonical - header` non-empty: `HEADER_MISSING_COLUMN`. Unknown columns not in `config.files.additive_columns[logical_name]`: `HEADER_UNKNOWN_COLUMN`. Approved extras: drop them, emit **one** `ADDITIVE_COLUMN` warning per file listing names; they never reach Parquet. Duplicate header names: `HEADER_DUPLICATE`.
3. Cell validators (blank required = error): `i32` is `^[0-9]{1,10}$` and value <= 2147483647 (no sign, no spaces); `date` is `YYYY-MM-DD`; `ts` is RFC 3339 with offset, or a bare date meaning tenant-zone local midnight; `valid_to` may be empty (NULL = open-ended); `valid_from < valid_to` when both present; `status` in the three values; `brand`, `territory`, `channel` in config vocab.
4. Set checks (Spark window/group): per-key interval overlap (identity key `(id_namespace, external_hcp_id)`, territory key `(hcp_id, brand)`, eligibility key `(hcp_id, brand, channel)`; half-open `[from, to)`, touching intervals are fine), duplicate `rx_weekly (external_hcp_id, brand, week_start)`, and two rx rows resolving to the same `(hcp_id, brand)` through the `rx` namespace at `observe_at`.
5. Empty file (header only) is valid (zero rows); zero-byte or missing blob is `OBJECT_MISSING`.

### 1.4 Hard vs soft errors
| Kind | Code | Examples | Effect | Incident code |
|---|---|---|---|---|
| Hard | `OBJECT_MISSING` | blob absent/unreadable | status `hard_error`, no Parquet | `MISSING_PACKAGE` |
| Hard | `OBJECT_CHECKSUM` | stored bytes differ from the plan | same | `CHECKSUM_MISMATCH` |
| Hard | `FILE_LIMIT`, `FILE_ENCODING`, `HEADER_MISSING_COLUMN`, `HEADER_UNKNOWN_COLUMN`, `HEADER_DUPLICATE` | file contract | same | `CONTRACT_HEADER` |
| Hard | `ROW_BLANK_REQUIRED`, `ROW_BAD_TYPE`, `ROW_BAD_INTERVAL` | malformed critical row | same | `DQ_RECONCILIATION` |
| Hard | `INTERVAL_OVERLAP`, `DUPLICATE_KEY`, `VOCAB_UNKNOWN` (brand/territory/channel/status in a CSV), `RX_CANONICAL_COLLISION` | set/domain | same | `DQ_RECONCILIATION` |
| Soft | row-level reasons in section 1.6 | CRM or rx row cannot be matched | row goes to `rejected`; counted; gate blocks (section 5) | `DQ_RECONCILIATION` |
| Warning | `ADDITIVE_COLUMN`, `EXACT_DUPLICATE_COPIES` | | recorded in manifest, never blocks | none |

A data hard error finishes the job **successfully** (exit 0, Glue `SUCCEEDED`) with `_stage_manifest.json.status="hard_error"` and up to 100 `errors[]` (code, logical_name, row_index or null, detail without cell values beyond the header name). Operational faults (unhandled exception, Spark failure, S3 error, allow-list violation) exit non-zero (Glue `FAILED`): pipeline maps to exit code 4, retryable; hard errors map to exit code 3 (hold).

### 1.5 Outputs and `_stage_manifest.json`
Written under `output_prefix`: `{dataset}/part-*.parquet` for all seven datasets (an empty dataset still has one schema-only part, so loaders are uniform), then `_stage_manifest.json` last (its presence marks completion). Each dataset is sorted (`row_index`, or `capture_id,page_index,record_index`), `coalesce(1)`, written with `mode("errorifexists")`; Parquet column names lower-case, `ts` as `TIMESTAMP_MICROS`, `date` as `DATE`, nulls allowed only where the table says NULL. Part files are hashed by `HadoopFsIO.sha256` after the write.
```json
{"schema_version":1,"status":"ok","tenant":"alder","week_start":"2026-11-16","run_id":"run_...","attempt_id":"att_...",
 "plan_sha256":"...","build_id":"...",
 "datasets":{"identity":{"rows":8,"files":[{"path":"identity/part-00000-....parquet","bytes":1234,"sha256":"...","rows":8}]}},
 "counts":{"raw_crm_records":9,"malformed":0,"identical_version_copies":1,"conflicting_records":0,"distinct_valid_versions":8,
           "superseded_versions":2,"visible_tombstones":1,"visible_outside_week":0,"visible_week_events":5,
           "matched_week_events":5,"rejected_week_events":0,"raw_rx_rows":3,"valid_matched_rx":3,"rejected_rx":0,
           "matched_events_by_type":{"ENGAGED":4,"SENT":1},"rx_matched_sum_by_brand":{"A":10,"B":4}},
 "warnings":[{"code":"ADDITIVE_COLUMN","logical_name":"rx_weekly","columns":["region_note"]}],
 "errors":[]}
```
Rules: `status` is `ok` or `hard_error`; on `hard_error`, `datasets` is `{}`, `counts` is `null`, `errors` is non-empty. `path` is relative to `output_prefix`; the loader loads exactly the listed files (never lists). `plan_sha256` is sha256 of the canonical plan bytes. The manifest has no timestamps or durations (deterministic apart from file hashes).

### 1.6 Classification and rejection (executed in Spark)
Algorithm in section 2. Every rejected item has exactly one primary `reason_code`, enumerated here (precedence = list order within a class):
| Class (`rejected.class`) | Reason codes |
|---|---|
| `malformed` | `CRM_NOT_OBJECT`, `CRM_MISSING_FIELD`, `CRM_BAD_TIMESTAMP`, `CRM_BAD_TYPE` (incl. `event_id` not matching `^[A-Za-z0-9_.:-]{1,128}$`), `CRM_PAST_CUTOFF` |
| `conflicting_records` | `VERSION_CONFLICT` |
| `rejected_week_events` | `UNKNOWN_BRAND`, `UNKNOWN_CHANNEL`, `UNKNOWN_EVENT_TYPE`, `IDENTITY_UNRESOLVED`, `IDENTITY_AMBIGUOUS`, `NO_ACTIVE_ROSTER` |
| `rejected_rx` | `RX_WRONG_WEEK`, `RX_UNKNOWN_BRAND`, `RX_IDENTITY_UNRESOLVED`, `RX_NO_ROSTER` |

Output-only reason codes on mart rows (section 6): `ENGAGEMENT_SIGNAL`, `RX_SIGNAL`, `RX_MISSING`, `NO_ELIGIBLE_CHANNEL`. Gate rule codes are in section 5.

## 2. CRM version classification (pseudo-code)
Canonical fields come from `normalize.crm_extract.extract(adapter, page_bytes)` (config-driven wire-to-canonical mapping; page shapes owned by 03): `event_id, source_updated_at, event_at, external_hcp_id (namespace crm), brand, channel, event_type, is_deleted`. `source` = `config.source`. `payload_hash = sha256(canonical_json({event_at, external_hcp_id, brand, channel, event_type, is_deleted}))` (timestamps as UTC ISO, microseconds); for a tombstone (`is_deleted=true`) it is `sha256(canonical_json({"is_deleted": true}))` because its other fields are optional (03 §2), so two copies of one tombstone version never conflict. **Version key** = `(tenant, source, event_id, source_updated_at)`. **Event key** = `(tenant, source, event_id)`.
```text
classify(records, cutoff, week_start_utc, week_end_utc, observe_at, identity, territory, config):
  # records = every physical record from every pinned capture, in (capture_id, page_index, record_index) order
  for r in records:                                   # step 1: malformed
      reason = first of [not_object, missing_field, bad_timestamp, bad_type] else
               CRM_PAST_CUTOFF if r.source_updated_at > cutoff else None
      if reason: r.class = malformed; reject(r, reason)          # contract error, counted, blocks
  valid = records without class
  for g in group(valid, version_key):                 # step 2: copies and conflicts
      if count_distinct(g.payload_hash) > 1:
          all g -> class conflicting_records; reject(each, VERSION_CONFLICT)   # whole group leaves the valid count
      else:
          rep = min(g by (capture_id, page_index, record_index)); rep.class = None (continues)
          others -> identical_version_copies                       # warning EXACT_DUPLICATE_COPIES
  versions = reps of non-conflicting groups           # = distinct_valid_versions
  for e in group(versions, event_key):                # step 3: visible winner at cutoff
      winner = max(e by source_updated_at)            # all versions are already <= cutoff
      others -> superseded_versions
      if winner.is_deleted:                                  winner -> visible_tombstones
      elif not (week_start_utc <= winner.event_at < week_end_utc): winner -> visible_outside_week
      else: winner -> visible_week_events                    # step 4 below
  for w in visible_week_events:                       # step 4: matched or rejected (first failing check wins)
      brand not in config.brands            -> rejected UNKNOWN_BRAND
      channel not in config.channels        -> rejected UNKNOWN_CHANNEL
      event_type not in config.event_types  -> rejected UNKNOWN_EVENT_TYPE
      ids = {i.hcp_id for i in identity if i.tenant==w.tenant and i.id_namespace==config.source.id_namespace
             and i.external_hcp_id==w.external_hcp_id and i.valid_from <= w.event_at
             and (i.valid_to is None or w.event_at < i.valid_to)}      # at OCCURRENCE time
      len(ids)==0 -> IDENTITY_UNRESOLVED ; len(ids)>1 -> IDENTITY_AMBIGUOUS
      no territory row (hcp_id, brand) active at observe_at -> NO_ACTIVE_ROSTER   # at WEEK END - 1us
      else matched_week_events
```
Semantics:
- **Past cutoff**: capture rows are already committed at or before the cutoff, so a record with `source_updated_at > cutoff` is a contract error (`CRM_PAST_CUTOFF`, class `malformed`); it never competes in step 3. Equality (`== cutoff`) is visible.
- **Moved events**: the winner is chosen first, then the week filter is applied to the winner's `event_at`. An event whose newer version moves it to another week is `superseded` (old version) plus `visible_outside_week` (winner) in the old week's scope, and `visible_week_events` in the new week's scope. It is never counted twice in one scope. A replay of an older capture set yields the older winner.
- A tombstone winner suppresses the event; older versions are `superseded_versions`.
- Tie on `source_updated_at` with different `payload_hash` is `conflicting_records` (hold); with equal hash it is an identical copy.
- rx rows (class `matched_rx` / `rejected_rx`, subject `rx_row`): `week_start != plan.week_start` -> `RX_WRONG_WEEK`; brand not in vocab -> `RX_UNKNOWN_BRAND`; no `rx`-namespace identity at `observe_at` -> `RX_IDENTITY_UNRESOLVED`; no territory row for `(hcp_id, brand)` at `observe_at` -> `RX_NO_ROSTER`; else `matched_rx` with its `rx_count`.

## 3. Loader (`Warehouse.load(stage_manifest, namespace)`)
Common: namespace = `attempt_id` (one schema per attempt; DuckDB: one file `{workdir}/warehouse/{attempt_id}.duckdb`, never shared between jobs/tenants). Tables `raw_{dataset}` for the seven datasets are created from `normalize.schemas.ddl(dataset, dialect)`, one type map for both dialects: `str` VARCHAR, `i32` INTEGER, `bool` BOOLEAN, `date` DATE, `ts` TIMESTAMP (DuckDB) / `TIMESTAMP_NTZ(6)` (Snowflake) holding **UTC wall-clock** values (no session-timezone dependence). Before loading, each listed file is verified with `ObjectStore.verify(key, sha256)`. After loading, `loaded = SELECT count(*)` is compared with `manifest.datasets[d].rows` (expected). Return `LoadReport{expected, loaded, query_ids}`; any difference is gate rule `LOAD_COUNT_MISMATCH`. Identifiers go through `quote_ident(name)` (regex `^[A-Za-z_][A-Za-z0-9_]{0,127}$`, dataset names from the fixed list, schema from `attempt_id` regex `^att_[a-z2-7]+$` upper-cased for Snowflake). Values use driver bind parameters. `COPY` cannot bind stage paths or file names, so they are built only from the stage manifest and validated by regex (`^[A-Za-z0-9_./=-]+$`, no `..`) before quoting.

**DuckDB**: download verified parts to a temp dir, then `CREATE TABLE raw_x (<ddl>)` and `INSERT INTO raw_x SELECT <explicit CAST of each column> FROM read_parquet([<files>])`. Column order and types come from the same DDL, so the registered types equal the Snowflake ones.

**Snowflake** (stage and file format created by `infra/snowflake`, doc 09; the loader only uses them):
```sql
-- once per account (infra)
CREATE FILE FORMAT FDL_SANDBOX.STAGING.PARQUET_STRICT TYPE = PARQUET USE_LOGICAL_TYPE = TRUE BINARY_AS_TEXT = FALSE;
CREATE STAGE FDL_SANDBOX.STAGING.NORMALIZED_STAGE URL = 's3://sandbox-fdl-normalized/' STORAGE_INTEGRATION = FDL_S3_INT
  FILE_FORMAT = FDL_SANDBOX.STAGING.PARQUET_STRICT;

-- per attempt (new schema each time, so no dependence on load history)
CREATE SCHEMA FDL_SANDBOX.ATT_01J9XYZ;                           -- = upper(attempt_id); fails if it exists
CREATE TABLE FDL_SANDBOX.ATT_01J9XYZ.RAW_IDENTITY (TENANT VARCHAR NOT NULL, ID_NAMESPACE VARCHAR NOT NULL,
  EXTERNAL_HCP_ID VARCHAR NOT NULL, HCP_ID VARCHAR NOT NULL, VALID_FROM TIMESTAMP_NTZ(6) NOT NULL,
  VALID_TO TIMESTAMP_NTZ(6), ROW_INDEX INTEGER NOT NULL);
COPY INTO FDL_SANDBOX.ATT_01J9XYZ.RAW_IDENTITY
  FROM @FDL_SANDBOX.STAGING.NORMALIZED_STAGE/alder/2026-11-16/run_01J9ABC/att_01J9XYZ/identity/
  FILES = ('part-00000-3f2a.parquet')                            -- exactly the manifest list
  FILE_FORMAT = (FORMAT_NAME = 'FDL_SANDBOX.STAGING.PARQUET_STRICT')
  MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE
  ON_ERROR = ABORT_STATEMENT;
```
After each COPY: `query_id = cursor.sfqid`; `loaded` = sum of `rows_loaded` from the COPY result rows, cross-checked with `SELECT count(*) FROM <table>`. A COPY error aborts the statement; the pipeline treats it as operational failure (exit 4) and a retry creates a new attempt and schema. 

## 4. dbt project (`dbt/`, one set of SQL; profiles `duckdb`, `snowflake`)
Run vars passed by the warehouse adapter (`dbt build --vars`): `tenant, crm_namespace, week_start, week_start_utc, week_end_utc, observe_at_utc, cutoff_utc, brands, channels, event_types`. Sources: `source('landing', 'raw_<dataset>')`, `schema: "{{ target.schema }}"`. Surrogate key: `hcp_key = tenant || ':' || hcp_id` (01 section 8).

**Adapter macros** (the only dialect code): `lp_ts_lit(iso)` (`cast('...' as timestamp)` / `to_timestamp_ntz('...')`), `lp_string_agg(expr, sep)` (`string_agg(expr, sep order by expr)` / `listagg(expr, sep) within group (order by expr)`; ignores NULLs, NULL when empty), `lp_in_interval(from, to, ts)`, and dbt built-ins `dbt.type_string()/type_int()/type_timestamp()` where a physical type is spelled. Everything else (`least`, `coalesce`, `concat_ws`, `count(distinct)`, `max`, `min`) is portable.
```sql
-- macros/lp_in_interval.sql: half-open [valid_from, valid_to); NULL valid_to is open-ended
{% macro lp_in_interval(vf, vt, ts) -%}
  ({{ ts }} >= {{ vf }} and ({{ vt }} is null or {{ ts }} < {{ vt }}))
{%- endmacro %}
```
| Model | Layer / mat. | Grain (unique key) | Purpose and key tests |
|---|---|---|---|
| `stg_identity`, `stg_territory`, `stg_eligibility`, `stg_rx_weekly`, `stg_crm_records`, `stg_classification`, `stg_rejected` | view | as the raw dataset (`tenant,row_index` or `tenant,capture_id,page_index,record_index`) | typed rename + `hcp_key`; `not_null` on keys, `accepted_values` (status, brand, channel, event_type), `relationships` none (all joins are temporal) |
| `int_event_versions` | table | `tenant,source,event_id,source_updated_at` (one distinct valid version) + `visibility` | dedupe identical copies, exclude conflict groups, winner per event key, visibility in `superseded/tombstone/outside_week/week_event`. Tests: unique key, exactly one non-superseded row per event key, `source_updated_at <= cutoff` |
| `int_identity_resolved` | table | `subject,tenant,ref` (`crm_event`: `source\|event_id`; `rx_row`: `external_hcp_id\|brand`) | temporal identity: events at `event_at`, rx at `observe_at`; `n_matches`, `hcp_key` only when `n_matches=1`. Tests: unique key, `n_matches` in (0,1) |
| `dim_weekly_roster` | table | `tenant,week_start,brand,hcp_key` | territory active at `observe_at`. Tests: unique key; each `(tenant,hcp_key,brand)` once |
| `fct_engagement` | table | `tenant,week_start,source,event_id` | matched week events (vocab ok, `n_matches=1`, roster row exists). Tests: unique key, `event_type` accepted, tenant on every row |
| `fct_rx_weekly` | table | `tenant,week_start,brand,hcp_key` | matched rx rows (week = plan week, brand ok, identity 1, roster row). Test: unique key |
| `mart_hcp_weekly` | table | `tenant,week_start,brand,hcp_key` | one row per roster row; contract enforced |
| `audit_crm_counts` | table | 1 row | the section-5 CRM counts recomputed in SQL from `stg_crm_records` + `stg_rejected(malformed)`, independent of Spark's `classification` |
| `audit_rx_counts` | table | `tenant,week_start,brand` | `raw_rx_rows`, `matched_rx_rows`, `rejected_rx`, `input_matched_rx` (from `stg_classification`), `fact_rx` (`fct_rx_weekly`), `mart_rx` (non-null) |
| `audit_row_accounting` | table | `subject,ref` | every week event / rx row appears in exactly one of `fct_*` or `stg_rejected` |
| `audit_mart_checks` | table | 1 row | `mart_rows`, `roster_rows`, `plan_rows` (score not null), `duplicate_mart_keys`, `orphan_fct_rows` (fct rows without a mart row) |

**Contracts**: `contract: {enforced: true}` with column `data_type` aliases (`varchar, integer, date, timestamp`) on all `fct_*`, `dim_weekly_roster` and `mart_hcp_weekly`; the parity test builds both adapters to prove the aliases are accepted. **Descriptions** on every model and column in `schema.yml`.

**Temporal join (events, occurrence time)** inside `int_identity_resolved`:
```sql
select 'crm_event' as subject, v.tenant, v.source || '|' || v.event_id as ref,
       count(i.hcp_id) as n_matches,
       case when count(i.hcp_id) = 1 then min(i.tenant || ':' || i.hcp_id) end as hcp_key
from {{ ref('int_event_versions') }} v
left join {{ ref('stg_identity') }} i
  on  i.tenant = v.tenant                               -- tenant boundary
  and i.id_namespace = '{{ var("crm_namespace") }}'   -- config source.id_namespace (02), e.g. veeva / sfdc
  and i.external_hcp_id = v.external_hcp_id
  and {{ lp_in_interval('i.valid_from', 'i.valid_to', 'v.event_at') }}
where v.visibility = 'week_event'
group by v.tenant, v.source, v.event_id
union all                                               -- rx: week aggregate, observe_at
select 'rx_row', x.tenant, x.external_hcp_id || '|' || x.brand, count(i.hcp_id),
       case when count(i.hcp_id) = 1 then min(i.tenant || ':' || i.hcp_id) end
from {{ ref('stg_rx_weekly') }} x
left join {{ ref('stg_identity') }} i
  on  i.tenant = x.tenant and i.id_namespace = 'rx' and i.external_hcp_id = x.external_hcp_id
  and {{ lp_in_interval('i.valid_from', 'i.valid_to', lp_ts_lit(var('observe_at_utc'))) }}
group by x.tenant, x.external_hcp_id, x.brand
```

**`mart_hcp_weekly`** (both sides preaggregated to the mart grain before joining, so fan-out is impossible; left joins keep every roster row):
```sql
with roster as (select * from {{ ref('dim_weekly_roster') }}),
eng as (
  select tenant, week_start, brand, hcp_key,
         count(distinct case when event_type = 'ENGAGED' then source || ':' || event_id end) as engagement_count,
         {{ lp_string_agg("source || ':' || event_id", "'|'") }} as event_refs
  from {{ ref('fct_engagement') }} group by tenant, week_start, brand, hcp_key),
rx as (
  select tenant, week_start, brand, hcp_key, sum(rx_count) as rx_count,
         'rx#' || cast(min(row_index) as varchar) as rx_ref
  from {{ ref('fct_rx_weekly') }} group by tenant, week_start, brand, hcp_key),
channels as (  -- config channel vocabulary from run vars
  {% for ch in var('channels') %}select '{{ ch }}' as channel{% if not loop.last %} union all {% endif %}{% endfor %}),
ch_status as (  -- one row per roster row x configured channel; missing state = UNKNOWN (spec §3)
  select r.tenant, r.hcp_key, r.brand, c.channel, coalesce(e.status, 'UNKNOWN') as status
  from roster r
  cross join channels c                                   -- lint:allow-cross (vocabulary, no tenant data)
  left join {{ ref('stg_eligibility') }} e
    on  e.tenant = r.tenant and e.tenant || ':' || e.hcp_id = r.hcp_key and e.brand = r.brand and e.channel = c.channel
    and {{ lp_in_interval('e.valid_from', 'e.valid_to', lp_ts_lit(var('observe_at_utc'))) }}),
el as (
  select tenant, hcp_key, brand,
         {{ lp_string_agg("case when status = 'ALLOW' then channel end", "'|'") }} as allowed_channels,
         count(case when status = 'ALLOW' then 1 end) as eligible_channel_count,
         {{ lp_string_agg("channel || ':' || status", "'|'") }} as channel_status
  from ch_status group by tenant, hcp_key, brand)
select r.tenant, r.week_start, r.brand, r.hcp_id, r.hcp_key, r.territory,
       coalesce(e.engagement_count, 0)                      as engagement_count,
       x.rx_count                                           as rx_count,          -- NULL = no rx row
       coalesce(l.allowed_channels, '')                     as allowed_channels,
       coalesce(l.eligible_channel_count, 0)                as eligible_channel_count,
       case when coalesce(l.eligible_channel_count, 0) > 0
            then 3 * least(coalesce(e.engagement_count, 0), 10) + least(coalesce(x.rx_count, 0), 20) end as score,
       concat_ws('|',
         case when coalesce(e.engagement_count, 0) > 0 then 'ENGAGEMENT_SIGNAL' end,
         case when x.rx_count > 0 then 'RX_SIGNAL' end,
         case when x.rx_count is null then 'RX_MISSING' end,
         case when coalesce(l.eligible_channel_count, 0) = 0 then 'NO_ELIGIBLE_CHANNEL' end) as reason_codes,
       l.channel_status                                     as channel_status,
       concat_ws('|', e.event_refs, x.rx_ref)               as evidence_refs
from roster r
left join eng e on e.tenant = r.tenant and e.week_start = r.week_start and e.brand = r.brand and e.hcp_key = r.hcp_key
left join rx  x on x.tenant = r.tenant and x.week_start = r.week_start and x.brand = r.brand and x.hcp_key = r.hcp_key
left join el  l on l.tenant = r.tenant and l.brand = r.brand and l.hcp_key = r.hcp_key
```

**Tests proving the invariants**
- *No fan-out*: `unique_combination(tenant,week_start,brand,hcp_key)` on mart, fct and dim (custom generic test in `dbt/tests/generic/`, no package dependency); singular test `mart_rows = roster_rows` (`audit_mart_checks`).
- *Tenant boundary*: (a) `tests/unit/test_dbt_join_lint.py` parses every `dbt/models/**/*.sql` and fails if any `join ... on` clause lacks a `tenant` equality (the only allow-list entries are `audit_*` single-row cross joins marked `-- lint:allow-cross`); (b) a two-tenant dbt run on identical namespace-local IDs (`U1` in alder and birch, different data) must produce per-tenant results equal to the single-tenant runs.
- *No silently dropped rows*: `audit_row_accounting` singular test returns zero rows where `accounted_in_fct + accounted_in_rejected <> 1`; `orphan_fct_rows = 0`; anti-join of the Spark `rejected(rejected_week_events)` keys against the SQL-derived rejected set returns zero rows both ways (two independent implementations agree).

## 5. Release gate and reconciliation
### 5.1 Rules
`launchpad.quality.gate.evaluate(stage_manifest, load_report, wh_counts, policy) -> Reconciliation`. Any blocking rule failing means hold with that incident code and the last good release stays active. A missing file is **always** a hold (also when `allow_empty=true`).
| Rule code | Severity | Condition (fails when) | Incident code | Evaluated at |
|---|---|---|---|---|
| `PACKAGE_MISSING` | block | no package at the intake head by cutoff, or a listed blob is missing | `MISSING_PACKAGE` | pipeline pin / normalize `OBJECT_MISSING` |
| `CAPTURE_INCOMPLETE` | block | no committed capture at the scheduled instant, truncated or past 100 pages/100,000 records | `CAPTURE_INCOMPLETE` | pipeline pin (03) |
| `CONTRACT` | block | stage `status=hard_error` with a `CONTRACT_HEADER`-mapped code | `CONTRACT_HEADER` | normalize |
| `OBJECT_CHECKSUM` | block | stage `hard_error` `OBJECT_CHECKSUM` | `CHECKSUM_MISMATCH` | normalize |
| `HARD_DATA` | block | stage `hard_error` for malformed rows, overlap, duplicate key, unknown brand/territory in CSV, rx canonical collision | `DQ_RECONCILIATION` | normalize |
| `VERSION_CONFLICT` | block | `conflicting_records > 0` | `DQ_RECONCILIATION` | stage counts |
| `MALFORMED_CRM` | block | `malformed > 0` (includes past-cutoff) | `DQ_RECONCILIATION` | stage counts |
| `UNMATCHED_IDENTITY` | block | any rejected event or rx row with reason `IDENTITY_UNRESOLVED`, `IDENTITY_AMBIGUOUS`, `NO_ACTIVE_ROSTER`, `RX_IDENTITY_UNRESOLVED` or `RX_NO_ROSTER` | `IDENTITY_UNMATCHED` | stage counts |
| `REJECTED_VOCAB` | block | any other rejected event or rx row (`UNKNOWN_BRAND`, `UNKNOWN_CHANNEL`, `UNKNOWN_EVENT_TYPE`, `RX_WRONG_WEEK`, `RX_UNKNOWN_BRAND`) | `DQ_RECONCILIATION` | stage counts |
| `IDENTITY_MISMATCH` | block | any identity in 5.2 false | `DQ_RECONCILIATION` | gate |
| `SUM_MISMATCH` | block | rx `input_matched`, `fact`, `mart` disagree (total, brand, brand+hcp) | `DQ_RECONCILIATION` | gate |
| `DUPLICATE_MART_KEY` | block | `duplicate_mart_keys > 0` or `mart_rows <> roster_rows` | `DQ_RECONCILIATION` | gate |
| `LOAD_COUNT_MISMATCH` | block | expected <> loaded rows for any dataset | `DQ_RECONCILIATION` | loader |
| `EMPTY_NOT_ALLOWED` | block | no-data scope and `allow_empty=false` | `DQ_RECONCILIATION` | gate |
| `DF_AUDIT_MISMATCH` | block | DataFusion check fails (section 6.5) | `DQ_RECONCILIATION` | after export |
| `STALE_CANDIDATE` | block | intake head, config hash or active pointer moved before activation | `STALE_CANDIDATE` | activation (05) |
| `PUBLISH_DEPENDENCY` | block | object store, PG or export dependency unavailable after retries | `PUBLISH_DEPENDENCY` | export/activation (05) |
| `ADDITIVE_COLUMN` | warn | approved additive column dropped (one per file) | `CONTRACT_ADDITIVE_COLUMN` (the only warning that also emits an alert, deduplicated per tenant/week) | normalize |
| `EXACT_DUPLICATE_COPIES` | warn | `identical_version_copies > 0` | none | stage counts |
| `RX_MISSING_OPTIONAL` | warn | mart rows with `rx_count IS NULL` (count reported) | none | mart |
| `ELIGIBILITY_UNKNOWN` | warn | roster rows x channels with no active ALLOW/DENY state (explicit `UNKNOWN` or missing) | none | mart |

When several blocking rules fail, the hold records all of them in `reconciliation.json` and takes the incident code of the first failing rule in table order. Warnings other than `ADDITIVE_COLUMN` are recorded in `reconciliation.json` only. Golden fixtures carry explicit `DENY` rows for non-allowed channels, so `ELIGIBILITY_UNKNOWN` fires only where a fixture intends it (alder U3 `UNKNOWN`, birch U3 `DENY`).

**`allow_empty`**: *no-data* = complete package (four files, valid headers), committed capture, and `raw_crm_records = raw_rx_rows = roster_rows = 0`. If `plan.config.files.allow_empty` (signed fixture policy, 02 §1) is true the gate passes with `status="no_data"` (zero-row Parquet, header-only CSV, manifest `status:"no_data"`); else `EMPTY_NOT_ALLOWED`. Events against an empty roster are rejected (`NO_ACTIVE_ROSTER`), not no-data.

### 5.2 Identities as executable assertions
`c` = stage counts (Spark), `w` = `audit_crm_counts`/`audit_rx_counts` (SQL). Each assertion yields `{id, expr, lhs, rhs, passed}`.
```python
def identities(c, w, rx_rows, wh):
    chk = []
    def eq(i, expr, a, b): chk.append({"id": i, "expr": expr, "lhs": a, "rhs": b, "passed": a == b})
    eq("I1", "raw_crm_records = malformed + identical_version_copies + conflicting_records + distinct_valid_versions",
       c.raw_crm_records, c.malformed + c.identical_version_copies + c.conflicting_records + c.distinct_valid_versions)
    eq("I2", "distinct_valid_versions = superseded + tombstones + outside_week + week_events",
       c.distinct_valid_versions, c.superseded_versions + c.visible_tombstones + c.visible_outside_week + c.visible_week_events)
    eq("I3", "visible_week_events = matched_week_events + rejected_week_events",
       c.visible_week_events, c.matched_week_events + c.rejected_week_events)
    eq("I4", "warehouse fct_engagement rows = matched_week_events", wh.fct_engagement_rows, c.matched_week_events)
    eq("I5", "raw_rx_rows = valid_matched_rx + rejected_rx", c.raw_rx_rows, c.valid_matched_rx + c.rejected_rx)
    for b in rx_rows:                               # per tenant/week/brand (grouped grain)
        eq(f"I6.{b.brand}", "input_matched_rx = fact_rx = mart_rx",
           (b.input_matched_rx, b.fact_rx), (b.fact_rx, b.mart_rx))
    eq("I6.total", "sum input_matched = sum fact = sum mart_non_null",
       (sum_(rx_rows.input_matched_rx), sum_(rx_rows.fact_rx)), (sum_(rx_rows.fact_rx), sum_(rx_rows.mart_rx)))
    eq("I6.hcp", "per brand+hcp: rows where fact_rx <> mart_rx", wh.rx_hcp_diff_rows, 0)   # full outer join diff query
    for k in COUNT_KEYS:                            # Spark vs SQL independent classification
        eq(f"I7.{k}", f"stage.{k} = sql.{k}", c[k], w[k])
    return chk
```

### 5.3 `reconciliation.json` (exported on pass or no_data; the same object with `status:"hold"` is stored in `quality_result` on hold)
```json
{"schema_version":1,"tenant":"alder","week_start":"2026-11-16","status":"pass",
 "scope":{"week_start_utc":"...Z","week_end_utc":"...Z","observe_at_utc":"...Z","cutoff_utc":"...Z"},
 "counts":{ "...same keys as stage counts..." : 0 },
 "rx_by_brand":[{"brand":"A","raw_rx_rows":2,"input_matched_rx":10,"fact_rx":10,"mart_rx":10}],
 "mart":{"mart_rows":4,"roster_rows":4,"plan_rows":3,"matched_aggregate_rows":3,"rx_total":14},
 "identities":[{"id":"I1","expr":"...","lhs":9,"rhs":9,"passed":true}],
 "rules":[{"rule":"VERSION_CONFLICT","severity":"block","passed":true,"incident_code":"DQ_RECONCILIATION","observed":0}],
 "warnings":[{"code":"EXACT_DUPLICATE_COPIES","count":1}],
 "no_data":false}
```
`status` is `pass`, `no_data` or `hold`. No timestamps, durations, query IDs or HCP-level values (01 invariant 6); rejected items are summarized by `reason_code -> count`, with provenance staying in the `rejected` Parquet.

## 6. Outputs
### 6.1 `hcp_weekly.parquet`
Written by `launchpad.export` with pyarrow from `SELECT ... FROM mart_hcp_weekly ORDER BY brand, territory, hcp_id` (same writer for both warehouses), explicit schema, zstd, one row group:
| # | Column | Type | Notes |
|---|---|---|---|
| 1 | `tenant` | string | not null |
| 2 | `week_start` | date32 | not null |
| 3 | `brand` | string | not null |
| 4 | `hcp_id` | string | tenant-local ID (warehouse key is `tenant:hcp_id`; `tenant` column qualifies it) |
| 5 | `territory` | string | not null |
| 6 | `engagement_count` | int32 | distinct matched ENGAGED events, any channel |
| 7 | `rx_count` | int32 | NULL if no rx row; 0 is a real zero |
| 8 | `allowed_channels` | list<string> | sorted; `[]` if none (split of the `|` string) |
| 9 | `eligible_channel_count` | int32 | `len(allowed_channels)` |
| 10 | `score` | int32 | NULL when `eligible_channel_count = 0` |
| 11 | `reason_codes` | list<string> | fixed order below |
| 12 | `evidence_refs` | list<string> | `{source}:{event_id}` sorted, then `rx#{row_index}`; internal only, not in CSV |
| 13 | `channel_status` | list<string> | `CHANNEL:STATUS` for every configured channel, sorted (e.g. `EMAIL:UNKNOWN`, `REP_CALL:ALLOW`); the observed eligibility state at `observe_at` ("historic channel status" in the API, 06). Not in CSV |

### 6.2 Score and reason codes (`score_formula_version = "score.v1"`, constant `launchpad.scorer.formula.FORMULA_VERSION`; the SQL in section 4 and the Python formula in 06 §4.1 must agree, proven by the A11 parity test)
`score = 3 * min(engagement_count, 10) + min(coalesce(rx_count, 0), 20)` when `eligible_channel_count > 0`, else NULL (row stays in the mart, excluded from the plan). `reason_codes`, in this order: `ENGAGEMENT_SIGNAL` if `engagement_count > 0`; `RX_SIGNAL` if `rx_count > 0`; `RX_MISSING` if `rx_count IS NULL`; `NO_ELIGIBLE_CHANNEL` if `eligible_channel_count = 0`.

### 6.3 `field_plan.csv`
Rows: mart rows with `score IS NOT NULL`. Sort: `brand ASC, territory ASC, score DESC, hcp_id ASC`. UTF-8 without BOM, LF, header row, field delimiter = **tenant config delimiter** (`plan.config.files.delimiter`), minimal quoting (any field containing the delimiter, quote or newline is quoted). NULL `rx_count` is an empty field. List values are joined with `|`.
Columns: `tenant,week_start,brand,territory,hcp_id,score,engagement_count,rx_count,allowed_channels,eligible_channel_count,reason_codes`.

### 6.4 Release `manifest.json` (canonical JSON; `release_id` is NOT included because it is assigned in the activation transaction after export; the artifact prefix is keyed by `attempt_id`)
```json
{"schema_version":1,"tenant":"alder","quality_status":"pass","trigger":"initial",
 "week_start":"2026-11-16","week_end":"2026-11-23","week_start_utc":"...Z","week_end_utc":"...Z",
 "run_id":"run_...","attempt_id":"att_...","run_key":"...","mode":"demo","build_id":"...","config_hash":"...",
 "package":{"package_id":"...","revision":2,"arrival_at":"...Z"},
 "capture":{"capture_ids":["cap_..."],"cutoff_utc":"...Z"},
 "as_of":"...Z","due_at_utc":"...Z",
 "counts":{"mart_rows":4,"plan_rows":3,"matched_aggregate_rows":3},
 "rx_totals":{"by_brand":{"A":10,"B":4},"total":14},
 "score_formula_version":"score.v1",
 "semantic_digest":{"algorithm":"sha256-canonical-rows-v1","value":"..."},
 "artifacts":[{"name":"hcp_weekly.parquet","key":"alder/2026-11-16/att_.../hcp_weekly.parquet","bytes":1,"sha256":"..."},
              {"name":"field_plan.csv","key":"...","bytes":1,"sha256":"..."},{"name":"reconciliation.json","key":"...","bytes":1,"sha256":"..."}]}
```
`arrival_at` = selected package arrival time (PG), `cutoff_utc` = CRM capture cutoff, `as_of` = the run's fixed cutoff (the observation time the release represents), `due_at_utc` = Wednesday 09:00 tenant-local as UTC. `quality_status` is `pass` or `no_data`. The manifest is written **before** activation, so it carries no publish time: `published_at` and lateness are set once by the activation transaction in PG `release` (05) and are never rewritten by a rerun (spec §5). `manifest.json` does not list itself; the activation transaction records its own sha256 in PG. Fields owned by 05 (reason for a correction, release number) are added by 05 into this schema if needed; `rx_totals` is the sum of non-null `rx_count` per brand.

### 6.5 Semantic digest and byte checksums
Semantic digest (compared across DuckDB and Snowflake, and across replays):
1. Take the logical `hcp_weekly` rows (all 13 section 6.1 fields, evidence included), sorted by `(tenant, week_start, brand, hcp_id)` as strings.
2. Row line = `launchpad.canonical_json.dumps(row)` where `week_start` is `YYYY-MM-DD`, ints are JSON integers, NULL is `null`, lists are arrays (already ordered); sorted keys give the stable field order.
3. `digest = sha256( dumps({"schema":"hcp_weekly","version":1,"columns":[<names in 6.1 order>]}) + "\n" + "\n".join(lines) + "\n" )` as lowercase hex; zero rows hash the header line only.
Excluded from equality: run/attempt IDs, `build_id`, every timestamp and timing, Parquet encoding, row-group layout, compression, file bytes. **Byte checksums**: sha256 of each artifact's exact bytes in `manifest.artifacts`, verified by read-back after `put_if_absent`; they prove integrity of one artifact, never cross-engine equality.

### 6.6 DataFusion audit (`launchpad.audit.datafusion_check(local_parquet_path, manifest)`)
Input: the read-back, checksum-verified `hcp_weekly.parquet` and the release manifest; no warehouse access. `ctx.register_parquet("t", path)`, then `SELECT count(*) FROM t` and `SELECT brand, coalesce(sum(rx_count),0) FROM t GROUP BY brand`. Compare to `manifest.counts.mart_rows` and `manifest.rx_totals.by_brand` (a brand present on one side only compares against 0; NULL sums are 0).
```json
{"schema_version":1,"engine":"datafusion","tenant":"alder","week_start":"2026-11-16","attempt_id":"att_...","passed":true,
 "checks":[{"name":"row_count","expected":4,"observed":4,"passed":true},
           {"name":"rx_total.A","expected":10,"observed":10,"passed":true},{"name":"rx_total.B","expected":4,"observed":4,"passed":true}],
 "mismatches":[]}
```
A failing check lists `{name, expected, observed}` in `mismatches` and raises rule `DF_AUDIT_MISMATCH` (hold, `DQ_RECONCILIATION`, no activation). The result is stored by the pipeline in `quality_result`.

## 7. Worked golden example (isolated happy week, one tenant)
Capture (source `veeva`; times are all `<= cutoff`, inside the week unless stated). Physical records in order:
| # | event_id | version | type | HCP (via crm alias) | Note |
|---|---|---|---|---|---|
| 1 | E1 | v1 | ENGAGED | U1 | |
| 2 | E1 | v1 | ENGAGED | U1 | exact repeat (same `payload_hash`) |
| 3 | E2 | v1 | ENGAGED | U1 | later superseded |
| 4 | E2 | v2 | ENGAGED | U1 | winner |
| 5 | E3 | v1 | ENGAGED | U2 | later tombstoned |
| 6 | E3 | v2 | (deleted) | U2 | tombstone winner |
| 7 | E4 | v1 | ENGAGED | U2 | |
| 8 | E5 | v1 | ENGAGED | U3 | |
| 9 | E6 | v1 | SENT | U4 | |

Package: identity (`crm` and `rx` aliases per HCP, disjoint intervals), territory (U1,U2 A/EAST; U3 A/WEST; U4 B/WEST), eligibility (U1 REP_CALL ALLOW; U2 EMAIL ALLOW; U3 DENY/UNKNOWN only; U4 REP_CALL ALLOW), rx_weekly (U1/A 10, U2/A 0, U4/B 4; row_index 1, 2, 3; U3 absent).
| Identity | Trace | Result |
|---|---|---|
| I1 | step 1 malformed 0; step 2 copies: #2 only; conflicts 0; `9 = 0 + 1 + 0 + 8` | distinct_valid_versions = 8 (rows 1,3,4,5,6,7,8,9) |
| I2 | step 3 per event key: E1 (single), E2 winner v2 (v1 superseded), E3 winner v2 (v1 superseded), E4, E5, E6. superseded = 2 (#3, #5); tombstone = 1 (#6); outside week 0; week events = E1, E2v2, E4, E5, E6; `8 = 2 + 1 + 0 + 5` | week_events = 5 |
| I3 | step 4: all brands/channels/types valid; each external CRM id resolves to exactly one HCP at `event_at`; each (HCP, brand) has a territory row at `observe_at`; `5 = 5 + 0` | matched = 5 (ENGAGED 4: E1, E2, E4, E5; SENT 1: E6), rejected 0 |
| I4 | `fct_engagement` rows (U1: E1, E2; U2: E4; U3: E5; U4: E6) | 5 = 5 |
| I5 | rx rows: all week matches, identities (`rx` namespace) resolve, roster present; `3 = 3 + 0` | valid_matched_rx = 3 |
| I6 | per brand `input_matched_rx = fact_rx = mart_rx`: A 10 = 10 = 10 (U1 10 + U2 0), B 4 = 4 = 4; total 14; U3's `rx_count` is NULL and is not summed | passes |
| I7 | SQL-derived counts equal Spark counts (copies from `count(*) - count(distinct)`) | passes |

Expected `mart_hcp_weekly` (4 rows; plan rows 3, matched aggregate rows 3):
| hcp | brand/territory | eng | rx | allowed_channels | eligible | score | reason_codes | evidence_refs |
|---|---|---|---|---|---|---|---|---|
| U1 | A/EAST | 2 | 10 | REP_CALL | 1 | 16 | ENGAGEMENT_SIGNAL, RX_SIGNAL | veeva:E1, veeva:E2, rx#1 |
| U2 | A/EAST | 1 | 0 | EMAIL | 1 | 3 | ENGAGEMENT_SIGNAL | veeva:E4, rx#2 |
| U3 | A/WEST | 1 | NULL | (none) | 0 | NULL | ENGAGEMENT_SIGNAL, RX_MISSING, NO_ELIGIBLE_CHANNEL | veeva:E5 |
| U4 | B/WEST | 0 | 4 | REP_CALL | 1 | 4 | RX_SIGNAL | veeva:E6, rx#3 |

`field_plan.csv` (3 rows, sorted brand, territory, score DESC, hcp ASC): `A,EAST,U1,16`, `A,EAST,U2,3`, `B,WEST,U4,4` (U3 excluded). Manifest `counts = {mart_rows:4, plan_rows:3, matched_aggregate_rows:3}`, `rx_totals = {A:10, B:4, total:14}`. DataFusion expects row count 4 and brand sums A 10 (U1 10 + U2 0, U3 NULL ignored), B 4: pass.
Variants from the spec: Alder W2 r2 (header restored) and r3 (U1 rx 11) publish totals 14 and 15 and U1 scores 16 and 17 (`3*2 + 11 = 17`); rollback returns 14 and 16. W2 r1 with `script_volume` instead of `script_total` yields `HEADER_MISSING_COLUMN` + `HEADER_UNKNOWN_COLUMN`, hold `CONTRACT_HEADER`. Birch W2 with an approved additive column yields one `ADDITIVE_COLUMN` warning and publishes.
## Spec traceability
| Spec requirement | Section |
|---|---|
| Declared schemas, aliases, row/page+record index, typed Parquet, classification, rejected, stage manifest; hard errors; cloud entry and Glue run info (l.94, l.63) | 1 |
| Dedup, conflict hold, winner, tombstone, moved events, past-cutoff malformed (l.90, l.98) | 2 |
| Loader: stage, integration, Parquet contract, FILES, ABORT_STATEMENT, per-attempt schema, query ID, counts, DuckDB types (l.95) | 3 |
| dbt models, macros, contracts, tests (fan-out, tenant, dropped rows) (l.96) | 4 |
| Gate blocking/warning, allow_empty, missing file; audit identities and RX chain (l.97-98) | 5 |
| Clock joins, cutoff, lateness (l.74); outputs, score, reason codes, DataFusion, semantic digest (l.100) | 1.2, 2, 6 |
| Golden week, U1-U4, totals 10/4/14, W2 variants (l.149-158) | 7 |
## Review notes (all resolved in the [decision log](README.md#decision-log))
1. **Rejected rows always block.** Spec l.97 blocks on "unknown/rejected selected events" while l.90 only requires counting them in categories. This doc blocks on any rejected event or rx row; an off-roster event holds the tenant/week. Confirm.
2. **Incident-code mapping of data hard errors.** The six spec codes have no "row contract" code; this doc maps file/row contract errors to `CONTRACT_HEADER` and overlap/duplicate/vocab to `DQ_RECONCILIATION`. Confirm or add a code.
3. **CRM wire shapes and rx wire aliases** (`crm_extract` field mapping, Alder `script_total`, Birch names) must come from 03 and 02; only `script_total -> rx_count` is spec-given.
4. **Manifest fields owned elsewhere**: this doc omits `release_id` (assigned in activation, would be circular) and any correction reason / release number; 05 must decide whether they live in `manifest.json` or only PG. I did not read the spec outside the assigned lines, so other manifest fields in spec sections 3-7 may be missing.
5. **Hold-path artifacts**: `reconciliation.json` and the DataFusion result for a held attempt are stored in `quality_result` (no object-store path in 01 section 9). 05 must confirm the column/shape.
