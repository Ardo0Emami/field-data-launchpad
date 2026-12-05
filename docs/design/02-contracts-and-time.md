# 02 — Contracts and time

Status: design, binding on 03/04/05. Inputs: [01-architecture](01-architecture.md) (modes, IDs, canonical JSON, exit codes) and spec §3. Code lives in `launchpad.config`, `launchpad.contracts` (Pydantic models + CSV rules, exported as JSON Schema into `contracts/`) and `launchpad.timebase` (pure functions). **None of this code reads the run mode**; time always comes from the injected `Clock`.

Conventions: incident codes are cataloged in 07 §4; detail codes in 04 §1.4. "Hard fail" = at normalization, a hold for that tenant/week.

## 1. Tenant config (`configs/{tenant}.yml`)

Loading: `yaml.safe_load` through a loader that **rejects duplicate keys**; then `TenantConfig.model_validate` with `extra="forbid"` on every nested model. Any unknown key is an error (Pydantic type `extra_forbidden`). The file stem must equal `tenant`.

Shared patterns (the "unsafe identifier rule" is: anything that must be an identifier and does not match its regex is rejected):
```text
TENANT_SLUG = ^[a-z][a-z0-9_]{1,31}$          # paths, SQL schemas, dbt vars, object keys
SAFE_ID     = ^[A-Za-z][A-Za-z0-9_]{0,63}$    # wire column names, namespaces, routes, additive columns
CODE        = ^[A-Z][A-Z0-9_]{0,31}$          # brand, territory, channel codes
SECRET_REF  = ^env:[A-Z][A-Z0-9_]{2,63}$
ORIGIN      = ^https?://[a-z0-9.-]+(:[0-9]{1,5})?$
```

| Field | Type | Req | Constraint |
|---|---|---|---|
| `schema_version` | int | yes | must be `1` |
| `config_version` | int | yes | ≥ 1; bumped on every change; it is part of the hash |
| `tenant` | str | yes | `TENANT_SLUG` |
| `timezone` | str | yes | IANA name that `zoneinfo.ZoneInfo` loads |
| `source.adapter` | enum | yes | `veeva_vql` \| `salesforce_soql` |
| `source.base_url` | str | yes | `http`/`https`, no userinfo/query/fragment/trailing `/`; its origin must be in `allowed_origins`; its path is the page-link scope (03 §3) |
| `source.allowed_origins` | list[str] | yes | 1..5 unique `ORIGIN` |
| `source.secret_ref` | str | yes | `SECRET_REF`. Value is resolved from the environment at call time and never stored, hashed or logged |
| `source.id_namespace` | str | yes | `SAFE_ID`, ≠ `rx`; namespace used in `identity.csv` for CRM `external_hcp_id` |
| `source.bootstrap_instant` | datetime | yes | UTC `…Z`; initial cursor upper (demo: `2026-10-01T00:00:00Z`) |
| `scope.brands` / `territories` / `channels` | list[str] | yes | 1..20 unique `CODE` each. Any file/event value outside the list is rejected (§2) |
| `files.delimiter` | enum | yes | `","` or `";"`; applies to all four CSVs |
| `files.row_cap` | int | no | 1..100000, default 100000; logical records per file (header excluded) |
| `files.aliases` | map | no | `logical_name -> {wire_name: canonical_name}`; keys ⊂ the four logical names; `wire_name` is `SAFE_ID`; `canonical_name` must be a canonical column of that file |
| `files.additive_columns` | map | no | `logical_name -> list[SAFE_ID]` of approved extra headers; default `{}` |
| `files.allow_empty` | bool | no | default `false`; signed fixture policy allowing a complete, legitimately empty scope to publish with `no_data` status (04 §5.1) |
| `delivery.cutoff_local_time` | "HH:MM" | no | default `06:00`; cutoff day is fixed: the Wednesday after the week (§4) |
| `delivery.due_local_time` | "HH:MM" | no | default `09:00`; must be later than the cutoff time |
| `alerts.route` | str | yes | `SAFE_ID`; routing key for the `AlertSink` |

Cross-field rules (all reported, not just the first): `base_url` origin ∈ `allowed_origins`; alias wire names unique **case-insensitively** within a file and not equal to any other canonical or additive name of that file (**duplicate alias**); one wire name per canonical column; additive names do not collide with canonical or wire names; `bootstrap_instant` has no non-UTC offset.

**Defaults are filled before hashing**, so omitting a default and writing it explicitly give the same hash. **Config hash**: `config_hash = sha256(canonical_json.dumps(cfg.model_dump(mode="json")))` (01 §8). Comments, key order and YAML style do not matter. The effective hash is pinned in every run (`run_key`); the plan also embeds the canonical config JSON so a replay never rereads the file (Open issue O2).

**Secret refs.** Config holds only `env:NAME`. Demo/test values start with `fixture-` (01 §4 guards). Prod values come from Secrets Manager into the environment. A config containing a value that looks like a secret cannot be detected; review and the `fixture-` guard are the controls.

**Additive-column policy.** Header set check per file: missing canonical (after alias mapping) → `CONTRACT_HEADER`; header not canonical, not alias, not in `additive_columns[file]` → `CONTRACT_HEADER`; header in `additive_columns` → accepted, **one** warning per file per package (`ADDITIVE_COLUMN` rule, incident/alert code `CONTRACT_ADDITIVE_COLUMN`, listing names, stored in `quality_result`), values dropped before canonical output.

**`allow_empty` fixture policy.** A header-only file (0 rows) is valid by itself (e.g. no eligibility data yet = all `UNKNOWN` = ineligible). A scope where everything is empty (no CRM records, no rx rows, empty roster) holds unless `files.allow_empty: true`, in which case it publishes with explicit `no_data` status (04 §5.1). A missing file is always a hold.

**Row cap.** `files.row_cap` and the fixed 10 MiB file limit are checked at intake (03 §1); over either → `PackageIntegrityError`. The normalizer re-checks the cap on the logical records it parses.

### 1.1 `configs/alder.yml`
```yaml
schema_version: 1
config_version: 1
tenant: alder
timezone: America/Toronto
source:
  adapter: veeva_vql
  base_url: http://mock-crm:8081/t/alder
  allowed_origins: ["http://mock-crm:8081"]
  secret_ref: env:ALDER_CRM_SECRET
  id_namespace: veeva
  bootstrap_instant: "2026-10-01T00:00:00Z"
scope:
  brands: [A, B]
  territories: [EAST, WEST]
  channels: [EMAIL, REP_CALL]
files:
  delimiter: ","
  row_cap: 100000
  aliases:
    rx_weekly: {provider_id: external_hcp_id, brand_id: brand, week: week_start, script_total: rx_count}
  additive_columns: {}
  allow_empty: false
delivery: {cutoff_local_time: "06:00", due_local_time: "09:00"}
alerts: {route: alder_ops}
```

### 1.2 `configs/birch.yml`
```yaml
schema_version: 1
config_version: 1
tenant: birch
timezone: America/Vancouver
source:
  adapter: salesforce_soql
  base_url: http://mock-crm:8081/t/birch
  allowed_origins: ["http://mock-crm:8081"]
  secret_ref: env:BIRCH_CRM_SECRET
  id_namespace: sfdc
  bootstrap_instant: "2026-10-01T00:00:00Z"
scope:
  brands: [A, B]
  territories: [EAST, WEST]
  channels: [EMAIL, REP_CALL]
files:
  delimiter: ";"
  row_cap: 100000
  aliases:
    rx_weekly: {hcp_ref: external_hcp_id, product: brand, period_start: week_start, total_rx: rx_count}
  additive_columns: {}
  allow_empty: false
delivery: {cutoff_local_time: "06:00", due_local_time: "09:00"}
alerts: {route: birch_ops}
```

A third tenant on an existing adapter = one YAML + fixtures + UAT record; no Python, DAG or dbt edit.

## 2. CSV contracts

Common rules (all four files; implemented once in `launchpad.contracts`, used by intake for row counting and by the normalizer for the rest):
- Strict UTF-8, **no BOM**, LF or CRLF, header row first, delimiter = `files.delimiter`, quote char `"` with `""` escape; quoted fields may contain delimiters/newlines. **Logical record** = one parsed CSV record after the header. Count after parsing, not by `\n`.
- Header: names matched case-sensitively after alias mapping; **column order is free**; duplicate header names are errors.
- Fields are not trimmed: leading/trailing whitespace in a non-string-free field is a type error. A "blank" field is `""`. Required fields must be non-blank.
- Types: `ID` = `^[A-Za-z0-9._-]{1,64}$`; `DATE` = `YYYY-MM-DD`; `TS` = RFC 3339 **with offset** (`Z` or `±hh:mm`), parsed to UTC at µs; `INT32` = `^(0|[1-9][0-9]{0,9})$` and ≤ 2147483647 (no sign, no decimal point, no thousands separators).
- `brand` ∈ `scope.brands`, `territory` ∈ `scope.territories`, `channel` ∈ `scope.channels`, else `VOCAB_UNKNOWN` (04).
- Intervals `[valid_from, valid_to)` are half-open; `valid_to` blank = open-ended; need `valid_from < valid_to`.
- Row-level code table (every violation reports file, 1-based record number, column; **never the cell value**, because values can be HCP-level):

| Violation | Detail code (04 §1.4) | Incident code |
|---|---|---|
| Missing/unknown/duplicate header; unapproved extra column; bad UTF-8/BOM; over limits | `HEADER_*`, `FILE_ENCODING`, `FILE_LIMIT` | `CONTRACT_HEADER` |
| Wrong field count, bad quoting, blank required, bad type/format/range, `valid_from >= valid_to` | `ROW_BLANK_REQUIRED`, `ROW_BAD_TYPE`, `ROW_BAD_INTERVAL` | `DQ_RECONCILIATION` |
| Value outside configured vocabulary | `VOCAB_UNKNOWN` | `DQ_RECONCILIATION` |
| Duplicate key, overlapping intervals, two external IDs → same canonical HCP/brand/week | `DUPLICATE_KEY`, `INTERVAL_OVERLAP`, `RX_CANONICAL_COLLISION` | `DQ_RECONCILIATION` |
| Approved additive column present | `ADDITIVE_COLUMN` (warning, not a hold) | `CONTRACT_ADDITIVE_COLUMN` (one alert) |

Rows over `row_cap` or files over 10 MiB are intake failures (03 §1).

| File | Columns (canonical) and types | Nullable | Grain / key | File-specific rules |
|---|---|---|---|---|
| `identity.csv` | `id_namespace` SAFE_ID, `external_hcp_id` ID, `hcp_id` ID, `valid_from` TS, `valid_to` TS | `valid_to` | one row per (`id_namespace`,`external_hcp_id`, interval) | `id_namespace` ∈ {`rx`, `source.id_namespace`} else `VOCAB_UNKNOWN`. Intervals of one alias must not overlap → `INTERVAL_OVERLAP`. Several aliases per `hcp_id` are fine. `hcp_id` is namespace-local; the warehouse qualifies it as `{tenant}:{hcp_id}` |
| `territory.csv` | `hcp_id` ID, `brand` CODE, `territory` CODE, `valid_from` TS, `valid_to` TS | `valid_to` | (`hcp_id`,`brand`) has at most one active row at any instant | Overlap of any two rows for one (`hcp_id`,`brand`) → `INTERVAL_OVERLAP` (this includes identical simultaneous assignments) |
| `eligibility.csv` | `hcp_id` ID, `brand` CODE, `channel` CODE, `status` {`ALLOW`,`DENY`,`UNKNOWN`}, `valid_from` TS, `valid_to` TS | `valid_to` | (`hcp_id`,`brand`,`channel`) at most one active state | Overlap → `INTERVAL_OVERLAP`. Missing state or `UNKNOWN` ⇒ ineligible for that channel; `DENY` on one channel never affects another |
| `rx_weekly.csv` | `external_hcp_id` ID, `brand` CODE, `week_start` DATE, `rx_count` INT32 | none | one row per (`external_hcp_id`,`brand`,`week_start`) | `week_start` must be a Monday; a row whose `week_start` differs from the manifest `week_start` is a rejected row `RX_WRONG_WEEK` (04), which holds (a package is one week's snapshot). Duplicate key → `DUPLICATE_KEY`. External ID is resolved in namespace `rx` (§5); two different external IDs resolving to the same canonical HCP/brand/week → `RX_CANONICAL_COLLISION`. An ID that does not resolve is **not** a contract violation (04 counts it as a rejected category) |

Wire columns for `rx_weekly` are per tenant (alder `provider_id,brand_id,week,script_total`; birch `hcp_ref;product;period_start;total_rx`) through `files.aliases`; the other three files use canonical names with the tenant delimiter.

## 3. Package manifest and revision chain

`manifest.json` (`PackageManifest`, `extra="forbid"`, ≤ 64 KiB):
```json
{"schema_version":1,"tenant":"alder","week_start":"2026-11-09","revision":1,
 "created_at":"2026-11-17T21:00:00.000000Z","replaces_package_id":null,"reason":null,
 "files":[{"logical_name":"identity","bytes":1234,"rows":40,"sha256":"<64 hex>"},
          {"logical_name":"territory",...},{"logical_name":"eligibility",...},{"logical_name":"rx_weekly",...}]}
```

| Field | Type | Constraint |
|---|---|---|
| `schema_version` | int | `1` |
| `tenant` | str | `TENANT_SLUG`, must equal the ingest target tenant |
| `week_start` | DATE | a Monday (the week's first local date in the tenant zone) |
| `revision` | int | ≥ 1 |
| `created_at` | str | UTC `YYYY-MM-DDTHH:MM:SS[.ffffff]Z`; **submitted** time, informational only, never used for cutoff |
| `replaces_package_id` | str\|null | revision 1: null/absent. Revision > 1: required, 64 lowercase hex |
| `reason` | str\|null | revision 1: null/absent. Revision > 1: required, 1..500 chars |
| `files` | list | **exactly four** entries, one per `logical_name` ∈ {`identity`,`territory`,`eligibility`,`rx_weekly`}; `bytes` 0..10485760, `rows` 0..`row_cap`, `sha256` 64 lowercase hex |

Files are the fixed names `identity.csv`, `territory.csv`, `eligibility.csv`, `rx_weekly.csv` next to `manifest.json`. No other entries, subdirectories, links or missing files.

`package_id = sha256(canonical_json.dumps(parsed_manifest_object))` (lowercase hex). The hash is over the object exactly as submitted (so `null` vs absent differ), after validation succeeded. The stored `manifest.json` is those canonical bytes. `arrival_at` (receipt) is stamped by the system `Clock` inside the intake transaction; `created_at` is stored separately.

Revision chain, per (tenant, `week_start`) with current head `H` (the highest accepted revision; a head that normalization later held is still the head). Decided under the scope lock (03 §1):

| # | Incoming package | Outcome |
|---|---|---|
| 1 | rev 1, no head | `accepted`; head = it |
| 2 | rev N, same `package_id` already stored | `noop_duplicate` (idempotent; no new arrival time) |
| 3 | rev N already stored with a different `package_id` | `rejected: PackageConflict` (same revision, different content) |
| 4 | rev 1, head exists, different `package_id` | case 3 |
| 5 | rev N>1, no head for the week | `rejected: PackageConflict` (no parent) |
| 6 | rev N>1, `N == H.revision+1`, `replaces_package_id == H.package_id` | `accepted`; head = it, even if `H` is held, past cutoff, or already released |
| 7 | rev N>1, `N != H.revision+1` (gap, or older number) | `rejected: PackageConflict` |
| 8 | rev N == H.revision+1 but `replaces_package_id` names an older package or an unknown id | `rejected: PackageConflict` (stale/unknown parent) |
| 9 | rev N>1 missing `reason` or `replaces_package_id`; rev 1 carrying either | `rejected: ManifestInvalid` |
| 10 | manifest tenant ≠ target tenant, `week_start` not a Monday, unknown key, ≠ 4 files, bad pattern | `rejected: ManifestInvalid` |
| 11 | actual bytes/sha256/rows differ from manifest, file or extra path missing/present, > 10 MiB, rows > `row_cap` | `rejected: PackageIntegrityError` |
| 12 | Valid manifest and checksums but wrong CSV header/values | `accepted` (becomes head); normalization holds it (`CONTRACT_HEADER` or `DQ_RECONCILIATION`, 04 §1.4) |
| 13 | New revision reusing identical file bytes of an earlier one | `accepted` (blobs deduplicated by sha) |
| 14 | Arrival after the week's cutoff | `accepted`, `arrival_at` recorded; a scheduled run ignores it (§4), a correction run with a new cutoff may use it |

A database unique constraint on (`tenant`,`week_start`,`revision`) backs cases 2–4 under races (on violation, re-evaluate once). Rejections write nothing to `input_package`; only raw blobs may remain.

**Selection by a scheduled run.** Highest `revision` with `arrival_at <= cutoff` (inclusive). Because intake enforces the chain, that package's ancestors are mutually chained. No such package → `MISSING_PACKAGE` hold.

## 4. Business clock (`launchpad.timebase`)

All functions are pure; `zoneinfo` + `datetime`. Persist UTC at µs. Business dates are tenant-local `date`s.
```python
def week_bounds(tz, week_start: date) -> tuple[datetime, datetime]:
    assert week_start.weekday() == 0
    s = local_midnight(tz, week_start)                  # naive local date -> tz-aware -> UTC
    e = local_midnight(tz, week_start + timedelta(days=7))   # compute the END DATE first, then convert
    return s.astimezone(UTC), e.astimezone(UTC)         # [start, end)
def cutoff(tz, week_start, cfg):  return at_local(tz, week_start + timedelta(days=9), cfg.cutoff_local_time)  # Wed
def due(tz, week_start, cfg):     return at_local(tz, week_start + timedelta(days=9), cfg.due_local_time)
def aggregate_time(end_utc):      return end_utc - timedelta(microseconds=1)
def lateness(published_at, due_utc): return max(timedelta(0), published_at - due_utc)
```

`at_local` builds the local wall time with `fold=0`, converts to UTC and converts back; if the round trip differs (gap/ambiguity) it raises `ConfigError` (cannot occur on Mon 00:00 or Wed 06:00/09:00 in the two demo zones; DST changes on Sundays). **Never add 7×24h to the start instant**: weeks are 167, 168 or 169 hours. Intervals are half-open `[start, end)`. Receipt/capture comparisons against a cutoff are inclusive (`<= cutoff`), matching the capture window `(lo, upper]`.

Exact instants. Rules come from the pinned `tzdata` package only (D18). DST 2026 starts Sun 2026-03-08 in both zones; Toronto falls back on Sun 2026-11-01, while British Columbia stays on UTC-7 permanently from 2026-03-08 (tzdata 2026.6), so Vancouver has no 169-hour week:

| Tenant | `week_start` | `start` (UTC) | `end` (UTC) | Hours | Cutoff (UTC) | Due (UTC) |
|---|---|---|---|---|---|---|
| alder | 2026-03-02 | 2026-03-02T05:00:00Z | 2026-03-09T04:00:00Z | **167** | 2026-03-11T10:00:00Z | 2026-03-11T13:00:00Z |
| alder | 2026-10-26 | 2026-10-26T04:00:00Z | 2026-11-02T05:00:00Z | **169** | 2026-11-04T11:00:00Z | 2026-11-04T14:00:00Z |
| alder | 2026-11-09 (W1) | 2026-11-09T05:00:00Z | 2026-11-16T05:00:00Z | 168 | 2026-11-18T11:00:00Z | 2026-11-18T14:00:00Z |
| birch | 2026-03-02 | 2026-03-02T08:00:00Z | 2026-03-09T07:00:00Z | **167** | 2026-03-11T13:00:00Z | 2026-03-11T16:00:00Z |
| birch | 2026-10-26 | 2026-10-26T07:00:00Z | 2026-11-02T07:00:00Z | 168 | 2026-11-04T13:00:00Z | 2026-11-04T16:00:00Z |
| birch | 2026-11-09 (W1) | 2026-11-09T07:00:00Z | 2026-11-16T07:00:00Z | 168 | 2026-11-18T13:00:00Z | 2026-11-18T16:00:00Z |

Report fields recorded per release: `week_start` (date), `week_start_utc`, `week_end_utc`, selected package `arrival_at`, capture cutoff (the run's cutoff and the reaching capture's `upper`), `published_at`, `lateness`. A scheduled run's cutoff is `cutoff()`. A correction supplies a new cutoff (≥ the original) plus a mandatory reason; both are pinned in `run_key`.

## 5. Bitemporal join rules

Four distinct times (never conflate them):

| Time | Column | Meaning |
|---|---|---|
| Occurrence | `event_at` | when the engagement happened; decides week membership |
| Source update | `source_updated_at` | version timestamp in the CRM; orders versions |
| Receipt | package `arrival_at`; capture `committed_at` | when Launchpad got the bytes |
| Capture cutoff | run `cutoff` (and capture `upper`) | the run's fixed "what was known" boundary |

Rules, in order, for run (tenant, `week_start`, `cutoff`):
1. **Visible versions**: from the pinned captures, versions with `source_updated_at <= cutoff` (03 §5 resolves duplicates/tombstones). Per event the visible winner is the latest `source_updated_at`; a tombstone winner suppresses the event.
2. **Week filter**: keep winners with `week_start_utc <= event_at < week_end_utc`.
3. **Event identity at occurrence time**: resolve (`source.id_namespace`, `external_hcp_id`) → `hcp_id` using the identity row where `valid_from <= event_at < valid_to` (or open). No row → rejected category (04).
4. **Weekly aggregate identity (rx)**, **territory** and **eligibility** are evaluated at `t_agg = week_end_utc - 1µs`.
5. The release's eligibility flag is an observation at `t_agg`; a live compliance check is required before any real action (spec).
6. Replay reuses the pinned package, capture list, cutoff and config hash; it never reads newer data.

Worked example: alder W1, `[2026-11-09T05:00:00Z, 2026-11-16T05:00:00Z)`, `t_agg = 2026-11-16T04:59:59.999999Z`, cutoff `2026-11-18T11:00:00Z`.

| Item | Facts | Result in this run |
|---|---|---|
| E1 | `event_at` 11-10T15:00Z, v1 updated 11-10T15:05Z; alias `veeva:X1→H1` valid from 2026-11-01 | counted for H1 |
| E2 | v1 `event_at` 11-11T16:00Z (upd 11-11T16:01Z); v2 updated 11-17T09:00Z moves `event_at` to 11-17T09:00Z | winner v2 (≤ cutoff) → outside W1, **not counted** (a replay with a cutoff before 11-17T09:00Z counts v1) |
| E3 | `event_at` 11-10T12:00Z, alias `veeva:X3→H3` valid from 11-12T05:00Z | no identity at occurrence → rejected, even though the alias is valid at `t_agg` |
| E4 | `event_at` 11-12T10:00Z, updated 11-18T12:00Z (after cutoff) | invisible now; a later run with a later cutoff sees it |
| H1 territory | EAST until 11-14T05:00Z, then WEST | WEST (value at `t_agg`) |
| H1 EMAIL eligibility | ALLOW until 11-15T05:00Z, then DENY | DENY at `t_agg` → ineligible, though E1 was earlier |
| Package rev 1 / rev 2 | `arrival_at` 11-17T21:05Z / 11-18T12:30Z | scheduled run uses rev 1; rev 2 needs a correction run with a new cutoff ≥ 11-18T12:30Z |
```mermaid
flowchart LR
    A["11-10T15:00Z<br/>E1 occurs"] --> B["11-12T05:00Z<br/>X3 alias valid_from"]
    B --> C["11-14T05:00Z<br/>H1 territory EAST to WEST"]
    C --> D["11-15T05:00Z<br/>H1 EMAIL ALLOW to DENY"]
    D --> E["11-16T04:59:59.999999Z<br/>t_agg: aggregates, territory, eligibility"]
    E --> F["11-16T05:00Z<br/>week_end (exclusive)"]
    F --> G["11-17T09:00Z<br/>E2 v2 updated"]
    G --> H["11-17T21:05Z<br/>package rev 1 received"]
    H --> I["11-18T11:00Z<br/>cutoff (Wed 06:00 EST)"]
    I --> J["11-18T12:00Z<br/>E4 updated, invisible"]
    J --> K["11-18T14:00Z<br/>due 09:00"]
```

## 6. Discovery and validation commands

`launchpad discover --package DIR [--delimiter ,|;] [--config PATH] [--format json|text]` works **before** a config exists (reads the manifest-free CSVs; with `--config` it also reports header mismatches against that config). It is bounded: reads at most 100,000 records per file, lists value counts only for columns with ≤ 20 distinct values (top 10, values cut at 40 chars), never lists high-cardinality values. Synthetic inputs only. JSON shape (exit 0):
```json
{"delimiter":";","files":[{"name":"rx_weekly.csv","bytes":812,"rows":24,"duplicate_rows":0,
  "headers":["hcp_ref","product","period_start","total_rx"],"missing_headers":[],"unknown_headers":[],
  "columns":[{"name":"product","observed_type":"string","nulls":0,"distinct":2,
              "distribution":[{"value":"A","count":12},{"value":"B","count":12}]},
             {"name":"total_rx","observed_type":"int","nulls":0,"distinct":9,"min":"0","max":"41"}]}],
 "warnings":["file territory.csv: header has unknown column 'region_note'"]}
```

`observed_type` ∈ `int|decimal|date|timestamp|bool|string|empty` (first type that fits every non-blank value); `min`/`max` only for numeric/date/timestamp; `duplicate_rows` = identical full records beyond the first; `missing_headers`/`unknown_headers` appear only with `--config`.

`launchpad validate-config PATH... [--format json|text]`: runs every rule of §1 plus timezone load and a `week_bounds`/`cutoff` smoke test on 2026-03-02 and 2026-10-26. Exit 0 if all valid, 2 otherwise. JSON:
```json
{"results":[{"path":"configs/alder.yml","valid":true,"tenant":"alder","config_hash":"<64 hex>","errors":[]},
            {"path":"configs/bad.yml","valid":false,"tenant":null,"config_hash":null,
             "errors":[{"loc":"files.aliases.rx_weekly","type":"duplicate_alias","msg":"alias 'Week' repeats 'week'"}]}]}
```

`type` is the Pydantic error type or one of `duplicate_alias`, `unsafe_identifier`, `origin_not_allowed`, `tz_unknown`, `duplicate_key`; these are CLI diagnostics, not incident codes.

## 7. Onboarding / UAT document template (outline only)

Documents are built later; the template has these sections, in order:
1. Header: tenant slug, source pattern (adapter), config version and `config_hash`, document date, status.
2. Parties and ownership: simulated customer owner, implementation engineer, support owner, downstream consumer.
3. Delivery window and source: timezone, week definition, cutoff, due time, DST note; adapter, allowed origins, secret reference name, bootstrap instant.
4. Identity and brand mapping: namespaces, alias table, brands/territories/channels, eligibility semantics.
5. File contract: wire columns, delimiter, aliases, additive columns, `allow_empty`, row cap.
6. Discovery results: `discover` summary per file, ambiguities found and their resolution.
7. Correction process: revision chain, who may submit, required reason, cutoff for corrections.
8. Historical load: bootstrap, backfill window, recapture procedure.
9. Failure handling matrix: failure/incident code → owner → first action → customer communication.
10. UAT cases: fixture list, expected values, result, evidence links.
11. Dry-run sign-off and go-live checklist (before scheduling a new tenant): `validate-config` clean, dry-run release matches expectations, alert route tested, signatures with names and dates.

## Spec traceability

| Spec requirement | Section |
|---|---|
| Strict tenant schema, fields list; reject unknown keys, duplicate aliases, unsafe identifiers | §1 |
| Hash canonical validated config; pin in run; secret references | §1 (hash, secrets), O2 |
| Third tenant with zero code; tenant table (tz, delimiter, wire columns) | §1.1, §1.2, §2, §7 |
| CSV contract: UTF-8, header, types, strict ints, 10 MiB/100k, quoting, additive columns + one warning | §1, §2 |
| Four file grains and validation | §2 table |
| Package manifest fields, package_id, arrival vs created_at, checksums, revisions, conflict, reused bytes | §3 |
| Business week, UTC, Wed 06:00 / 09:00, half-open, µs, lateness; four times; last visible version; occurrence-time identity; week_end − 1µs aggregates; replay | §5 |
| Discover, validate-config, UAT template | §6, §7 |

## Review notes (all resolved in the [decision log](README.md#decision-log))

- O1: (Resolved) no `CONTRACT_VALUE`/`CONTRACT_KEY` codes; row/key violations use 04 detail codes under `DQ_RECONCILIATION`; additive column alert is `CONTRACT_ADDITIVE_COLUMN`. Intake rejections are not holds (03 §7).
- O2: (Resolved) the pinned plan `fdl-landing/{tenant}/plans/{run_key}/plan.json` (04 §1.2) embeds the canonical config JSON.
- O3: `discover`/`validate-config` exit codes (0/2) are my choice; doc 09 to confirm.
- O4: (Resolved) rx rows must be for the package week; others are `RX_WRONG_WEEK` rejected rows and hold.
- O5: `base_url` `/t/{tenant}` and `mock-crm:8081` are assumed (03 O4).
