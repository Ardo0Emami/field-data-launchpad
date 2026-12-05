# 03 — Intake and capture

Status: design, binding on 04/05. Builds on [01](01-architecture.md) and [02](02-contracts-and-time.md). Modules: `launchpad.intake`, `launchpad.capture`, `launchpad.mock_crm`. DDL is doc 05's (§8 lists needs). Incident codes: 07 §4. Behavior is identical in demo/test/prod except where noted (01 §4).

## 1. Package ingestion

CLI: `launchpad ingest-package --tenant T --dir DROP`. `DROP` contains `manifest.json` + four CSVs (02 §3). Blobs are stored **before** verification so that a rejected package's bytes stay available for forensics; unreferenced blobs are allowed (spec).
```python
def ingest_package(tenant, drop, *, cfg, clock, store, repo) -> IngestResult:
    if set(list_dir(drop)) != {"manifest.json","identity.csv","territory.csv","eligibility.csv","rx_weekly.csv"}:
        raise PackageIntegrityError("file_set")
    raw = read_capped(drop/"manifest.json", 64*1024)
    obj = json.loads(raw)                                    # strict; duplicate keys rejected
    m = PackageManifest.model_validate(obj)                  # ManifestInvalid on any violation (02 §3)
    if m.tenant != tenant: raise ManifestInvalid("tenant")
    canon = canonical_json.dumps(obj).encode(); package_id = sha256_hex(canon)
    # 1. store content-addressed blobs (put_if_absent; on conflict read back + compare sha)
    actual = {}
    for e in m.files:
        data = read_capped(drop/f"{e.logical_name}.csv", 10*MiB + 1)   # >10 MiB -> PackageIntegrityError
        sha = sha256_hex(data); key = f"{tenant}/blobs/sha256/{sha[:2]}/{sha}"
        store.put_if_absent(key, data, sha)
        actual[e.logical_name] = (len(data), sha, count_logical_records(data, cfg.files.delimiter))
    # 2. verify declared == actual (bytes, sha256, rows) and rows <= cfg.files.row_cap
    for e in m.files:
        if (e.bytes, e.sha256, e.rows) != actual[e.logical_name] or e.rows > cfg.files.row_cap:
            raise PackageIntegrityError(e.logical_name)      # never leaks values
    store.put_if_absent(f"{tenant}/packages/{package_id}/manifest.json", canon, package_id_sha_of_canon)
    # 3. register under the scope lock (one short TX, no network inside)
    with repo.tx() as tx:
        tx.lock_scope(tenant, m.week_start)                  # SELECT ... FOR UPDATE on scope_control (insert if absent)
        head = tx.intake_head(tenant, m.week_start)
        decision = decide(m, package_id, head)               # table in 02 §3 (cases 1-8)
        if decision == "noop_duplicate": return IngestResult(package_id, "noop_duplicate")
        if decision != "accepted": raise PackageConflict(decision)
        arrival_at = clock.now()                             # stamped while the lock is held
        tx.insert_input_package(..., created_at=m.created_at, arrival_at=arrival_at)
        tx.set_intake_head(tenant, m.week_start, package_id, m.revision)
        tx.audit("package_accepted", package_id)
    return IngestResult(package_id, "accepted", arrival_at)
```

- `count_logical_records` uses the real CSV parser with the tenant delimiter (quoted newlines count once) and excludes the header. A header-only file is 0 rows. **It does not check header names**: wrong headers are received and held by normalization (`CONTRACT_HEADER`).
- `arrival_at` (system `Clock`, UTC µs) is the only time compared with a cutoff; `created_at` is the submitter's claim, stored and never trusted. Arrival order equals revision order because the scope lock serializes registration.
- The same `scope_control` row is locked by activation, so intake-head updates and activations never interleave.
- A `UNIQUE (tenant, week_start, revision)` violation caused by a race re-runs `decide` once, then maps to `noop_duplicate` or `PackageConflict`.
- Rejections (`ManifestInvalid`, `PackageIntegrityError`, `PackageConflict`) write no `input_package` row; they write one `audit_event` outside the failed transaction and exit 3. Operational errors (store/DB unavailable) exit 4 and are safe to retry because every write is idempotent.
```mermaid
sequenceDiagram
    autonumber
    participant Op as Operator CLI
    participant I as intake.ingest_package
    participant OS as Object store
    participant PG as PostgreSQL
    Op->>I: ingest-package tenant, drop dir
    I->>I: validate manifest, compute package_id
    I->>OS: put_if_absent four blobs (sha256)
    I->>I: verify bytes, sha256, rows, row cap
    I->>OS: put_if_absent packages/package_id/manifest.json
    I->>PG: BEGIN, lock scope_control row
    I->>PG: decide per revision table (02 §3); if accepted insert input_package(arrival_at), set head, audit, COMMIT (else ROLLBACK)
    I-->>Op: accepted, noop_duplicate, or rejected with class
```

## 2. Mock CRM protocol

`launchpad.mock_crm` is one read-only ASGI app serving all tenants under `/t/{tenant}/…` (`source.base_url` = `http://mock-crm:8081/t/{tenant}`). It holds an append-only **version log** per tenant from fixtures: each entry is a source row plus fixture-only fields `available_at` (when the version became visible in the source) and `seq` (fixture order). Timestamps on the wire: UTC `YYYY-MM-DDTHH:MM:SS.ffffffZ`.

Source row (identical field set in both styles, spec §4):
```json
{"event_id":"EV-000123","external_hcp_id":"X1","brand":"A","channel":"EMAIL","event_type":"ENGAGED",
 "event_at":"2026-11-10T15:00:00.000000Z","source_updated_at":"2026-11-10T15:05:00.000000Z","is_deleted":false}
```

A tombstone has the same `event_id` and `source_updated_at`, `is_deleted:true`, and the other fields may be `null`. `id_namespace` is not on the wire; it comes from `source.id_namespace`.

**Auth**: `Authorization` must equal the secret (Veeva-style raw value; Salesforce-style `Bearer <value>`), else `401`.

**Snapshot semantics (both).** A query has `updated_gt`, `updated_lte`, `as_of`. The mock returns every version `v` with `updated_gt < v.source_updated_at <= updated_lte` **and** `v.available_at <= as_of`, so the result is what the source knew at `as_of`, whenever the call is made. Normal captures send `as_of = updated_lte = upper`. A late-arriving version (`available_at > upper`) is absent now and appears in a later capture if its update time is within that capture's 48 h look-back. Order: `source_updated_at, event_id, seq` ascending (stable). Page size is the mock's `server_page_size` (fixture setting, e.g. 3); the client's `page_size` hint is only a maximum.

**Frozen page series.** The first request materializes the full ordered result, slices it into pages, and stores the series under an opaque token (`series` = base32, TTL 15 min wall time). Page links address the frozen series; versions appended or changed later never alter it. Repeated rows: the fixture flag `repeat_at_boundary` re-emits the last row of page *k* as the first row of page *k+1* (exact duplicate). Duplicates count toward the 100,000-record cap.

### 2.1 Veeva-style (`adapter: veeva_vql`)

Request (first page; POST is read-only in the mock):
```http
POST /t/alder/api/query
Authorization: fixture-alder-session
Content-Type: application/json

{"query":{"object":"engagement_event","updated_gt":"2026-09-30T23:59:59.999999Z",
          "updated_lte":"2026-11-18T11:00:00.000000Z","as_of":"2026-11-18T11:00:00.000000Z"},
 "page_size":100}
```

Response page 1 (200, `application/json`):
```json
{"responseStatus":"SUCCESS",
 "responseDetails":{"pagesize":3,"pageoffset":0,"size":3,"total":5,
                    "next_page":"/t/alder/api/pages/SERIES.1"},
 "data":[{"event_id":"EV-000001","...":"..."},{"...":"..."},{"...":"..."}]}
```

Page 2: `GET /t/alder/api/pages/SERIES.1` (relative link, same `Authorization`) returns the same envelope with `pageoffset:3`, `size:2`, and **no** `next_page` key on the last page. An empty result is `{"responseStatus":"SUCCESS","responseDetails":{"pagesize":3,"pageoffset":0,"size":0,"total":0},"data":[]}`. Required: `responseStatus=="SUCCESS"`, `data` list, `responseDetails` object, `next_page` string if present. Anything else is `SchemaError`.

### 2.2 Salesforce-style (`adapter: salesforce_soql`)
```http
GET /t/birch/services/data/query?updated_gt=2026-09-30T23:59:59.999999Z&updated_lte=2026-11-18T14:00:00.000000Z&as_of=2026-11-18T14:00:00.000000Z&page_size=100
Authorization: Bearer fixture-birch-token
```

Page 1 (200):
```json
{"totalSize":5,"done":false,"nextRecordsUrl":"/t/birch/services/data/pages/SERIES.1",
 "records":[{"attributes":{"type":"Engagement__c"},"event_id":"EV-000001","...":"..."}]}
```

Subsequent pages: `GET /t/birch/services/data/pages/SERIES.1`. Last page: `"done":true` and no `nextRecordsUrl`. Empty: `{"totalSize":0,"done":true,"records":[]}`. Required: `done` bool, `records` list, `nextRecordsUrl` string iff `done` is false; `attributes` is ignored. `done:false` without a link, or `done:true` with a link, is `SchemaError`.

### 2.3 Fault scripts (test mode only)

The `/_mock/faults` admin routes (`POST` loads, `DELETE` clears) and the `faults=` constructor argument of the in-process app exist only when `MOCK_CRM_ADMIN=1` (set by test wiring; never in demo/prod). Script:
```json
{"faults":[{"tenant":"alder","request":"page","page_index":1,"nth_call":1,"times":1,
            "do":{"type":"status","status":503,"headers":{"Retry-After":"2"}}}]}
```

`request` ∈ `first|page|any`; `page_index` optional (0 = first page); `nth_call` counts matching requests since load; `times` default 1. `do.type`:

| type | Effect | Exercises |
|---|---|---|
| `status` (`status`, `headers`) | return that status (429, 500, 502–504, 401, 403, 404, 410…) | retry classes, fail-fast |
| `delay` (`ms`) | hold the response | read timeout, stage deadline |
| `drop` / `truncate` | close mid-response / short body | transient connection/read error |
| `redirect` (`location`) | 302 to the given URL | redirect rejection |
| `link_loop` / `link_repeat` | next link is the current / an earlier link | loop, repeated token |
| `link_offorigin` (`url`) | next link to another origin/path scope | off-origin rejection |
| `bad_schema` | drop a required key / wrong type | `SchemaError` |
| `many_pages` (`n`) | endless series of `n` pages | 100-page cap |
| `expire_series` | `410` on page links | token expiry |

### 2.4 Mock vs real provider

| Aspect | Mock (this design) | Real Veeva Vault / Salesforce |
|---|---|---|
| Authentication | static fixture secret in `Authorization` | Vault session ID via login; Salesforce OAuth 2.0 access token with refresh |
| Query | structured JSON / query params (`updated_gt`, `updated_lte`, `as_of`) | Vault VQL string in `q`; Salesforce SOQL string in `q` |
| Paths | `/t/{tenant}/api/query`, `/pages/{series}.{n}` | versioned API paths (`/api/vNN.N/query`, `/services/data/vNN.N/query`), provider-defined next links |
| Errors | HTTP status codes only | Vault often returns HTTP 200 with `responseStatus: FAILURE`; Salesforce returns an error array body |
| Historical snapshot | **`as_of` is honored** (append-only version log) | Latest-state endpoint only: no true as-of. Needs CDC history, a capture before the deadline, or a documented limit on reconstruction |
| Deletes | tombstone row `is_deleted:true` | soft delete flags, separate deleted-records endpoints or `queryAll` |
| Ordering | stable `(source_updated_at, event_id, seq)` | not guaranteed without explicit ORDER BY and tie-break |
| Page tokens | frozen series, 15 min | provider cursors with provider lifetimes; may reflect live data |
| Limits/rate | none unless scripted | API quotas, 429/503, `Retry-After` |

Pagination semantics follow vendor docs T1–T2.

## 3. HTTP client (`launchpad.capture.http`)

Library: `httpx`, `follow_redirects=False` (O4). `Clock`, `Sleeper` and an injectable `random.Random` are used, so tests use `FakeSleeper`.

Constants (`launchpad.settings`, not tenant config): `CONNECT_TIMEOUT=5s`, `READ_TIMEOUT=20s`, `STAGE_DEADLINE=300s` (whole capture, including sleeps), `MAX_PAGES=100`, `MAX_RECORDS=100_000` (raw rows, duplicates included), `MAX_RETRIES=3` (additional attempts per request, so ≤ 4 tries), `MAX_BODY=8 MiB`, `BACKOFF_BASE=0.5s`, `BACKOFF_CAP=8s`, `RETRY_AFTER_CAP=30s`.
```python
def sleep_before_retry(attempt, retry_after):       # attempt = 1..3
    jitter = rng.uniform(0, min(BACKOFF_CAP, BACKOFF_BASE * 2**attempt))   # full jitter
    ra = parse_delta_seconds(retry_after)           # integer seconds only; HTTP-date or junk -> None
    wait = max(jitter, min(ra, RETRY_AFTER_CAP)) if ra is not None else jitter
    if clock.monotonic() + wait > deadline: raise DeadlineExceeded
    sleeper.sleep(wait)
```

| Condition | Error class | Retry | Notes |
|---|---|---|---|
| connect/read timeout, connection reset/drop, truncated body | `TransientError` | yes (≤3) | counts against stage deadline |
| 429, 502, 503, 504 | `TransientError` | yes (≤3), honor capped `Retry-After` | applies to the Veeva POST too: the mock operation is read-only |
| Retries exhausted | `TransientExhausted` | no | fails the capture |
| Stage deadline hit, or the next wait would pass it | `DeadlineExceeded` | no | |
| 401, 403 | `AuthError` | no | fail fast |
| 3xx (any) | `RedirectRejected` | no | never followed |
| Other 4xx (400, 404, 410…), 500, 501, 505+ | `UnsupportedResponse` | no | |
| 200 but not JSON / wrong content type / body > `MAX_BODY` / missing or mistyped required key (§2) | `SchemaError` | no | |
| Link not allowed (below) | `OffOriginLink` | no | |
| Link already seen in this capture, or link equals current page | `PaginationLoop` | no | |
| 101st page, or > `MAX_RECORDS` rows | `CapExceeded` | no | checked as pages arrive |

Link rule: accept a link only if it is relative (`/…`, not `//…`) or has the same scheme+host+port as `base_url`, has no userinfo, and its path starts with the path of `base_url` (e.g. `/t/alder/`). Resolve relative links against the origin of `base_url`. Keep a `seen` set of resolved links per capture.

Redaction: log only `tenant`, `capture_id`, `correlation_id`, `page_index`, HTTP status, error class, attempt, elapsed ms and `host`. Page links are logged as `sha256(link)[:8]`. Never log request/response bodies, headers, query strings, secrets or raw httpx exceptions (they embed URLs): `CaptureError` carries a `cause` string from a fixed enum and `__cause__` is dropped before logging (`launchpad.obs.redact`).

## 4. Cursor and capture commit protocol

Cursor: one row per (tenant, `source`) where `source = "crm"`; `upper` starts at `source.bootstrap_instant`. Window for a request with `requested_upper`: `lower_exclusive = max(prev_upper − 48 h, bootstrap − 1 µs)`, `upper_inclusive = requested_upper`, `as_of = requested_upper`. The first capture (`prev_upper = bootstrap`) therefore starts at `bootstrap − 1 µs`, so a version stamped exactly at the bootstrap instant is included. If `requested_upper <= prev_upper` the call is a no-op returning the latest committed capture (idempotent).
```python
def capture(tenant, requested_upper, *, cfg, clock, store, repo, client) -> CaptureResult:
    cap_id = ids.new("cap")
    with repo.tx() as tx:                                   # TX1: short, no network
        cur = tx.lock_cursor(tenant, "crm")                 # FOR UPDATE
        if cur.in_flight_id and cur.lease_until > clock.now(): raise CaptureBusy
        if requested_upper <= cur.upper: return CaptureResult(tx.latest_capture(...), "noop")
        prev = cur.upper
        tx.set_in_flight(cap_id, lease_until=clock.now() + STAGE_DEADLINE + 60s)
    try:
        lo = max(prev - 48h, cfg.source.bootstrap_instant - 1µs)
        pages = client.fetch_all(cfg, lo, requested_upper, as_of=requested_upper)   # network, no TX
        for p in pages: store.put_if_absent(blob_key(p.sha), p.bytes, p.sha); store.verify(...)  # raw bytes first
        manifest = CaptureManifest(capture_id=cap_id, tenant=tenant, adapter=cfg.source.adapter, kind="forward",
                                   lower_exclusive=lo, upper_inclusive=requested_upper, as_of=requested_upper,
                                   prev_upper=prev, pages=[...index,key,sha256,bytes,records...], record_count=n)
        store.put_if_absent(f"{tenant}/captures/{cap_id}/manifest.json", canon(manifest), sha); store.verify(...)
        with repo.tx() as tx:                               # TX2: commit
            ok = tx.cas_cursor(tenant, "crm", expect_upper=prev, new_upper=requested_upper)  # UPDATE ... WHERE upper = prev
            if not ok: raise CursorConflict                 # orphan blobs remain, cursor untouched
            tx.insert_source_capture(cap_id, manifest_key, manifest_sha256, lo, requested_upper, prev,
                                     committed_at=clock.now(), kind="forward")
            tx.clear_in_flight(cap_id); tx.audit("capture_committed", cap_id)
    except CaptureError:
        repo.clear_in_flight(cap_id)                        # best effort; the lease expiry is the backstop
        raise                                               # cursor unchanged
```
```mermaid
stateDiagram-v2
    [*] --> Idle
    Idle --> Fetching: "TX1: lock cursor, set in-flight and lease, compute window"
    Fetching --> Stored: "all pages and manifest stored and verified"
    Fetching --> Failed: "CaptureError"
    Stored --> Committing: "TX2 CAS on prior upper"
    Committing --> Committed: "cursor advanced, capture row inserted"
    Committing --> Failed: "CursorConflict (cursor unchanged)"
    Committed --> Idle: "in-flight cleared"
    Failed --> Idle: "cleared or lease expired, cursor unchanged"
```

Rules: one in-flight capture per tenant (lease + FOR UPDATE; a crashed worker's lease expires); network and object-store calls never run inside a PG transaction; a failed capture never writes `source_capture` nor moves the cursor; orphan blobs are legal. `FaultInjector` hit points (test only): `capture.after_pages_stored`, `capture.before_commit`.

**Pinning rule (authoritative text: 05 §4 step 2).** A run for cutoff `c` requires a committed forward capture with `upper_inclusive == c` exactly (a capture with a later upper has a later `as_of` and would leak post-cutoff knowledge). It pins, ordered by upper, all committed forward captures with `upper_inclusive <= c` (correction/backfill runs also pin signed-off recaptures) as ids in `run_key`. `capture_to(tenant, c)` is the delivery DAG's first task: no-op if that capture exists, capture if `cursor.upper < c`, otherwise nothing (the run then holds). The dispatcher dispatches a tenant's weeks in ascending order so the monotonic cursor reaches each scheduled cut in turn (05 §3). Versions with `source_updated_at > c` are then filtered out (02 §5). Later source arrivals in the overlap reach a later capture and enter only runs planned afterwards. Replay uses the pinned list and never fetches. No such capture → `CAPTURE_INCOMPLETE` hold.

**History size cap (explicit).** Normalization rebuilds from all pinned captures every attempt (deterministic, simple). Cap: sum of `record_count` over pinned captures ≤ `HISTORY_RECORD_CAP = 1_000_000` (setting), else hold `CAPTURE_INCOMPLETE` with `cause=history_cap`. Larger histories would need a checkpoint: persist a verified resolved-versions snapshot (Parquet) per capture boundary and start from the latest snapshot plus later captures; not built here.

## 5. Version dedup, divergence and tombstones

The algorithm is owned by [04](04-normalize-model-reconcile.md) §2 (malformed / identical copies / conflicting / distinct versions, then winner, tombstone and week filter). Capture-specific rules:
- Version key `(tenant, source, event_id, source_updated_at)`. Identical copies (same key and normalized payload) are counted and collapsed. Same key with a different payload is classified `conflicting_records` and holds the scope (`VERSION_CONFLICT` rule, `DQ_RECONCILIATION`); it is counted, not raised, so the audit identities still balance.
- The normalized payload of a tombstone is `{is_deleted: true}` only (other fields are optional on deletes).
- Winner = highest `source_updated_at` among versions visible at the cutoff. A tombstone winner suppresses the event; an older live version never reappears while a newer tombstone is visible.
- A newer version may carry a different `event_at`, so the event may move to another week (02 §5 E2). A replay of the old capture set yields the old version.
- Capture validates structure/types only (§2). Unaccepted `event_type` (not `ENGAGED`/`SENT`), out-of-scope brand/channel, unresolved identity and missing roster assignment are counted in rejected categories by 04.
- Recapture rows (below) supersede normal-capture rows with the same key only inside the recapture window; divergence is then not raised for those keys (it is shown in the sign-off diff instead).

## 6. Historical recapture

Needed when a source backdates a version beyond the 48 h look-back (it would never be caught by forward captures). It is scoped, reviewed and appended; it never touches the forward cursor.

1. **Request**: `launchpad capture recapture --tenant T --from LO --to HI --reason TEXT` with `bootstrap − 1µs <= LO < HI <= cursor.upper`. `as_of` defaults to now; the window is subject to the same page/record caps.
2. **Dry-run** (default; only an audit event in PG): fetch with the same client, store blobs and a manifest `kind:"recapture"`, `status:"proposed"`, then diff against versions in committed captures within `(LO, HI]`. Output (JSON, counts and key hashes only, never HCP labels): `{"capture_id","added":n,"removed":n,"changed":n,"tombstones_added":n,"affected_weeks":[…],"diff_sha256":"…","samples":[{"key_sha":"…","kind":"added"}]}`.
3. **Sign-off**: `launchpad capture recapture --commit CAPTURE_ID --diff-sha256 H --signed-by NAME` (and `--accept-changed` when `changed > 0`, since it overrides existing versions). The command re-reads the proposed manifest, re-verifies every blob sha, **recomputes the diff** and refuses if its digest differs from `H` (approval is bound to content).
4. **Commit** (one TX): insert `source_capture(kind='recapture', lower, upper, committed_at, signed_by, reason, diff_sha256)`; assert `source_cursor.upper` is unchanged (the TX does not update it); audit. Never `UPDATE` an earlier capture.
5. **Use**: only new plans (a correction run for each `affected_weeks` entry, with reason) pin it (§4). Old plans and replays keep their pinned lists, so history is not rewritten.

Guarantee: forward capture covers bootstrap onward with a 48 h overlap; older backdates only via signed recapture.

## 7. Error classes to incident codes

| Class | Raised by | Incident / outcome | Exit |
|---|---|---|---|
| `ManifestInvalid`, `PackageIntegrityError`, `PackageConflict` | intake | no hold; package refused; `audit_event` (alert policy O3) | 3 |
| (no package with `arrival_at <= cutoff`, or none at all) | planning | hold `MISSING_PACKAGE` | 3 |
| Wrong header / values / duplicates in a received package | normalization (02 §2, 04 §1.4) | hold `CONTRACT_HEADER` or `DQ_RECONCILIATION` | 3 |
| `TransientExhausted`, `DeadlineExceeded` | capture | cursor unchanged; if the run lacks a capture reaching its cutoff: hold `CAPTURE_INCOMPLETE` (cause = class) | 4 |
| `AuthError`, `SchemaError`, `UnsupportedResponse`, `RedirectRejected`, `OffOriginLink`, `PaginationLoop`, `CapExceeded` | capture | same, deterministic | 3 |
| `CaptureBusy`, `CursorConflict` | capture | no hold; retry later | 4 |
| Divergent copies of one version | normalization | hold `DQ_RECONCILIATION` (`VERSION_CONFLICT`) | 3 |
| History over cap | planning | hold `CAPTURE_INCOMPLETE` (`cause=history_cap`) | 3 |
| Store/DB unavailable | any | operational, retry | 4 |

## 8. Data needed from control plane (implemented by the DDL in 05 §1; column names there are authoritative)

| Entity | Columns / constraints needed |
|---|---|
| `input_package` | `tenant`, `package_id` (hex64), `week_start` (date), `revision` (int), `created_at_submitted` (timestamptz, submitted), `arrival_at` (timestamptz µs, system), `replaces_package_id` (null), `reason` (null), `manifest_ref`, `files` (jsonb: four `{name,bytes,rows,sha256}`); UNIQUE (`tenant`,`package_id`); UNIQUE (`tenant`,`week_start`,`revision`) |
| `scope_control` (per tenant/week) | row lockable `FOR UPDATE`; `intake_head_package_id`, `intake_head_revision` |
| `audit_event` kinds | `package_accepted/rejected`, `capture_committed`, `recapture_proposed/committed` (actor, reason, ids; no payloads) |
| `source_cursor` (tenant, source) | `upper` (timestamptz µs), `bootstrap_instant`, `in_flight_capture_id` (null), `lease_until` (null) |
| `source_capture` | `capture_id`, `tenant`, `source`, `kind` (`forward`\|`recapture`), `lower_exclusive`, `upper_inclusive`, `prev_upper` (null for recapture), `as_of`, `manifest_key`, `manifest_sha256`, `record_count`, `page_count`, `committed_at`, `signed_by` (null), `reason` (null), `diff_sha256` (null); append-only; UNIQUE (`tenant`,`source`,`upper_inclusive`) for `forward` |
| Atomic ops | CAS `UPDATE … WHERE upper = :prev` (rowcount); capture insert + cursor update in one TX; recapture insert with cursor-unchanged assert |

## Spec traceability

| Spec requirement | Section |
|---|---|
| Validate content length, checksum, row count; store raw bytes content-addressed; historical files never overwritten | §1 |
| Arrival timestamp separate from submitted creation time; head updated under activation's scope lock; uniqueness per revision; same revision different content = conflict; reused bytes allowed | §1 (+02 §3) |
| Veeva-style POST `data` + `responseDetails.next_page`; Salesforce-style GET `records`,`done`,`nextRecordsUrl`; relative GET links; ≥ 2 pages; repeated rows | §2.1, §2.2, §2 |
| Snapshot as of upper bound even when run later; stable ordering; frozen page series | §2 |
| Mock vs real distinction; mutable-latest-state limits; row fields, tombstones | §2.4, §2, §5 |
| HTTP deadlines, caps, retries, fail-fast; loop/off-origin/redirect rejection; redaction | §3 |
| Cursor from bootstrap; window `(prev−48h, upper]`; bootstrap clamp; CAS; one in-flight; network outside TX; failures leave cursor unchanged; orphan blobs | §4 |
| Committed captures only; run needs capture reaching cutoff; pinned list; size cap, checkpointing | §4 |
| Version dedup, divergence, latest-wins, tombstones, rejected categories, week moves; backdate > 48 h recapture | §5, §6 |

## Review notes (all resolved in the [decision log](README.md#decision-log))

- O1: (Resolved) no new codes: divergence is `VERSION_CONFLICT` under `DQ_RECONCILIATION` (04); history cap is `CAPTURE_INCOMPLETE` with `cause=history_cap`; 07 allows the `cause` log field.
- O2: (also: intake rejections are audit-only, no alert) pinning rule (§4) and recapture-supersedes-normal-rows rule (§5/§6) are my interpretation of spec §4; doc 05 and the spec owner should confirm, particularly whether a recapture that changes an existing version should hold instead.
- O3: defaults not in spec: `HISTORY_RECORD_CAP` 1,000,000, `STAGE_DEADLINE` 300 s, `RETRY_AFTER_CAP` 30 s, lease margin 60 s, series TTL 15 min.
- O4: mock path `/t/{tenant}`, host `mock-crm:8081` and `httpx` are assumptions (01 fixes neither); doc 09 to confirm.
