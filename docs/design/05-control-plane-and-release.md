# 05 - Control plane, scheduling and release atomicity
Status: implementation-ready design. Binding inputs: [01-architecture](01-architecture.md) (modes, IDs, roles, invariants) and spec §5 (A06-A08). Topics owned elsewhere: contracts and time in [02](02-contracts-and-time.md), intake and capture in [03](03-intake-and-capture.md), normalize/dbt/gates/outputs in [04](04-normalize-model-reconcile.md), API in [06](06-serving.md). Python lives in `launchpad.control` (repositories, activation), `launchpad.scheduler` (pure dispatcher), `launchpad.pipeline` (stage handlers). DAG files are thin wrappers (01 §11).

## 1. PostgreSQL schema (one migration set `db/migrations/V001__control_plane.sql`, PG16, run by `lp_migrator`)
Conventions: schema `lp` (roles get `ALTER ROLE ... SET search_path = lp`). Every customer-scoped table has `tenant` as first PK/FK/unique column. Timestamps are `timestamptz` (µs). IDs are prefixed UUIDv7 base32 (01 §8) enforced by domains. No `now()` default anywhere: the application passes `clock.now()` so demo and test clocks stay authoritative.
```sql
CREATE SCHEMA lp; SET search_path = lp;
DO $$ DECLARE p text; BEGIN FOREACH p IN ARRAY ARRAY['wrk','run','att','cap','rel','op'] LOOP   -- op_ = one CLI/DAG invocation (parent operation)
  EXECUTE format('CREATE DOMAIN %I_id AS text CHECK (VALUE ~ %L)', p, '^'||p||'_[a-z2-7]{26}$'); END LOOP; END $$;
CREATE DOMAIN sha256_hex AS text CHECK (VALUE ~ '^[0-9a-f]{64}$');
CREATE DOMAIN incident_code AS text CHECK (VALUE IN ('MISSING_PACKAGE','CONTRACT_HEADER','CAPTURE_INCOMPLETE', 'DQ_RECONCILIATION','STALE_CANDIDATE','PUBLISH_DEPENDENCY','CHECKSUM_MISMATCH','IDENTITY_UNMATCHED'));   -- hold codes only (07 §4); operational codes go in error_code
CREATE TABLE tenant ( tenant text PRIMARY KEY CHECK (tenant ~ '^[a-z][a-z0-9_]{1,31}$'),
  timezone text NOT NULL, first_week_start date NOT NULL CHECK (extract(isodow FROM first_week_start) = 1),
  config_hash sha256_hex NOT NULL, config_ref text NOT NULL, created_at timestamptz NOT NULL);
-- One row per tenant/week: lock target for intake head AND activation. Cutoff/due are stored once, never recomputed.
CREATE TABLE scope_control ( tenant text NOT NULL REFERENCES tenant, week_start date NOT NULL CHECK (extract(isodow FROM week_start) = 1),
  scheduled_cutoff_utc timestamptz NOT NULL, due_at_utc timestamptz NOT NULL CHECK (due_at_utc > scheduled_cutoff_utc),
  intake_head_revision int, intake_head_package_id sha256_hex, created_at timestamptz NOT NULL, updated_at timestamptz NOT NULL, PRIMARY KEY (tenant, week_start),
  CHECK ((intake_head_revision IS NULL) = (intake_head_package_id IS NULL)));
CREATE TABLE input_package ( tenant text NOT NULL, week_start date NOT NULL, revision int NOT NULL CHECK (revision >= 1),
  package_id sha256_hex NOT NULL, replaces_package_id sha256_hex, reason text,
  manifest_ref text NOT NULL, files jsonb NOT NULL, created_at_submitted timestamptz NOT NULL, arrival_at timestamptz NOT NULL, PRIMARY KEY (tenant, package_id),
  UNIQUE (tenant, week_start, revision),                       -- spec: monotonic revision uniqueness
  UNIQUE (tenant, week_start, revision, package_id), FOREIGN KEY (tenant, week_start) REFERENCES scope_control,
  FOREIGN KEY (tenant, replaces_package_id) REFERENCES input_package (tenant, package_id), CHECK (revision = 1 OR (replaces_package_id IS NOT NULL AND reason IS NOT NULL)));
ALTER TABLE scope_control ADD FOREIGN KEY (tenant, week_start, intake_head_revision, intake_head_package_id)
  REFERENCES input_package (tenant, week_start, revision, package_id) DEFERRABLE INITIALLY DEFERRED;
-- intake head is monotonic (03 writes it under the scope lock):
CREATE FUNCTION head_monotonic() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN IF NEW.scheduled_cutoff_utc <> OLD.scheduled_cutoff_utc OR NEW.due_at_utc <> OLD.due_at_utc
     OR NEW.intake_head_revision < OLD.intake_head_revision THEN RAISE EXCEPTION 'scope_control immutable/monotonic'; END IF;
  RETURN NEW; END $$;
CREATE TRIGGER scope_guard BEFORE UPDATE ON scope_control FOR EACH ROW EXECUTE FUNCTION head_monotonic();
CREATE TABLE source_capture (                                  -- only COMMITTED captures are ever inserted (03 §4, §6)
  tenant text NOT NULL REFERENCES tenant, capture_id cap_id NOT NULL, source text NOT NULL, kind text NOT NULL DEFAULT 'forward' CHECK (kind IN ('forward','recapture')),
  lower_exclusive timestamptz NOT NULL, upper_inclusive timestamptz NOT NULL CHECK (upper_inclusive > lower_exclusive), as_of timestamptz NOT NULL,
  prev_upper timestamptz,                                         -- forward only
  manifest_ref text NOT NULL, manifest_sha256 sha256_hex NOT NULL, page_count int NOT NULL CHECK (page_count >= 0), record_count int NOT NULL CHECK (record_count >= 0),
  committed_at timestamptz NOT NULL, signed_by text, reason text, diff_sha256 sha256_hex,   -- recapture sign-off
  PRIMARY KEY (tenant, capture_id),
  CHECK ((kind = 'forward') = (prev_upper IS NOT NULL)), CHECK (kind = 'forward' OR (signed_by IS NOT NULL AND reason IS NOT NULL AND diff_sha256 IS NOT NULL)));
CREATE UNIQUE INDEX capture_forward_upper ON source_capture (tenant, source, upper_inclusive) WHERE kind = 'forward';
CREATE TABLE source_cursor (                                   -- CAS on prior upper in the capture-commit txn (03 §4)
  tenant text NOT NULL REFERENCES tenant, source text NOT NULL, upper timestamptz NOT NULL, bootstrap_instant timestamptz NOT NULL,
  last_capture_id cap_id,                                         -- NULL until the first commit (upper = bootstrap)
  in_flight_capture_id cap_id, lease_until timestamptz, updated_at timestamptz NOT NULL,
  PRIMARY KEY (tenant, source), FOREIGN KEY (tenant, last_capture_id) REFERENCES source_capture (tenant, capture_id),
  CHECK ((in_flight_capture_id IS NULL) = (lease_until IS NULL)));
CREATE TABLE delivery_work ( tenant text NOT NULL REFERENCES tenant, work_id wrk_id NOT NULL, week_start date NOT NULL,
  trigger_type text NOT NULL CHECK (trigger_type IN ('scheduled','correction')),
  trigger_key text NOT NULL,                                   -- 'scheduled' | 'correction:'||left(run_key,16)
  cutoff_utc timestamptz NOT NULL, due_at_utc timestamptz,     -- due only for scheduled
  state text NOT NULL CHECK (state IN ('pending','dispatched','running','published','held','failed')),
  sla_status text NOT NULL CHECK (sla_status IN ('n/a','pending','on_time','late','missed','resolved_late')),
  hold_code incident_code, runbook_url text, dispatch_attempts int NOT NULL DEFAULT 0, dispatched_late boolean NOT NULL DEFAULT false,
  correlation_id text NOT NULL CHECK (correlation_id ~ '^cor_[a-z2-7]{26}$'),   -- minted with the work row, copied to run/attempt/audit/alerts (07 §3.3)
  airflow_dag_id text NOT NULL DEFAULT 'delivery', airflow_run_id text NOT NULL,
  dispatched_at timestamptz, acked_at timestamptz, published_release_id rel_id, published_at timestamptz,
  resolved_by_work_id wrk_id, mode text NOT NULL CHECK (mode IN ('demo','test','prod')), parent_operation_id op_id,
  created_at timestamptz NOT NULL, updated_at timestamptz NOT NULL, PRIMARY KEY (tenant, work_id), UNIQUE (tenant, week_start, trigger_key), UNIQUE (airflow_run_id),
  FOREIGN KEY (tenant, week_start) REFERENCES scope_control, CHECK ((trigger_type = 'scheduled') = (trigger_key = 'scheduled')),
  CHECK ((trigger_type = 'scheduled') = (sla_status <> 'n/a' AND due_at_utc IS NOT NULL)), CHECK (state <> 'published' OR published_release_id IS NOT NULL),
  CHECK (state <> 'held' OR hold_code IS NOT NULL));
CREATE TABLE run ( tenant text NOT NULL REFERENCES tenant, run_id run_id NOT NULL, work_id wrk_id, week_start date NOT NULL,
  kind text NOT NULL CHECK (kind IN ('scheduled','correction','backfill','replay')),
  run_key sha256_hex NOT NULL, plan jsonb NOT NULL, plan_sha256 sha256_hex NOT NULL,   -- pinned plan, immutable
  package_id sha256_hex NOT NULL, package_revision int NOT NULL, capture_ids text[] NOT NULL,   -- ordered; run_key hashes the sorted set
  cutoff_utc timestamptz NOT NULL, cutoff_reason text, config_hash sha256_hex NOT NULL, build_id text NOT NULL, mode text NOT NULL CHECK (mode IN ('demo','test','prod')),
  base_generation bigint NOT NULL CHECK (base_generation >= 0),  -- pointer generation observed at pin = expected_generation for publish/correct
  parent_run_id run_id, parent_release_id rel_id, parent_operation_id op_id NOT NULL, requested_by text NOT NULL, correlation_id text NOT NULL,
  state text NOT NULL CHECK (state IN ('planned','running','candidate_ready','published','held','failed','stale')),
  hold_code incident_code, error_class text CHECK (error_class IN ('hold','operational','stale')), error_code text,
  runbook_url text, error_detail jsonb, report jsonb,            -- report: dry-run diff, replay digest match, refusal reason
  created_at timestamptz NOT NULL, started_at timestamptz, ended_at timestamptz, PRIMARY KEY (tenant, run_id), UNIQUE (tenant, run_id, week_start),
  FOREIGN KEY (tenant, work_id) REFERENCES delivery_work, FOREIGN KEY (tenant, parent_run_id) REFERENCES run,
  FOREIGN KEY (tenant, package_id) REFERENCES input_package (tenant, package_id), CHECK (kind NOT IN ('correction','backfill') OR cutoff_reason IS NOT NULL),
  CHECK (state <> 'held' OR hold_code IS NOT NULL));
-- One run per plan for non-replay kinds: concurrent identical invocations converge (get-or-create). Replays may repeat.
CREATE UNIQUE INDEX run_plan_once ON run (tenant, run_key) WHERE kind <> 'replay';
CREATE TABLE attempt ( tenant text NOT NULL, attempt_id att_id NOT NULL, run_id run_id NOT NULL, attempt_no int NOT NULL CHECK (attempt_no >= 1),
  state text NOT NULL CHECK (state IN ('running','succeeded','held','failed')),
  warehouse_namespace text NOT NULL, normalized_prefix text NOT NULL, release_prefix text NOT NULL,   -- attempt-scoped (01 §9)
  manifest_ref text, manifest_sha256 sha256_hex, artifacts_verified_at timestamptz,
  error_class text CHECK (error_class IN ('hold','operational','stale')), error_code text, runbook_url text, error_detail jsonb,
  transient_retries int NOT NULL DEFAULT 0, build_id text NOT NULL, stage_timings jsonb NOT NULL DEFAULT '{}',
  heartbeat_at timestamptz, started_at timestamptz NOT NULL, ended_at timestamptz, PRIMARY KEY (tenant, attempt_id), UNIQUE (tenant, run_id, attempt_no),
  FOREIGN KEY (tenant, run_id) REFERENCES run, CHECK (state <> 'succeeded' OR (artifacts_verified_at IS NOT NULL AND manifest_sha256 IS NOT NULL)));
CREATE TABLE quality_result ( tenant text NOT NULL, attempt_id att_id NOT NULL, outcome text NOT NULL CHECK (outcome IN ('pass','warn','no_data','hold')),
  hold_code incident_code, warning_codes text[] NOT NULL DEFAULT '{}', check_summary jsonb NOT NULL,
  reconciliation_ref text, reconciliation_sha256 sha256_hex, created_at timestamptz NOT NULL,
  PRIMARY KEY (tenant, attempt_id), FOREIGN KEY (tenant, attempt_id) REFERENCES attempt, CHECK ((outcome = 'hold') = (hold_code IS NOT NULL)));
CREATE TABLE release ( tenant text NOT NULL, release_id rel_id NOT NULL, week_start date NOT NULL, run_id run_id NOT NULL, attempt_id att_id NOT NULL,
  run_key sha256_hex NOT NULL, package_id sha256_hex NOT NULL, package_revision int NOT NULL, capture_ids text[] NOT NULL,
  cutoff_utc timestamptz NOT NULL, config_hash sha256_hex NOT NULL, build_id text NOT NULL, mode text NOT NULL,
  manifest_ref text NOT NULL, manifest_sha256 sha256_hex NOT NULL, semantic_digest sha256_hex NOT NULL,
  row_count int NOT NULL CHECK (row_count >= 0), dq_outcome text NOT NULL CHECK (dq_outcome IN ('pass','warn','no_data')),
  warning_codes text[] NOT NULL DEFAULT '{}', published_at timestamptz NOT NULL,
  lateness_seconds int CHECK (lateness_seconds >= 0),            -- vs stored due_at for scheduled-work releases, else NULL
  created_by_operation_id op_id NOT NULL, parent_release_id rel_id, PRIMARY KEY (tenant, release_id), UNIQUE (tenant, week_start, release_id),
  UNIQUE (tenant, run_key),                                      -- insert-or-verify target; a plan yields one release
  FOREIGN KEY (tenant, run_id, week_start) REFERENCES run (tenant, run_id, week_start), FOREIGN KEY (tenant, attempt_id) REFERENCES attempt);
CREATE INDEX release_week ON release (tenant, week_start, published_at);
ALTER TABLE delivery_work ADD FOREIGN KEY (tenant, published_release_id) REFERENCES release DEFERRABLE INITIALLY DEFERRED;
CREATE TABLE active_release ( tenant text NOT NULL, week_start date NOT NULL, release_id rel_id NOT NULL,
  generation bigint NOT NULL CHECK (generation >= 1),            -- absent row == generation 0
  previous_release_id rel_id, activated_at timestamptz NOT NULL, activated_by_operation_id op_id NOT NULL,
  PRIMARY KEY (tenant, week_start), FOREIGN KEY (tenant, week_start) REFERENCES scope_control,
  FOREIGN KEY (tenant, week_start, release_id) REFERENCES release (tenant, week_start, release_id));
CREATE FUNCTION gen_plus_one() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN
  IF NEW.generation <> OLD.generation + 1 THEN RAISE EXCEPTION 'generation must advance by exactly 1'; END IF; RETURN NEW; END $$;
CREATE TRIGGER gen_guard BEFORE UPDATE ON active_release FOR EACH ROW EXECUTE FUNCTION gen_plus_one();
CREATE TABLE serving_hcp_weekly (                                -- columns = mart fields (spec §4 "Output and score")
  tenant text NOT NULL, release_id rel_id NOT NULL, week_start date NOT NULL, brand text NOT NULL, hcp_id text NOT NULL,
  territory text NOT NULL, engagement_count int NOT NULL CHECK (engagement_count >= 0),
  rx_count int CHECK (rx_count >= 0),                            -- NULL = missing (RX_MISSING), 0 = provided zero
  allowed_channels text[] NOT NULL, eligible_channel_count int NOT NULL CHECK (eligible_channel_count >= 0),
  score int CHECK (score >= 0), reason_codes text[] NOT NULL, channel_status text[] NOT NULL,   -- 'CHANNEL:STATUS' per configured channel (04 §6.1)
  evidence_refs text[] NOT NULL,                                 -- internal; operator-only in 06
  PRIMARY KEY (tenant, release_id, brand, hcp_id), FOREIGN KEY (tenant, week_start, release_id) REFERENCES release (tenant, week_start, release_id),
  CHECK ((score IS NULL) = (cardinality(allowed_channels) = 0)));  -- no allowed channel => NULL score
-- API keyset (brand, territory, score DESC NULLS LAST, hcp_id), always scoped by tenant + pinned release:
CREATE INDEX serving_keyset ON serving_hcp_weekly (tenant, release_id, brand, territory, score DESC NULLS LAST, hcp_id);
CREATE TABLE idempotency_record (                                -- activation idempotency (separate from run_key)
  tenant text NOT NULL, idem_key sha256_hex NOT NULL,            -- = activation_key (01 §8)
  operation text NOT NULL CHECK (operation IN ('publish','correct','promote','rollback')),
  run_key sha256_hex NOT NULL, run_id run_id, week_start date NOT NULL,   -- rollback: run_key of target release, run_id NULL
  expected_generation bigint NOT NULL, target_release rel_id,    -- target_release only for rollback (NULL in the key otherwise)
  attempt_id att_id, artifact_refs jsonb NOT NULL,               -- retries reuse these paths
  state text NOT NULL CHECK (state IN ('pending','committed')), result_release_id rel_id, result_generation bigint,
  operation_id op_id NOT NULL, started_at timestamptz NOT NULL, completed_at timestamptz, PRIMARY KEY (tenant, idem_key), FOREIGN KEY (tenant, run_id) REFERENCES run,
  CHECK ((state = 'committed') = (result_release_id IS NOT NULL AND result_generation IS NOT NULL)));
CREATE TABLE audit_event (                                       -- append-only
  audit_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY, at timestamptz NOT NULL, tenant text NOT NULL, week_start date,
  event_type text NOT NULL CHECK (event_type IN ('intake_head','dispatch','hold','sla_transition','publish','correct','replay', 'backfill','promote','rollback','refused')),
  operation_id op_id NOT NULL, actor text NOT NULL, reason text, run_id run_id, attempt_id att_id,
  from_release_id rel_id, to_release_id rel_id, from_generation bigint, to_generation bigint, idem_key sha256_hex,
  code text, correlation_id text NOT NULL, detail jsonb NOT NULL DEFAULT '{}');
CREATE TABLE alert_dedup (                                       -- reason = hold code, CONTRACT_ADDITIVE_COLUMN or alert reason (07 §4)
  tenant text NOT NULL, week_start date NOT NULL DEFAULT '1970-01-05',   -- sentinel Monday for tenant-level alerts (no week)
  reason text NOT NULL, first_seen_at timestamptz NOT NULL, last_seen_at timestamptz NOT NULL, occurrences int NOT NULL DEFAULT 1,
  emitted_at timestamptz, correlation_id text, PRIMARY KEY (tenant, week_start, reason));
CREATE TABLE demo_clock (singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton), now_utc timestamptz NOT NULL, updated_at timestamptz NOT NULL, updated_by text NOT NULL);     -- prod: settings refuses to read/write it (01 §4)
```

### 1.1 Append-only and activation guards
```sql
CREATE FUNCTION forbid_mutation() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION '% is append-only', TG_TABLE_NAME; END $$;
DO $$ DECLARE t text; BEGIN FOREACH t IN ARRAY ARRAY['input_package','source_capture','quality_result','release','serving_hcp_weekly','audit_event'] LOOP
    EXECUTE format('CREATE TRIGGER %I BEFORE UPDATE OR DELETE ON %I FOR EACH ROW EXECUTE FUNCTION forbid_mutation()', t||'_ro', t);
    EXECUTE format('CREATE TRIGGER %I BEFORE TRUNCATE ON %I FOR EACH STATEMENT EXECUTE FUNCTION forbid_mutation()', t||'_notrunc', t);
  END LOOP;
  FOREACH t IN ARRAY ARRAY['run','attempt','delivery_work','active_release','scope_control'] LOOP   -- state rows: updates allowed, deletes never
    EXECUTE format('CREATE TRIGGER %I BEFORE DELETE ON %I FOR EACH ROW EXECUTE FUNCTION forbid_mutation()', t||'_nodel', t);
  END LOOP; END $$;
-- Only the activation transaction may write release/serving/pointer rows (invariant 01 §12.1). It runs
-- SELECT set_config('app.activation_op', <op_id>, true) after taking the lock; any other writer fails.
CREATE FUNCTION require_activation_ctx() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN IF nullif(current_setting('app.activation_op', true), '') IS NULL THEN
    RAISE EXCEPTION 'activation context required' USING ERRCODE = '42501'; END IF; RETURN NEW; END $$;
CREATE TRIGGER rel_ctx BEFORE INSERT ON release FOR EACH ROW EXECUTE FUNCTION require_activation_ctx();
CREATE TRIGGER srv_ctx BEFORE INSERT ON serving_hcp_weekly FOR EACH ROW EXECUTE FUNCTION require_activation_ctx();
CREATE TRIGGER act_ctx BEFORE INSERT OR UPDATE ON active_release FOR EACH ROW EXECUTE FUNCTION require_activation_ctx();
```

### 1.2 Roles, grants and RLS
```sql
REVOKE ALL ON ALL TABLES IN SCHEMA lp FROM PUBLIC; REVOKE ALL ON SCHEMA lp FROM PUBLIC;
GRANT USAGE ON SCHEMA lp TO lp_pipeline, lp_api, lp_readonly_ops;
GRANT SELECT ON ALL TABLES IN SCHEMA lp TO lp_pipeline, lp_readonly_ops;
GRANT INSERT ON tenant, scope_control, input_package, source_capture, source_cursor, delivery_work, run, attempt, quality_result,
  release, active_release, serving_hcp_weekly, idempotency_record, audit_event, alert_dedup, demo_clock TO lp_pipeline;
-- column-level UPDATE = only state transitions and pointer moves (invariant 01 §12.4); no DELETE/TRUNCATE for anyone but lp_migrator
GRANT UPDATE (config_hash, config_ref) ON tenant TO lp_pipeline; GRANT UPDATE (intake_head_revision, intake_head_package_id, updated_at) ON scope_control TO lp_pipeline;
GRANT UPDATE (upper, last_capture_id, in_flight_capture_id, lease_until, updated_at) ON source_cursor TO lp_pipeline;
GRANT UPDATE (state, sla_status, hold_code, runbook_url, dispatch_attempts, dispatched_late, dispatched_at, acked_at,
  published_release_id, published_at, resolved_by_work_id, updated_at) ON delivery_work TO lp_pipeline;
GRANT UPDATE (state, hold_code, error_class, error_code, runbook_url, error_detail, report, started_at, ended_at) ON run TO lp_pipeline;
GRANT UPDATE (state, manifest_ref, manifest_sha256, artifacts_verified_at, error_class, error_code, runbook_url, error_detail,
  transient_retries, stage_timings, heartbeat_at, ended_at) ON attempt TO lp_pipeline;
GRANT UPDATE (release_id, generation, previous_release_id, activated_at, activated_by_operation_id) ON active_release TO lp_pipeline;
GRANT UPDATE (state, result_release_id, result_generation, completed_at, artifact_refs) ON idempotency_record TO lp_pipeline;
GRANT UPDATE (last_seen_at, occurrences, emitted_at) ON alert_dedup TO lp_pipeline; GRANT UPDATE (now_utc, updated_at, updated_by) ON demo_clock TO lp_pipeline;
-- lp_api: read only, serving-side objects, no raw/staging
GRANT SELECT ON release, active_release, serving_hcp_weekly TO lp_api;
GRANT SELECT (tenant, week_start, due_at_utc) ON scope_control TO lp_api;
GRANT SELECT (tenant, week_start, trigger_type, state, sla_status, hold_code, runbook_url, due_at_utc, published_at) ON delivery_work TO lp_api;
ALTER ROLE lp_api NOBYPASSRLS; ALTER ROLE lp_pipeline NOBYPASSRLS;   -- lp_readonly_ops/pipeline pass via explicit policy below
CREATE FUNCTION app_tenant() RETURNS text LANGUAGE sql STABLE AS $$ SELECT nullif(current_setting('app.tenant', true), '') $$;
CREATE FUNCTION app_allows(setting text, val text) RETURNS boolean LANGUAGE sql STABLE AS $$ SELECT coalesce(nullif(current_setting(setting, true), '') = '*'
         OR val = ANY (string_to_array(nullif(current_setting(setting, true), ''), ',')), false) $$;
DO $$ DECLARE t text; BEGIN FOREACH t IN ARRAY ARRAY['scope_control','delivery_work','release','active_release','serving_hcp_weekly'] LOOP
    EXECUTE format('ALTER TABLE %I ENABLE ROW LEVEL SECURITY', t);
    EXECUTE format('CREATE POLICY ops_all ON %I FOR ALL TO lp_pipeline, lp_readonly_ops USING (true) WITH CHECK (true)', t);
    EXECUTE format('CREATE POLICY api_tenant ON %I FOR SELECT TO lp_api USING (tenant = app_tenant())', t);
  END LOOP; END $$;
DROP POLICY api_tenant ON serving_hcp_weekly;
CREATE POLICY api_scope ON serving_hcp_weekly FOR SELECT TO lp_api
  USING (tenant = app_tenant() AND app_allows('app.brands', brand) AND app_allows('app.territories', territory));
```
Pool safety rule (tested with a pooled connection reused across tenants): the API opens an explicit transaction per request and runs, as its first statement, `SELECT set_config('app.tenant', $1, true), set_config('app.brands', $2, true), set_config('app.territories', $3, true)` (`'*'` = all; third arg `true` = transaction-local, same as `SET LOCAL`). Never a session-level `SET`. After COMMIT/ROLLBACK the GUCs revert, and unset or empty means `app_tenant()` is NULL so every policy yields zero rows (fail closed). `lp_api` cannot write. It could `set_config` itself, so RLS is defense in depth: tenant identity comes from the verified token (06).

## 2. State machines
Who transitions: **D** = dispatcher tick, **P** = pipeline stage handler (Airflow task or CLI), **A** = activation transaction (§5). Only A writes release/serving/pointer. Every transition that changes `delivery_work`/`run` appends an `audit_event` (hold, sla_transition, dispatch, publish...).
```mermaid
stateDiagram-v2
    [*] --> pending: D creates work at stored cutoff (or CLI correct)
    pending --> dispatched: D trigger_dag_run accepted
    pending --> pending: D trigger failed (dispatch_attempts+1)
    dispatched --> running: D finds DAG run (ack) or 409 duplicate treated as ack
    running --> published: A commit
    running --> held: P/A deterministic hold (incident code) or STALE_CANDIDATE refusal
    running --> failed: P transient retries exhausted / worker lost
    failed --> running: operator retry (new attempt, same pinned plan)
```
```mermaid
stateDiagram-v2
    [*] --> planned: P pin_plan (get-or-create by run_key)
    planned --> running: P first attempt started
    running --> candidate_ready: P gates pass + artifacts verified (no activation yet)
    running --> held: P gate failed (deterministic, no retry)
    running --> failed: P operational, retries exhausted
    failed --> running: new attempt
    candidate_ready --> published: A activation commits (publish/correct/promote)
    candidate_ready --> stale: A refuses, inputs changed (head moved, capture set changed, parent moved)
```
```mermaid
stateDiagram-v2
    [*] --> running: P attempt row created, own namespace
    running --> succeeded: P export + readback verified, quality pass/warn
    running --> held: P quality_result hold or contract error
    running --> failed: P exhausted transient retries; D watchdog (heartbeat older than 30 min) writes WORKER_LOST
```
```mermaid
stateDiagram-v2
    [*] --> pending: scheduled work created (due_at stored)
    pending --> on_time: A publish at or before due_at
    pending --> late: A publish after due_at and no missed marker yet
    pending --> missed: D tick at or after due_at, work not published (held, failed or unfinished)
    missed --> resolved_late: A publish of this work or of a correction (resolved_by_work_id) after due
    missed --> on_time: only if a correction publishes at or before due_at (hold raised early)
```
SLA is independent of release state: published_at is never rewritten; `late`/`missed`/`resolved_late` are labels on the scheduled `delivery_work` (correction work has `n/a`). `dispatched_late` marks catch-up dispatch after due_at ("late recovery"). A hold may be written the moment its cause is seen, so `held` can precede 09:00 and `missed` is only set at the first tick at or after 09:00.

| Outcome | Meaning | Examples | Retry | Exit | work/run state |
|---|---|---|---|---|---|
| Hold (deterministic) | The data cannot publish; same input gives same answer | MISSING_PACKAGE, CONTRACT_HEADER, CAPTURE_INCOMPLETE, DQ_RECONCILIATION | none; resolve by correction | 3 | held / held |
| Operational failure | Infrastructure problem, input may be fine | S3 5xx, PG down, Glue throttle, lost worker | bounded, then operator | 4 | failed / failed |
| Stale candidate | Valid candidate, but the world moved before activation | head moved to r2, parent release moved, generation changed | never; re-plan via correct | 3 | held (STALE_CANDIDATE) / stale |

## 3. Dispatcher, delivery DAG, isolation
Dispatcher DAG: `schedule="*/15 * * * *"`, `catchup=False`, `max_active_runs=1`, one task `tick` calling `launchpad.scheduler.tick` through the external venv. Time rules (Wednesday 06:00 local cutoff, 09:00 due, week bounds, DST) come from `launchpad.timebase` (02). The dispatcher computes a cutoff once, persists it in `scope_control`, and thereafter only reads the stored value (trigger `scope_guard` makes it immutable). A cutoff is calendar-derived, never "now".
```python
def tick(clock, pg, airflow, alerts, tenants):
    now = clock.now()
    for t in tenants:                                   # per-tenant isolation: one failure never skips the next tenant
        try: tick_tenant(t, now)
        except Exception as e: alerts.emit_once(t.id, None, "OPERATIONAL_FAILURE", detail=redact(e))   # then continue
def tick_tenant(t, now):
    closed = [w for w in weeks_desc(t.first_week_start) if scheduled_cutoff(t.tz, w) <= now]   # 02 pure fn
    recent, older = closed[:2], closed[2:]              # "last two closed weeks"
    for w in recent:                                    # includes catch-up after scheduler downtime
        sc = pg.upsert_scope(t.id, w, cutoff=scheduled_cutoff(t.tz, w), due=due_at(t.tz, w), now=now)  # ON CONFLICT DO NOTHING; return STORED row
        pg.insert_work_if_absent(t.id, w, trigger_type="scheduled", trigger_key="scheduled", cutoff=sc.scheduled_cutoff_utc,
            due=sc.due_at_utc, airflow_run_id=f"sched__{t.id}__{w}", sla="pending", dispatched_late=(now >= sc.due_at_utc))
    for wk in pg.work_where(t.id, state in ("pending", "dispatched"), order="week_start asc"):   # recheck unacknowledged work every tick
        if wk.trigger_type == "scheduled" and pg.older_scheduled_work_without_cut(t.id, wk.week_start):
            continue   # cursor is monotonic: dispatch week N+1 only once week N has its exact capture or is terminal
        dr = airflow.get_dag_run("delivery", wk.airflow_run_id)
        if dr is None:
            try: airflow.trigger("delivery", run_id=wk.airflow_run_id, conf={"tenant": t.id, "week_start": wk.week_start, "work_id": wk.work_id})
            except Conflict: dr = airflow.get_dag_run("delivery", wk.airflow_run_id)   # duplicate dispatch == already acknowledged
            except TransientError: pg.bump_dispatch_attempts(wk); continue            # stays pending; retried next tick
        pg.mark(wk, "dispatched" if dr is None else "running", acked_at=(now if dr else None))
        if wk.dispatch_attempts >= 4: alerts.emit_once(t.id, wk.week_start, "DISPATCH_FAILED")
    for wk in pg.work_where(t.id, trigger_type="scheduled", sla="pending", due_at_lte=now):
        if wk.state != "published":                                                 # held, failed, running, pending: all missed
            pg.set_sla(wk, "missed"); audit("sla_transition", ...); alerts.emit_once(t.id, wk.week_start, "DELIVERY_MISSED")
    for w in older:                                     # beyond catch-up window: never invent a cutoff or work
        if w >= t.first_week_start and not pg.has_active_release(t.id, w) and not pg.has_work(t.id, w):
            alerts.emit_once(t.id, w, "SCHEDULE_GAP")
    pg.fail_stale_attempts(t.id, heartbeat_older_than=now - 30min, code="WORKER_LOST")   # watchdog
```
`emit_once(tenant, week, reason)`: `INSERT INTO alert_dedup ... ON CONFLICT DO UPDATE SET occurrences = occurrences + 1, last_seen_at = now RETURNING (xmax = 0) AS inserted, emitted_at`; call `sink.emit` only if `emitted_at IS NULL`, then `UPDATE ... SET emitted_at`. A crash between insert and emit re-emits on the next tick (at-least-once, never duplicated after `emitted_at`).

A scheduled run after due_at is dispatched with its stored cutoff and labelled late; the capture stage must obtain the committed CRM cut at that instant or hold `CAPTURE_INCOMPLETE` (03). Corrections use the explicit cutoff the operator supplies and recorded `cutoff_reason`.

Delivery DAG (`schedule=None`, one DAG run per tenant/week/trigger, run_id = `work.airflow_run_id`, `corr__{tenant}__{week}__{key16}` for corrections). Each task is `@task.external_python` running `launchpad stage <name> --tenant --week --run-id --attempt-id`:

| # | Task | Handler action | On deterministic failure |
|---|---|---|---|
| 0 | `capture` | `capture.capture_to(tenant, cutoff)` (03 §4): no-op if a forward capture with `upper_inclusive = cutoff` exists; captures if `cursor.upper < cutoff`; otherwise (cursor already past the cut) does nothing | hold CAPTURE_INCOMPLETE (raised by `pin_plan`) |
| 1 | `pin_plan` | build and persist plan, get-or-create `run`, create `attempt` (§4) | hold MISSING_PACKAGE / CAPTURE_INCOMPLETE |
| 2 | `normalize` | `NormalizerRunner.run` to attempt namespace (04) | hold CONTRACT_HEADER |
| 3-5 | `load`, `dbt_build`, `reconcile` | warehouse load into `warehouse_namespace`, dbt build, identities + gates, write `quality_result` | hold DQ_RECONCILIATION |
| 6 | `export_verify` | put-if-absent artifacts, read back, set `artifacts_verified_at`, run to `candidate_ready` | PUBLISH_DEPENDENCY |
| 7 | `activate` | `activation.activate(op="publish"/"correct")` (§5), skipped for backfill/replay | STALE_CANDIDATE |
| 8 | `finalize` (`trigger_rule=all_done`) | settle `delivery_work` state and SLA if a task died before writing | n/a |

XCom carries only `{tenant, week_start, work_id, run_id, attempt_id, outcome}` plus the small `outcome` string; no data, paths or tokens. A handler that records a hold in PG returns exit 3 and the wrapper raises `AirflowSkipException` so downstream tasks skip and the DAG run ends successfully (a hold is a business outcome, never retried). Exit 4 is re-raised for Airflow retries.

Retry classes: (a) transient (S3/MinIO 5xx and timeouts, PG serialization failure/deadlock/connection loss, Glue throttling, Airflow API 5xx): `retries=3`, exponential backoff 1/4/16 min, same attempt, handlers idempotent via put-if-absent and `(attempt_id, stage)` markers, counted in `attempt.transient_retries`; exhaustion sets attempt/run/work `failed`, error_code `TRANSIENT_EXHAUSTED`, alert `OPERATIONAL_FAILURE`. (b) deterministic: no retry. (c) stale: no retry. (d) commit ambiguity (connection lost during COMMIT): never blindly re-run the transaction; first read `idempotency_record` (§5.4).

Isolation: one DAG run per tenant/week; no cross-tenant XCom, pool, DuckDB file or object prefix; activation locks only that tenant/week `scope_control` row; Airflow pool `spark` (2 slots) limits concurrent normalize; a held alder never blocks birch.

## 4. Plan pinning, run_key, namespaces, manual operations
`pin_plan(tenant, week, kind, cutoff, [package_revision], [reason], [parent])`, run in one short `REPEATABLE READ` read transaction, no network:
1. Package: scheduled = highest mutually chained `input_package.revision` of the week with `arrival_at <= cutoff`; correction/backfill = the explicit revision (must be on the chain, see 03). None => hold `MISSING_PACKAGE`.
2. Captures: ordered list of `source_capture` rows (`kind='forward'`) per source with `upper_inclusive <= cutoff`; a forward capture with `upper_inclusive = cutoff` **must exist** (the exact cut; a later capture would leak post-cutoff knowledge through its `as_of`) else hold `CAPTURE_INCOMPLETE`. Correction and backfill runs additionally pin signed-off `kind='recapture'` rows committed before the plan (03 §6). A correction cutoff must therefore be the `upper_inclusive` of an existing forward capture or of a new forward capture taken first. This rule supersedes the wording in 03 §4.
3. `config_hash` from the validated tenant config (02), `build_id` from the running build, `mode` from settings.
4. `plan = {tenant, week_start, capture_ids (sorted), capture_order, package_id, cutoff, config_hash, build_id}`; `run_key = sha256(canonical({tenant, week_start, capture_ids sorted, package_id, cutoff, config_hash, build_id}))` (01 §8). Invocation type does not change it.
5. `INSERT INTO run (...) ON CONFLICT (tenant, run_key) WHERE kind <> 'replay' DO NOTHING`, then SELECT. A concurrent or repeated identical invocation therefore gets the same run (and the same `base_generation`, read once from `active_release`, 0 if absent). If the existing run has a different `kind`, exit 2 ("plan exists as run X; use promote").
6. Attempt namespace for attempt n: warehouse `{tenant}__{week}__{attempt_id}`, normalized and release prefixes per 01 §9. A failed attempt retries as attempt n+1 under the same run and plan, unless an idempotency record already exists (§5.4).

CLI surface is owned by 09; these are the operations. Exit codes: `0` success (including idempotent no-op and dry-run), `2` invalid invocation or violated precondition, `3` deterministic hold or refusal, `4` operational failure. Every operation takes `--reason` (mandatory except replay) and creates one `op_id`; all rows it writes carry it.

| Op | Preconditions | Inputs | Effects | Audit row | Exit |
|---|---|---|---|---|---|
| `replay` | source run exists (not `planned`); `--build` equals the recorded `build_id` (else 2: "different build cannot claim exact replay, use correct/backfill") | `--run` | new run `kind=replay`, `parent_run_id`, same `run_key`, new attempt namespace. Uses only the pinned plan: no live fetch, no capture, no wall time. Never activates, never touches the pointer. Records `report.digest_match` against the original release digest | `replay` | 0 / 3 hold / 4 |
| `correct` | package named is the current intake head (a held revision counts); `--parent` is the active release id of the week, or the held run/work if the week has no active release; explicit `--cutoff` with a committed capture reaching it (03); `--reason` | tenant, week, revision, cutoff, parent | creates `delivery_work(correction)` + run `kind=correction`, runs stages 1-7, activates through §5 (`operation=correct`) | `correct` (+ `hold`, `refused`) | 0 / 3 / 4 / 2 |
| `backfill` | tenant, week, explicit revision and cutoff; dry-run is the only mode | revision, cutoff, reason | run `kind=backfill` stages 1-6 to `candidate_ready`; computes diff versus the active release (rows added/removed, changed score/rx/reasons) into `run.report` and stdout. Pointer unchanged. Larger-than-48h source backdates additionally require the recapture sign-off in 03 | `backfill` | 0 / 3 / 4 |
| `promote` | scope given explicitly; run `candidate_ready`; `--expected-generation` equals current pointer generation; package is still intake head; same mode | run, expected generation, reason; `--dry-run` runs §5 check-only | activation (`operation=promote`): new release (or existing release for that run_key), pointer generation +1 | `promote` / `refused` | 0 / 3 / 2 / 4 |
| `rollback` | target release belongs to the same tenant/week and is not already active; its serving rows are complete; its manifest verifies pre-lock; `--expected-generation` matches | release, expected generation, reason | repoint to the target release, generation +1, `previous_release_id` = the replaced release. No new release or serving rows; both manifests stay | `rollback` | 0 / 3 / 2 / 4 |

Scheduled publish is `operation=publish`. An exact replay of a promoted or rolled-back plan finds the existing release by `run_key` and cannot move the pointer; only an explicit `promote` (with a fresh expected generation) can re-point to it.

## 5. Commit protocol and activation
### 5.1 Steps
1. **Export** (stage 6, network allowed, no lock): put-if-absent each artifact under `fdl-releases/{tenant}/{week}/{attempt_id}/`, read back, compare SHA-256, verify the manifest lists schema version, tenant/week, input IDs, build/config, `as_of`, quality state, semantic digest, sorted paths, row counts and checksums (04 content). Set `attempt.manifest_sha256` and `artifacts_verified_at`; run becomes `candidate_ready`.
2. **Prepare** (activation phase A, no lock): compute `activation_key`; `INSERT idempotency_record(state='pending', artifact_refs=...) ON CONFLICT DO NOTHING`; if a record exists, adopt its `attempt_id`/`artifact_refs` and re-verify them; if `committed`, return its result immediately. Re-verify the manifest bytes. Download the verified `hcp_weekly.parquet` to a local temp file and validate row count and per-brand RX sums against the manifest. This is the "stage and validate the serving projection" step; the row cap is 100,000 rows per release (open issue 6).
3. **Activate** (phase B, one PG transaction, `lock_timeout=5s`, `statement_timeout=30s`, no S3/HTTP calls inside): §5.2.

`activation_key = sha256(canonical({run_key, operation, expected_generation, target_release}))` (01 §8). `expected_generation` = `run.base_generation` for publish/correct and the operator input for promote/rollback; `target_release` is the existing release id for rollback and `null` otherwise; for rollback `run_key` is the target release's run_key. This keeps the key reproducible after a crash.

### 5.2 Activation transaction
```python
def activate(op, run, attempt, rows_file, now, dry_run=False):     # op: publish|correct|promote|rollback
    key = activation_key(op, run, ...)
    with pg.transaction(lock_timeout="5s") as tx:                    # READ COMMITTED
        tx.set_config("app.activation_op", op.op_id, local=True)
        sc = tx.q1("SELECT * FROM scope_control WHERE tenant=%s AND week_start=%s FOR UPDATE")   # the only serialization point
        # ---- everything below is RE-READ after the lock ----
        rec = tx.q1("SELECT * FROM idempotency_record WHERE tenant=%s AND idem_key=%s")
        if rec and rec.state == "committed":  return Result(rec.result_release_id, rec.result_generation, replayed=True)   # no writes
        ar = tx.q1("SELECT * FROM active_release WHERE tenant=%s AND week_start=%s")
        cur_gen = ar.generation if ar else 0
        # C1 mode:         run.mode == settings.mode == manifest.mode                              -> PUBLISH_DEPENDENCY
        # C2 generation:   cur_gen == expected_generation                                          -> STALE_CANDIDATE
        # C3 operation shape: publish: run.kind='scheduled' and run.cutoff == sc.scheduled_cutoff_utc and work.state='running'
        #                  correct: run.kind='correction' and (parent_release_id == ar.release_id, or both parent NULL and ar absent)
        #                  promote: run.state='candidate_ready' (any kind, replay included, but only via explicit promote)
        #                  publish/correct/promote never run for kind='replay' implicitly            -> STALE_CANDIDATE / exit 2
        if op != "rollback":
            # C4 intake head:  (run.package_revision, run.package_id) == (sc.intake_head_revision, sc.intake_head_package_id)  -> STALE_CANDIDATE
            #                  (a post-cutoff correction that became head supersedes the scheduled candidate)
            # C5 capture pin:  every run.capture_ids is committed AND no forward capture with upper_inclusive <= run.cutoff is outside the set
            #                  (later captures beyond the cutoff alone do NOT invalidate)          -> STALE_CANDIDATE
            # C6 gates:        quality_result.outcome in ('pass','warn') for attempt; attempt.state='succeeded' and artifacts_verified_at set;
            #                  attempt.manifest_sha256 == idempotency_record.artifact_refs manifest sha        -> PUBLISH_DEPENDENCY
        else:  # C7 rollback target: release exists for (tenant, week), != ar.release_id, serving row count == release.row_count -> STALE_CANDIDATE
            pass
        if dry_run:
            report = {"would_activate": True, "from_generation": cur_gen, "to_generation": cur_gen + 1, "rows": rows_count}
            tx.rollback(); store_report(run, report); return Result(dry_run=True)             # pointer and tables untouched
        # ---- writes ----
        if op == "rollback":
            rel_id = op.target_release
        else:
            rel_id = tx.q1("INSERT INTO release (...) VALUES (...) ON CONFLICT (tenant, run_key) DO NOTHING RETURNING release_id")
            if rel_id is None:                                       # verify, never overwrite
                ex = tx.q1("SELECT * FROM release WHERE tenant=%s AND run_key=%s")
                if ex.semantic_digest != manifest.semantic_digest: raise Refuse("PUBLISH_DEPENDENCY")
                rel_id = ex.release_id                                # promote of an already-built plan: re-point only
            else:
                tx.copy("serving_hcp_weekly", rows_file)             # local file, bounded; then assert count == manifest.row_count
        if cur_gen == 0:
            n = tx.exec("INSERT INTO active_release (tenant,week_start,release_id,generation,previous_release_id,activated_at,activated_by_operation_id) "
                        "VALUES (%s,%s,%s,1,NULL,%s,%s) ON CONFLICT DO NOTHING")
        else:
            n = tx.exec("UPDATE active_release SET release_id=%s, generation=generation+1, previous_release_id=release_id, activated_at=%s, "
                        "activated_by_operation_id=%s WHERE tenant=%s AND week_start=%s AND generation=%s", ...cur_gen)   # CAS
        if n != 1: raise Refuse("STALE_CANDIDATE")
        settle_work_and_run(tx, run, rel_id, now)    # published; sla on_time/late/resolved_late (also the scheduled work a correction resolves)
        tx.exec("INSERT INTO audit_event (... event_type=op, from_release_id, to_release_id, from_generation, to_generation, idem_key ...)")
        tx.exec("INSERT INTO idempotency_record ... ON CONFLICT (tenant, idem_key) DO UPDATE SET state='committed', result_release_id=%s, result_generation=%s, completed_at=%s")
    return Result(rel_id, cur_gen + 1)
# Refuse(code) rolls the transaction back, then a SECOND short transaction (outside the lock) records:
#   audit_event('refused', code, reason), alert emit-once, and for publish/correct (and promote on HEAD/CAPTURES/PARENT):
#   run.state='stale', work held with STALE_CANDIDATE. A promote/rollback generation mismatch alone changes no state. Exit 3.
```
`settle_work_and_run` SLA: for scheduled work, `published_at <= due_at` gives `on_time`, else `late` (or `resolved_late` if `missed` was already set). For a correction publish it also updates the scheduled work of that week via `resolved_by_work_id` (`missed` becomes `resolved_late`, or `on_time` if before due). `release.lateness_seconds = max(0, published_at - due_at)` for scheduled/correction releases of a week with a stored due, else NULL. `published_at` is the activation `now` and is never rewritten.

### 5.3 Idempotency lifecycle
`absent -> pending (phase A, own short txn, holds artifact_refs) -> committed (inside activation txn, same commit as the pointer)`. Refusals are not stored; re-evaluation is deterministic. Runs are unique per plan (`run_plan_once`), activation per `idem_key`, so three concurrent `correct r2` calls converge: one run, one key; all three take the scope lock in turn; the first commits generation 0 to 1; the other two see `committed` after the lock and return the same release and generation, writing nothing. A late fourth caller reads `base_generation` from the same run row, so it computes the same key and gets the same answer.

### 5.4 Crash and ack recovery
| Failure point | State left behind | Recovery |
|---|---|---|
| Before export verified | attempt `running`, no verified manifest | watchdog sets `failed` (`WORKER_LOST`); retry writes a new attempt prefix; old pointer active |
| After export, before/at phase A | verified artifacts, maybe `pending` record | retry reuses `artifact_refs` from the record (or a new prefix if none), re-verifies checksums |
| Inside the transaction (any point) | PG rolls back: no release, no serving rows, pointer unchanged | retry runs the whole transaction again |
| After COMMIT, before ack (lost acknowledgement) | record `committed`, pointer advanced | redelivery recomputes the same key, reads the record, returns the same release and generation; Airflow task marked success; nothing re-executed |
| Connection lost during COMMIT (ambiguous) | unknown | handler never retries blindly: opens a new connection, reads `idempotency_record`; `committed` means done, `pending` plus unchanged pointer means safe to re-run |

### 5.5 Race: stale candidate versus correction
```mermaid
sequenceDiagram
    autonumber
    participant S as Scheduled candidate C1 (pkg r1, base_gen 0)
    participant C as Correction C2 (pkg r2, base_gen 0)
    participant PG as PG scope_control + active_release
    C->>PG: intake r2 accepted, head = r2 (under scope lock)
    S->>PG: BEGIN; SELECT scope_control FOR UPDATE (acquires first)
    S->>PG: re-read: head r2 != r1 (C4) -> STALE_CANDIDATE
    PG-->>S: ROLLBACK (no release, no serving rows, no pointer change)
    S->>PG: tx2: audit refused, run stale, work held STALE_CANDIDATE
    C->>PG: BEGIN; SELECT scope_control FOR UPDATE
    C->>PG: re-read: gen 0 == expected, head r2 == r2, checks pass
    C->>PG: INSERT release + serving rows, active_release gen 0 -> 1, audit, idem committed; COMMIT
    Note over S,PG: If C commits first, S fails C2 instead (generation 1 != 0). A rollback with expected_generation 1 that loses is refused the same way.
```
The invariant: a candidate can only move the pointer from the generation it planned against, and only while its package is still the intake head; the loser never writes.

## 6. Reader resolution
The API calls this function inside its request transaction (after the §1.2 `set_config`), passing `p_now` from the injected `Clock` (06). It runs as invoker, so RLS applies. `expected_week` is the newest week of this tenant whose stored `due_at_utc <= p_now` (so a delivery in progress between 06:00 and 09:00 is not yet stale). The API pins the returned `release_id` for the whole request and binds page cursors to `(release_id, generation)`.
```sql
CREATE FUNCTION resolve_release(p_week date, p_now timestamptz)
RETURNS TABLE (status text, freshness text, week_start date, release_id rel_id, generation bigint, row_count int,
               expected_week date, stale_reason text, published_at timestamptz)
LANGUAGE sql STABLE AS $$ WITH t AS (SELECT app_tenant() AS tenant),
  exp AS (SELECT max(s.week_start) AS w FROM scope_control s, t WHERE s.tenant = t.tenant AND s.due_at_utc <= p_now), pub AS (SELECT a.* FROM active_release a, t
          WHERE a.tenant = t.tenant AND a.week_start = coalesce(p_week, (SELECT max(x.week_start) FROM active_release x WHERE x.tenant = t.tenant))),
  why AS (SELECT coalesce(d.hold_code, d.state) AS reason FROM delivery_work d, t, exp WHERE d.tenant = t.tenant AND d.week_start = exp.w AND d.trigger_type = 'scheduled')
  SELECT CASE WHEN p_week IS NOT NULL AND pub.week_start IS NULL THEN 'week_not_published' WHEN pub.week_start IS NULL THEN 'no_published_data' ELSE 'ok' END,
         CASE WHEN pub.week_start IS NULL THEN NULL WHEN exp.w IS NULL OR pub.week_start >= exp.w THEN 'current' WHEN p_week IS NULL THEN 'stale' ELSE 'historical' END,
         pub.week_start, pub.release_id, pub.generation, r.row_count, exp.w,
         CASE WHEN p_week IS NULL AND pub.week_start < exp.w THEN coalesce((SELECT reason FROM why), 'PENDING') END, r.published_at
  FROM exp LEFT JOIN pub ON true LEFT JOIN release r ON r.tenant = pub.tenant AND r.release_id = pub.release_id $$;
GRANT EXECUTE ON FUNCTION resolve_release(date, timestamptz) TO lp_api;
```

| Case | Result |
|---|---|
| No `p_week`, latest published week equals expected | `ok / current` |
| No `p_week`, newest due week unpublished (held, failed, missed, pending) | `ok / stale`, last good week served, `stale_reason` = hold code (e.g. `CONTRACT_HEADER`) or work state |
| Exact week with a published release | `ok / current` (equals expected) or `historical`; only that week's active release, never fallback |
| Exact week not published | `week_not_published` (reason via `stale_reason` is not filled; API may show the hold from `delivery_work`) |
| Tenant has no active release | `no_published_data` |
| Published week with zero rows (`row_count = 0`, e.g. `allow_empty=true`) | `ok / current`, empty result is correct and not stale |

The "latest published week" does not depend on the caller's brand/territory scope; scope only filters rows via RLS, so an authorized scope with no rows in a current week sees an empty current week.

## 7. Retention and cleanup report (read-only in demo)
`launchpad retention report` (role `lp_readonly_ops`) prints and never deletes; there is no delete path in the demo. Retention window `retention_days` defaults to 30, settings validation rejects values below 30. Pointer history is never cleaned: `audit_event` (every pointer move with from/to generation) is append-only and kept.

Never eligible: any object referenced by `release.manifest_ref` or its attempt prefix; any `run` in `candidate_ready` (promote-eligible); any release that has ever been `to_release_id` in `audit_event` (rollback-eligible, includes the active one); any prefix named in a `pending` idempotency record; all landing blobs (referenced by package/capture manifests; unreferenced-blob proof is 03's capture-orphan list and is only reported, not acted on).
```sql
SELECT a.tenant, a.attempt_id, a.normalized_prefix, a.release_prefix, a.ended_at FROM attempt a JOIN run r USING (tenant, run_id)
WHERE (a.state IN ('failed','held') OR r.state IN ('stale','held')) AND a.ended_at < :now - make_interval(days => :retention_days)
  AND NOT EXISTS (SELECT 1 FROM release l WHERE l.tenant = a.tenant AND l.attempt_id = a.attempt_id)         -- never a release artifact
  AND NOT EXISTS (SELECT 1 FROM idempotency_record i WHERE i.tenant = a.tenant AND i.attempt_id = a.attempt_id);
```
The report lists tenant, prefix, age and eligibility reason (prefixes come from PG, never from a listing), plus a "protected" count with reasons.

## 8. Demo walk-through (A06, A07, A08)
Weeks: W1 = 2026-11-09, W2 = 2026-11-16 (cutoffs and due times from 02, W1 Wed 2026-11-18 06:00/09:00 local, W2 Wed 2026-11-25). Time moves with `launchpad demo clock`. G = `active_release.generation` (0 = no row).

| Step | Action | Alder W1 | Alder W2 | Birch W1 | Birch W2 | Reader/notes |
|---|---|---|---|---|---|---|
| 1 | W1 scheduled both tenants (on_time) | 1 | 0 | 1 | 0 | both `ok/current` |
| 2 | Clock to W2 cutoff. Alder r1 has the wrong header: hold `CONTRACT_HEADER`, run/work `held`, alert once | 1 | 0 | 1 | 0 | at 09:00 tick sla `missed`, alert `DELIVERY_MISSED`; Alder latest = W1 `stale`, reason `CONTRACT_HEADER` |
| 3 | Birch W2 publishes (warn once for approved column) | 1 | 0 | 1 | 1 | Birch `ok/current`, on_time, unaffected by Alder |
| 4 | Alder r2 accepted (head r2); `correct --parent <held run>` publishes | 1 | 1 | 1 | 1 | Alder W2 `current`; scheduled work sla `resolved_late`, `resolved_by_work_id` set; `published_at` is real time, not rewritten |
| 5 | r3 accepted (head r3); `backfill` dry-run | 1 | 1 | 1 | 1 | run `candidate_ready`, diff printed, pointer unchanged (score 16) |
| 6 | `promote --run r3 --expected-generation 1` | 1 | 2 | 1 | 1 | second W2 release, score 17, `previous_release_id` = r2 release |
| 7 | `rollback --to-release <r2 release> --expected-generation 2` | 1 | 3 | 1 | 1 | score 16 again; both manifests intact; audit from 2 to 3 |
| 8 | exact `replay` of r3 (same build) | 1 | 3 | 1 | 1 | new run `kind=replay`, `candidate_ready`, digest equals r3 release; pointer stays on r2 release, score 16 |

Step 8 cannot reactivate: replay has no activation step, and a `promote` with stale `--expected-generation 2` is refused (`STALE_CANDIDATE`, exit 3, `refused` audit row). A07: three concurrent `correct r2` give one run, one `idem_key`, one 0 to 1 transition (§5.3); crash injection is §5.4; the race is §5.5.

## Spec traceability
| Spec item | Where |
|---|---|
| L72-74, L83-84 (revisions, head under lock, clock, cutoff, captures) | `input_package`, `scope_control`, `source_*` (§1), §4 pin steps |
| §5 control model, typed errors, roles | §1 DDL, §1.2 |
| Dispatcher, Delivery DAG, SLA independent of release | §3, §2 SLA machine |
| Manual operations, idempotency | §4 table, §5.1, §5.3, `run_plan_once`, `release(tenant, run_key)`; commit steps 1-4: §5.1, §5.2, §6, §5.4, §7 |
| A06 / A07 / A08 | §8 steps 1-4 / §5.3-5.5 / §8 steps 5-8 |

## Review notes (all resolved in the [decision log](README.md#decision-log))
1. (Resolved: adopted in 07 §4 and the `incident_code` domain) New names needed beyond the six incident codes: alert reasons `DELIVERY_MISSED` (SLA), `SCHEDULE_GAP` (older gaps), `DISPATCH_FAILED`, `OPERATIONAL_FAILURE`; error codes `TRANSIENT_EXHAUSTED`, `WORKER_LOST`. Not in the `incident_code` domain (hold codes only). Artifact mismatch and mode mismatch reuse `PUBLISH_DEPENDENCY`; a dedicated `ARTIFACT_MISMATCH` is proposed. 07 should add them to the runbook index.
2. (Resolved: added to 01 §8) `op_` ID prefix is new (01 §8 lists only rel/run/att/cap/wrk). Needed for `parent_operation_id`.
3. `backfill` never activates; `promote` is the only activation path for it (spec says backfill "defaults to dry-run"; no non-dry-run form is defined here).
4. 01 leaves `activation_key` fields open: this doc fixes `expected_generation = run.base_generation` (publish/correct), `target_release = null` except rollback. Added `run.base_generation` and `run.report`.
5. `active_release` row appears at first activation (generation 1; 0 means no row). 03 must write the intake head monotonically under the same `scope_control` lock and insert only committed captures (`kind='recapture'` for sign-off recaptures).
6. Serving-row COPY runs inside the lock; assumed cap 100,000 rows per release. 04 to confirm volumes and the meaning of `eligible_channel_count` (the DDL ties NULL score to an empty `allowed_channels`).
7. "Expected week" is the newest week whose stored `due_at_utc <= now`; 06 must pass `p_now` from the injected Clock. A tenant whose dispatcher never created the scope row cannot show stale (covered by `SCHEDULE_GAP`).
