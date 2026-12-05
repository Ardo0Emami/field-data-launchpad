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
