# ADR-002: Release atomicity and exactly-once activation

Status: Accepted (2026-12-04). Detail: [05 §1, §5](../05-control-plane-and-release.md), [01 §9, §12](../01-architecture.md).

## Context
Delivery jobs run at least once: Airflow retries, operators re-run, and workers die. Readers must never see a partial release. A held week must keep serving the last good release. Concurrent corrections, rollbacks and stale candidates must not overwrite each other.

## Decision
1. **Bytes and visibility are separate.** Artifacts go to immutable attempt-scoped keys with `put_if_absent` (S3 `If-None-Match: *`) and are verified by read-back. Visibility exists only in PostgreSQL. Readers never list prefixes.
2. **There is one serialization point.** The `scope_control` row for each tenant/week is locked `FOR UPDATE` by both the intake-head update and activation.
3. **There is one activation transaction.** Under the lock it re-reads and checks everything: mode, expected pointer generation, intake head, the exact capture pin, gates, and verified artifacts. Then it inserts or verifies the `release` row, copies the serving rows, applies a compare-and-set to `active_release.generation` (+1 exactly), and appends `audit_event` and the committed `idempotency_record`. No network calls run inside it. Triggers reject writes to release, serving or pointer rows outside this context.
4. **Identities stay distinct.** `run_key` identifies a plan (one run and one release per plan). `activation_key` covers run key, operation, expected generation and target, giving one pointer move per operation. File, attempt, release and activation IDs are never reused for one another.
5. **Holds and staleness never write the pointer.** A candidate whose package is no longer the intake head, or whose generation moved, is refused as `STALE_CANDIDATE`. Rollback is its own operation, with an explicit expected generation.
6. **Recovery reads before it writes.** After a lost acknowledgement or an ambiguous commit, the handler reads `idempotency_record`. If it is committed, the handler returns the same release and generation and writes nothing.

## Alternatives rejected
- **An object-store "latest" pointer or prefix listing.** It has no transactional coupling with serving rows and is open to listing races.
- **The warehouse as the source of truth for releases.** Load history is not exactly-once evidence (Snowflake's 64-day metadata), and it couples serving to warehouse uptime.
- **Optimistic last-writer-wins with no generation CAS.** A stale candidate could silently supersede a correction.
- **Distributed locks such as Redis.** That is an extra component, and PostgreSQL row locks already serialize the scope.

## Consequences
- Exactly-once applies to activation, not execution. Execution is at-least-once and safe through attempt namespaces and idempotent stages.
- Serving rows are copied inside the lock, so the transaction time scales with release size (capped at 100,000 rows per release). A larger release needs staged rows plus a pointer flip, which is a documented upgrade.
- A07 proves it: three concurrent re-runs produce one transition, and faults injected before or after commit lose nothing, with no partial rows and no duplicate generation.
