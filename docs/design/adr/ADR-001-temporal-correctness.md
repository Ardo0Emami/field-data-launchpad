# ADR-001: Temporal correctness (bitemporal weekly cut)

Status: Accepted (2026-12-04). Detail: [02 §4–5](../02-contracts-and-time.md), [03 §4](../03-intake-and-capture.md), [04 §2](../04-normalize-model-reconcile.md), [05 §4](../05-control-plane-and-release.md).

## Context
CRM events change after they occur. They get edited, deleted or moved to another week. Weekly aggregates arrive late and get corrected. A planning list must be reproducible: re-running week W must give the same answer it gave on Wednesday, even after the source has changed since. DST makes weeks 167, 168 or 169 hours long.

## Decision
1. **Four separate times.** Occurrence (`event_at`) decides the week. Source update (`source_updated_at`) orders versions. Receipt (`arrival_at`, capture `committed_at`) is when we got the bytes. The run cutoff is what we were allowed to know. They are never conflated.
2. **The week is computed as local dates, then converted.** A week runs from Monday 00:00 to the next Monday 00:00 in the tenant zone, half-open. Both boundaries are computed as local dates and then converted to UTC; never add 7×24 h. The cutoff is Wednesday 06:00 local and the due time Wednesday 09:00 local. Both are stored once in `scope_control` and never recomputed.
3. **The cut is exact.** A run with cutoff `c` pins every committed forward capture with `upper_inclusive <= c` and requires one with `upper_inclusive == c`. A later capture is never substituted, because its `as_of` would leak versions that reached the source after the cutoff. The mock CRM honors `as_of`, so a late-running task still obtains the cut. A real latest-state API would need CDC history or a capture taken before the deadline.
4. **Visibility and joins.** Visible versions are those with `source_updated_at <= c`; the latest version wins, and a tombstone winner suppresses the event. The week filter applies to the winner's `event_at`. Event identity resolves at `event_at`. Rx identity, territory and eligibility resolve at `week_end − 1 µs`.
5. **The plan is pinned.** `run_key` hashes tenant, week, sorted capture IDs, package ID, cutoff, config hash and build ID. The plan JSON embeds the canonical config. Replay reads only the plan: no live fetch, no wall clock, no newer intake head.
6. **The overlap and recapture are bounded.** Forward captures overlap by 48 h. A backdate older than that needs a scoped, signed recapture, which is appended and never moves the cursor back. Only new correction or backfill plans pin it.
7. **Time is injected.** Every component reads time through the `Clock` port: `SystemClock` in prod, `FrozenClock` in tests, and `DemoClock` (shared through PostgreSQL) in demo.

## Alternatives rejected
- **Latest-state snapshot at run time.** It is not reproducible, and a late edit silently changes history.
- **Week as `start + 168 h`.** It is wrong on DST weeks.
- **Use any capture with `upper >= cutoff`.** It is simpler, but it leaks post-cutoff knowledge and breaks replay equality.
- **Incremental state per capture.** It scans less but adds checkpoint complexity. For now we rebuild from pinned history under a 1,000,000-record cap; checkpointing is the documented upgrade.

## Consequences
- Replays are byte-for-byte reproducible at the semantic-digest level. A04 tests the 167- and 169-hour weeks, the half-open edges, moved events and replay equality.
- The tenant's capture cursor is monotonic, so the dispatcher must dispatch weeks in ascending order (05 §3). A correction must use an existing cut or take a new forward capture.
- Rebuilding from history costs extra scanning, and that cost grows with history until checkpointing is built.
