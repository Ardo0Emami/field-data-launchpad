# Synthetic fixtures

All data here is synthetic and deterministic. `scripts/gen_fixtures.py` writes everything except `expected/`, which is written by hand from this specification and is never produced by project code. Regenerating must leave `git diff` empty (`fixtures/MANIFEST.sha256` pins every generated file).

## Weeks and instants (UTC)

birch (America/Vancouver) is on permanent UTC-7 from 2026-03-08 under the pinned tzdata rules.

| Week | Monday | alder cutoff / due | birch cutoff / due |
|---|---|---|---|
| W0 | 2026-11-02 | — | — |
| W1 | 2026-11-09 | 2026-11-18T11:00Z / 14:00Z | 2026-11-18T13:00Z / 16:00Z |
| W2 | 2026-11-16 | 2026-11-25T11:00Z / 14:00Z | 2026-11-25T13:00Z / 16:00Z |
| W3 | 2026-11-23 | — | — |

## People and identities (both tenants)

Canonical `hcp_id` values are namespace-local and **identical in both tenants** (tenant isolation is proven on equal IDs). CRM aliases use the tenant's CRM namespace (`veeva` for alder, `sfdc` for birch) with the **same external IDs** in both tenants; rx aliases use namespace `rx`. All identity, territory and eligibility rows are valid from `2026-10-01T00:00:00Z`, open-ended.

| HCP | hcp_id | CRM alias | rx alias | Brand / territory |
|---|---|---|---|---|
| U1 | HCP-001 | C-1001 | R-2001 | A / EAST |
| U2 | HCP-002 | C-1002 | R-2002 | A / EAST |
| U3 | HCP-003 | C-1003 | R-2003 | A / WEST |
| U4 | HCP-004 | C-1004 | R-2004 | B / WEST |

Eligibility (one row per HCP/brand/channel; non-allowed channels are explicit so that "unknown" only appears where intended):

| HCP | EMAIL | REP_CALL |
|---|---|---|
| U1 (A) | DENY | ALLOW |
| U2 (A) | ALLOW | DENY |
| U3 (A) | alder: UNKNOWN, birch: DENY | alder: UNKNOWN, birch: DENY |
| U4 (B) | DENY | ALLOW |

## Packages (`packages/{tenant}/{week_start}/r{n}/`)

Four CSV files plus `manifest.json` (02 §3). Delimiter and `rx_weekly` wire columns follow the tenant config (alder `,` with `provider_id,brand_id,week,script_total`; birch `;` with `hcp_ref;product;period_start;total_rx`). The other three files use canonical column names. `rx_weekly` rows (week_start = the package week): U1/A 10, U2/A 0, U4/B 4 (U3 has no row: missing, not zero).

| Package | created_at | Content |
|---|---|---|
| alder W1 r1 | 2026-11-17T21:00:00Z | base pattern |
| birch W1 r1 | 2026-11-17T21:00:00Z | base pattern |
| alder W2 r1 | 2026-11-24T21:00:00Z | base pattern, but the header column `script_total` is renamed `script_volume`; checksums and manifest are consistent (a contract fault, not corruption) |
| alder W2 r2 | 2026-11-25T16:00:00Z | base pattern (header restored); `replaces_package_id` = r1, reason "Restore script_total header" |
| alder W2 r3 | 2026-11-26T16:00:00Z | U1 rx = 11; `replaces_package_id` = r2, reason "Corrected U1 weekly total" |
| birch W2 r1 | 2026-11-24T21:00:00Z | base pattern plus an extra `rx_weekly` column `region_note` (value `north` on every row), approved in `configs/birch.yml` |

## CRM version logs (`crm/{tenant}/{log}.jsonl`)

One JSON object per line: the source row (`event_id, external_hcp_id, brand, channel, event_type, event_at, source_updated_at, is_deleted`) plus fixture-only `available_at` and `seq`. Timestamps are UTC with microseconds. A tombstone has `is_deleted: true` and null `external_hcp_id, brand, channel, event_type, event_at`. Unless stated, `available_at = source_updated_at`.

**Weekly pattern** for week Wn (`d` = the week's Monday; all events inside the week):

| # | event_id | HCP | brand | channel | type | event_at | source_updated_at | note |
|---|---|---|---|---|---|---|---|---|
| 1 | `EV-Wn-001` | U1 | A | REP_CALL | ENGAGED | d+1 15:00 | d+1 15:05 | |
| 2 | `EV-Wn-001` | U1 | A | REP_CALL | ENGAGED | d+1 15:00 | d+1 15:05 | exact repeat of #1 |
| 3 | `EV-Wn-002` | U1 | A | EMAIL | ENGAGED | d+2 10:00 | d+2 10:01 | v1, superseded |
| 4 | `EV-Wn-002` | U1 | A | EMAIL | ENGAGED | d+2 11:00 | d+3 09:00 | v2, winner |
| 5 | `EV-Wn-003` | U2 | A | EMAIL | ENGAGED | d+2 12:00 | d+2 12:01 | v1, superseded |
| 6 | `EV-Wn-003` | — | — | — | — | — | d+4 08:00 | tombstone winner |
| 7 | `EV-Wn-004` | U2 | A | EMAIL | ENGAGED | d+3 14:00 | d+3 14:02 | |
| 8 | `EV-Wn-005` | U3 | A | EMAIL | ENGAGED | d+3 16:00 | d+3 16:01 | |
| 9 | `EV-Wn-006` | U4 | B | REP_CALL | SENT | d+4 13:00 | d+4 13:03 | |

Expected per week and tenant: 9 physical, 1 identical copy, 8 distinct versions, 2 superseded, 1 visible tombstone, 5 matched (4 ENGAGED, 1 SENT); U1 engagement 2, U2 1, U3 1, U4 0.

**Logs:**
- `isolated.jsonl`: the W1 weekly pattern only (9 lines).
- `multiweek.jsonl`: W1 pattern + W2 pattern, plus
  - `EV-W0-001` U1 A EMAIL ENGAGED, event_at 2026-11-03T15:00Z, updated 2026-11-03T15:01Z (outside both weeks);
  - `EV-W3-001` U2 A EMAIL ENGAGED, event_at 2026-11-24T09:00Z, updated 2026-11-24T09:01Z (inside W3, before the W2 cutoffs: visible outside W2);
  - `EV-W1-007` U4 B REP_CALL ENGAGED, event_at 2026-11-13T10:00Z, updated 2026-11-17T10:00Z, **available_at 2026-11-18T15:00Z** (after both W1 cutoffs: absent from the W1 scheduled cut, visible later as outside W2; never changes W1 or W2 results).

`seq` is the 1-based line number. The mock serves 3 records per page, so every capture has at least two pages.

## Expected values (`expected/`)

Hand-written from the tables above:
- `golden.json`: per tenant and week (W1, alder W2 r2, birch W2): mart rows U1–U4 (`engagement_count`, `rx_count` with null for U3, `allowed_channels`, `eligible_channel_count`, `score` 16/3/null/4, `reason_codes`, `channel_status`), plan rows (U1, U2, U4 in brand, territory, score desc, hcp order), totals A=10, B=4, overall=14, mart_rows 4, plan_rows 3, matched_aggregate_rows 3.
- `isolated_capture.json`: the counts above.
- `w2_revisions.json`: alder W2 r1 hold `CONTRACT_HEADER`; r2 totals 14 / U1 16; r3 totals 15 / U1 17; rollback to r2 gives 14 / 16.
