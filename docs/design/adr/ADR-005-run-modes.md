# ADR-005: Run modes and the virtual demo clock

Status: Accepted (design phase). Related: [01-architecture](../01-architecture.md) §4; [09-deployment-and-infra](../09-deployment-and-infra.md).

## Context

The same code must serve a six-minute demo from a clean checkout, deterministic automated tests, and a cloud deployment. The golden weeks (2026-11-09, 2026-11-16) are in the past, yet cutoffs, lateness and "missed" must behave as if those Wednesdays are now. Fault injection and token minting are essential to tests and demos but are dangerous in a real deployment. Business logic must stay identical across environments or the demo proves nothing.

## Decision

- One codebase, `LAUNCHPAD_MODE` in {`demo`, `test`, `prod`}, read once by the composition root (`launchpad.wiring`) and by `launchpad.settings`. Each mode selects one adapter per port (object store endpoint, normalizer runner, warehouse, clock, scorer, alert sink, fault injector, token handling). **Business logic never branches on mode**; only wiring and settings may read it (enforced by a unit test that greps imports and by lint rule).
- **Clock**: `SystemClock` (prod), `FrozenClock` (test, injected per test, plus `FakeSleeper`), `DemoClock` (demo): a virtual instant stored in the PostgreSQL `demo_clock` table, moved by `launchpad demo clock`. CLI and Airflow read the same row, so the dispatcher sees the operator's "now". `demo_clock` creation is rejected in prod.
- **Guards** (unit-tested, in `launchpad.settings`): prod refuses virtual clocks, `LAUNCHPAD_FAULTS`, `token mint`, `demo clock`, endpoint overrides and `fixture-` credentials; demo/test refuse AWS credentials and non-allowlisted non-localhost CRM URLs. Every run and release manifest records `mode` and `build_id`; activation rejects a release produced in another mode.
- Compose profiles `demo` and `test` use separate project names, volumes and ports, and labels (`com.fdl.scope`), so resets of one never touch the other ([09](../09-deployment-and-infra.md) §1, §3.3). The live sandbox verification (A13) is `prod` mode against a sandbox account, not a fourth mode.

## Alternatives considered

- **Real wall clock with backdated fixtures**: weeks are fixed in the past; "now" would not match cutoffs and the demo would need hand edits. Rejected.
- **Patching time with libfaketime or container clock**: affects PG, Airflow and TLS in ways nobody can reason about, and cannot be shared between CLI and Airflow cleanly. Rejected.
- **Config flags per feature (`ENABLE_FAULTS`, `USE_MINIO`)**: many combinations, harder guard tests, easy to leave on in prod. Rejected for one mode switch.
- **Separate code paths or a demo fork**: duplicates logic, so tests would not cover the demo. Rejected.
- **Four modes (separate `sandbox`)**: adds a combination without a different behavior; sandbox only differs by credentials and URLs. Rejected.
- **`--mode` CLI flag**: allows prod commands to be pointed at demo data by accident, and the opposite. Rejected; mode comes only from the environment.

## Consequences

- Business code takes `Clock` and `Sleeper` as parameters; time-dependent code is testable and replay never reads wall time (invariant 3).
- Demo scripts must advance the clock explicitly; `demo clock` is documented in the demo script and shown in outputs (virtual "now" printed).
- A bad deployment is caught at startup (fail closed), which makes misconfiguration visible instead of silent.
- Every adapter combination per mode is covered by a small mode-matrix unit test; adding a port requires an ADR and a mode row.
- Demo security is weaker by design (fixture secrets, localhost binding, all-admin Airflow auth); this is why `demo` binds to 127.0.0.1 and refuses real AWS credentials.
