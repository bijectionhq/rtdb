---
name: rtdb-testing
description: RTDB Cargo testing rules — targeted crate tests, whole-system tests, deterministic seed replay, and black-box acceptance testing via rtdb-acceptance.
---

# Testing RTDB with Cargo

Interpret MUST, MUST NOT, SHOULD, SHOULD NOT, MAY per RFC 2119.

## Targeted verification

* Run only the Cargo tests that exercise your change:
  `cargo test --locked -p <crate> <filter>`
* Do not run `--workspace` test sweeps, long simulation sweeps, or benchmarks unless the task asks for them.
* Write regression tests in the same commit as the change they cover.
* Report anything you did not run as unverified; never describe unexecuted tests as passing.

## Test surfaces

* **Crate unit and integration tests** (`crates/<crate>/tests/`): test passive values, codecs, binders, planners, evaluators, and port contracts without assembling a full host process.
* **Whole-system and simulation tests** (`crates/host/tests/`): assemble processes through `rtdb_host::assemble`, inject deterministic effects and faults, and replay failures by seed.
* **Black-box acceptance tests** (`rtdb-acceptance`): drive the built `rtdb` binary black-box across the SQL (SLT corpus), client-driver, bitemporal history, recovery/lifecycle, and ingest tiers.

## Optional static checks

Use `dev/check-static.sh` for focused checks or `dev/lint-vocabulary.sh` for the full static suite. Neither is required to push.
