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

## Choose what a simulation should reach next

`python3 -B verification/rtdb/dst_shell_map.py` ranks the code that no proof covers by how little the simulations put it under fault.
Its targets are the reviewed shells of `verification/rtdb/census-classified.tsv` and the functions that Verus takes without a proof.
It follows calls by name from each harness of `verification/rtdb/dst-shell-map.json`.
It reads source and measures nothing: `mapped` says that a call path exists from a harness with that fault, not that a seed took it or that the fault fell there.

* `unreached`: no call path from any harness.
* `guessed`: only through a method call whose receiver the names do not settle.
* `unfaulted`: reached, but by no harness that injects a fault that the target handles.
* `partial`: reached under some of the faults that it handles.
* `mapped`: reached under each fault that it handles, or it handles none.

The faults are `crash_disk`, `clock`, `network_wire`, `key_erasure` and `concurrent_retry`.

* Start with `--uncovered` for code that no simulation calls, or `--by-fault-class` for code that is reached without its fault.
* Read the target and `--why PATH::FN` before you write anything. The words of a function choose its faults, so some rows ask for a fault that cannot occur there.
* The simulations run real Logkeeper keepers. Join a checkout with `--with ../logkeeper` to rank its shells with these harnesses too.
* Many crates also have unit tests with one planned fault. They are not simulations, so the map does not count them: search the module for `FaultPlan` first.
* A new simulation, or a new way to inject a fault, needs an entry in `dst-shell-map.json`. A simulation file without an entry counts from its test functions, with a note that asks for the entry. `--check` refuses an injector that no harness reaches.

## Optional static checks

Use `dev/check-static.sh` for focused checks or `dev/lint-vocabulary.sh` for the full static suite. Neither is required to push.
