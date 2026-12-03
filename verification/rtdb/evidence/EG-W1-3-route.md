# EG-W1 3-route

- SHA: `511b93929b25262a26c60d4bab4cc772022d03f6`
- Host: `sachas-mini-2.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- cargo: cargo 1.98.0-nightly (a335d47ff 2026-06-26)
- rustc: rustc 1.98.0-nightly (13f1859f2 2026-06-27)
- The registered `gate.py` steps used `--range HEAD..HEAD`, `LANE=eg-multi-route`, `CARGO_TARGET_DIR="$HOME/code/kernel-wave/targets/rtdb-t2"`, `CARGO_INCREMENTAL=0`, `CARGO_BUILD_JOBS=2`, `CARGO_PROFILE_DEV_DEBUG=0`, `CARGO_PROFILE_TEST_DEBUG=0`, and `RUST_TEST_THREADS=2`.
- `RTDB_HEAVY` used the local disk guard shown in the commands below, which acquires a slot through `~/code/lk-kernel-wave/heavy.sh` and checks the 30 GiB free-space floor.
- Follow-up commands set `RUST_MIN_STACK=16777216`, the production node worker stack size.

## Initial run

- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/eg-multi-route-disk-aware-heavy.sh cargo test --locked -p rtdb-multi --features=dst` (rust): exit 101
- `python3 verification/rtdb/gate.py EG-W1 3-route` exited 1.
- All 97 library tests passed. The binary unit target had zero tests.
- Eighteen cell tests passed, two were ignored, and six reported failures before a stack overflow aborted the target. One later case was unreached.

## Cell retry

- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/eg-multi-route-disk-aware-heavy.sh cargo test --locked -p rtdb-multi --features=dst --test cell -- --exact --nocapture dst::checkpoint_oracle::hosted_checkpoint_oracle_detects_and_reduces_committed_overtrim dst::hosted_corpus::hosted_corpus_replays_every_retained_protocol_edge dst::minority_outage_replays_across_processes dst::scheduled_hosted_handoff_replays_across_processes dst::warm_replica_dst::warm_replica_exact_reads_and_adoption_replay_across_processes signed_cell_crash_replay_is_stable warm_replica_drain_and_memory_pressure_eviction_fall_back_exact_reads_cleanly warm_replica_exact_reads_survive_logkeeper_and_writer_faults` (rust): exit 0
- `python3 verification/rtdb/gate.py EG-W1 3-route-cell-retry` exited 0.
- All eight selected cases passed, covering the six initial failures, the stack overflow and the unreached case.
- The first run and the retry account for all 28 cell cases, with 26 passes and two ignored cases.

## Remaining targets

- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/eg-multi-route-disk-aware-heavy.sh cargo test --locked -p rtdb-multi --features=dst --test cli --test flight_gateway --test footprint` (rust): exit 76
- `python3 verification/rtdb/gate.py EG-W1 3-route-remaining` exited 1 on its first attempt.
- The guard stopped the command at 29.15 GiB free while Cargo waited for its build directory lock, before any target ran.
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/eg-multi-route-disk-aware-heavy.sh cargo test --locked -p rtdb-multi --features=dst --test cli --test flight_gateway --test footprint` (rust): exit 101
- The first retry exited 1 in `gate.py` after the `openssl-sys` build script reported missing shared cache artifacts for `cc` and `pkg-config`. No tests ran.
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/eg-multi-route-disk-aware-heavy.sh cargo test --locked -p rtdb-multi --features=dst --test cli --test flight_gateway --test footprint` (rust): exit 76
- The second retry resolved `rtdb-t2` to the same cache at `rtdb-t3` for `CARGO_TARGET_DIR`.
- The command reached Cargo’s build directory lock, then the disk guard stopped it at 29.98 GiB free before any test started.
- `gate.py` exited 1.

- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/eg-multi-route-retry-before-tests.sh cargo test --locked -p rtdb-multi --features=dst --test cli --test flight_gateway --test footprint` (rust): exit 143
- The shared-cache run stopped during compilation at 29.85 GiB and then retried. The retry was cancelled in the queue before Cargo restarted. The registered gate exited 1. No test ran.

### Isolated build and CLI

- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/eg-multi-route-retry-before-tests.sh cargo test --locked -p rtdb-multi --features=dst --test cli --test flight_gateway --test footprint` (rust): exit 101
- `python3 verification/rtdb/gate.py EG-W1 3-route-remaining` exited 1.
- This run and the next set `CARGO_BUILD_BUILD_DIR="$HOME/code/kernel-wave/targets/rtdb-t2/eg-multi-route-build"` inside the assigned target cache.
- The CLI target reported seven passes and one failure. `hosted_roles_require_application_configuration_before_opening_resources` expected `--config is required`, while the `node` CLI reported `--cell-secret is required` first.
- Cargo stopped after the CLI target. The gate’s test counter excludes passes in a `FAILED` summary.
- The direct cutover at `d9fdf7d43d` removed this preview CLI target. This record preserves the result at the historical test SHA.

### Flight gateway and footprint

- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/eg-multi-route-retry-before-tests.sh cargo test --locked -p rtdb-multi --features=dst --no-fail-fast --test flight_gateway --test footprint` (rust): exit 0
- `python3 verification/rtdb/gate.py EG-W1 3-route-flight-footprint` exited 0.
- The host reported `sachas-mini.home` for this run.
- Five Flight gateway tests passed. The footprint target ran and reported its benchmark as ignored.

Across the listed runs, 135 tests passed, one failed, and three were ignored.
All unit and integration targets selected by `--features=dst` reported results.
The full command stopped before rustdoc, and the crate source contains no fenced doctest examples.
Axioms: none.

Result: FAIL — the historical CLI fixture failed.
