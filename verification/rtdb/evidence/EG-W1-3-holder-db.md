# EG-W1 3-holder-db

- SHA: `511b93929b25262a26c60d4bab4cc772022d03f6`
- Host: `sachas-mini-2.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 32.7
- Free disk at final semaphore admission: 52.22 GiB
- cargo: cargo 1.98.0-nightly (a335d47ff 2026-06-26)
- rustc: rustc 1.98.0-nightly (13f1859f2 2026-06-27)
- Axioms: none
- `BIJECTION_LOCAL_EXECUTION=owner-authorized CARGO_TARGET_DIR="$HOME/code/kernel-wave/targets/rtdb-t4" CARGO_BUILD_BUILD_DIR="$HOME/code/kernel-wave/targets/rtdb-t4/eg-multi-holder-build" CARGO_INCREMENTAL=0 CARGO_BUILD_JOBS=2 CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 RUST_MIN_STACK=16777216 RUST_TEST_THREADS=2 LANE=eg-multi-holder RTDB_HEAVY=/tmp/eg-multi-holder-disk.55mjeO8e/heavy python3 verification/rtdb/gate.py EG-W1 3-holder-db --range HEAD..HEAD --command 'cargo test --locked -p rtdb-db --features=dst'`: exit 0
- `git merge-base --is-ancestor 511b93929b25262a26c60d4bab4cc772022d03f6 origin/main`: exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/eg-multi-holder-disk.55mjeO8e/heavy cargo test --locked -p rtdb-db --features=dst` (rust): exit 0
  - Tests passed: 175

The unit suite passed 175 tests with one pre-existing ignored test that requires a generated exploration plan.
The same source initially overflowed the default test stack in the salvage regression.
The passing run uses the production worker stack size and lane-owned Cargo intermediates after two shared-target compilation failures.
The full log is `eg-multi-holder-EG-W1-3-db-511b93-isolated.log` in the lane reports directory.

Result: PASS
