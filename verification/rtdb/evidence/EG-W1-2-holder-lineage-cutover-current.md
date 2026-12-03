# EG-W1 2-holder-lineage-cutover-current

- SHA: `1e9379da9885e4019f77800d596dcec805ee6e19`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 40.3
- cargo: cargo 1.98.0-nightly (a335d47ff 2026-06-26)
- rustc: rustc 1.98.0-nightly (13f1859f2 2026-06-27)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/eg-multi-holder-disk.55mjeO8e/heavy cargo check --locked -p rtdb-lineage --features= --tests` (rust): exit 0

- Invocation: `BIJECTION_LOCAL_EXECUTION=owner-authorized CARGO_TARGET_DIR="$HOME/code/kernel-wave/targets/rtdb-t4" CARGO_BUILD_BUILD_DIR="$HOME/code/kernel-wave/targets/rtdb-t4/eg-multi-holder-lineage-cutover-build" CARGO_INCREMENTAL=0 CARGO_BUILD_JOBS=2 CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 LANE=eg-multi-holder RTDB_HEAVY=/tmp/eg-multi-holder-disk.55mjeO8e/heavy python3 verification/rtdb/gate.py EG-W1 2-holder-lineage-cutover-current --range HEAD..HEAD --command 'cargo check --locked -p rtdb-lineage --features= --tests'`: exit 0.
- Cargo finished checking `rtdb-directory` and `rtdb-lineage`. The check ran no tests. Axioms: none.

Result: PASS
