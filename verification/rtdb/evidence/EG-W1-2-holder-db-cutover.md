# EG-W1 2-holder-db-cutover

- SHA: `d328e150600cae4747dccc452b27ef4abb962968`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 67.7
- cargo: cargo 1.98.0-nightly (a335d47ff 2026-06-26)
- rustc: rustc 1.98.0-nightly (13f1859f2 2026-06-27)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/eg-multi-holder-disk.55mjeO8e/heavy cargo check --locked -p rtdb-db --features=dst --tests` (rust): exit 101

- Invocation: `BIJECTION_LOCAL_EXECUTION=owner-authorized CARGO_TARGET_DIR="$HOME/code/kernel-wave/targets/rtdb-t4" CARGO_BUILD_BUILD_DIR="$HOME/code/kernel-wave/targets/rtdb-t4/eg-multi-holder-db-cutover-build" CARGO_INCREMENTAL=0 CARGO_BUILD_JOBS=2 CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 LANE=eg-multi-holder RTDB_HEAVY=/tmp/eg-multi-holder-disk.55mjeO8e/heavy python3 verification/rtdb/gate.py EG-W1 2-holder-db-cutover --range HEAD..HEAD --command 'cargo check --locked -p rtdb-db --features=dst --tests'`: exit 1.
- Cargo stopped in `rtdb-crypt` before compiling `rtdb-db`. `crates/crypt/src/bucket/file.rs:213` produced `E0034` because `std::io::Read` and `std::io::Write` both provide `File::by_ref`.
- No test ran. Axioms: none.

Result: FAIL — command exited 101
