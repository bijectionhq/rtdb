# EG-W1 2-route-cutover-lock-fixed

- SHA: `af63b4f658ba15c0c003918dac9ef11a9e4eef58`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 45.5
- cargo: cargo 1.98.0-nightly (a335d47ff 2026-06-26)
- rustc: rustc 1.98.0-nightly (13f1859f2 2026-06-27)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/eg-multi-route-disk-aware-heavy.sh cargo check --locked -p rtdb-multi --features=dst --tests` (rust): exit 101
- `gate.py` exited 1. The invocation used `--range HEAD..HEAD`, `LANE=eg-multi-route`, `CARGO_TARGET_DIR` resolved from `$HOME/code/kernel-wave/targets/rtdb-t2`, `CARGO_BUILD_BUILD_DIR="$HOME/code/kernel-wave/targets/rtdb-t2/eg-multi-route-cutover-build"`, `CARGO_INCREMENTAL=0`, `CARGO_BUILD_JOBS=2`, `CARGO_PROFILE_DEV_DEBUG=0` and `CARGO_PROFILE_TEST_DEBUG=0`.
- Cargo resolved the lockfile and proceeded past the previous Index and Crypt errors.
- `rtdb-maintenance` stopped with E0277 and E0599 at `key_tables.rs:76`. Its conversion iterator provides owned `publication::File` items where `ObjectRef::try_from` accepts borrowed items.
- Cargo stopped before reaching `rtdb-multi`. No test ran.
- Axioms: none.

Result: FAIL — the maintenance dependency failed to compile.
