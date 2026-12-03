# EG-W1 2-route-cutover-retry

- SHA: `b2b78d27cb9cad30e5649bcc44fa8816c0a9836b`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 68.4
- cargo: cargo 1.98.0-nightly (a335d47ff 2026-06-26)
- rustc: rustc 1.98.0-nightly (13f1859f2 2026-06-27)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/eg-multi-route-disk-aware-heavy.sh cargo check --locked -p rtdb-multi --features=dst --tests` (rust): exit 101
- `gate.py` exited 1. The invocation used `--range HEAD..HEAD`, `LANE=eg-multi-route`, `CARGO_TARGET_DIR` resolved from `$HOME/code/kernel-wave/targets/rtdb-t2`, `CARGO_BUILD_BUILD_DIR="$HOME/code/kernel-wave/targets/rtdb-t2/eg-multi-route-cutover-build"`, `CARGO_INCREMENTAL=0`, `CARGO_BUILD_JOBS=2`, `CARGO_PROFILE_DEV_DEBUG=0` and `CARGO_PROFILE_TEST_DEBUG=0`.
- `rtdb-crypt` reported E0034 at `bucket/file.rs:213` because `std::io::Read` and `std::io::Write` both supply `by_ref` for `File`.
- Cargo stopped before reaching `rtdb-multi`. No test ran.
- Main subsequently disambiguated the read in `c3383c3eca`, which this pin predates.
- Axioms: none.

Result: FAIL — the crypt dependency failed to compile.
