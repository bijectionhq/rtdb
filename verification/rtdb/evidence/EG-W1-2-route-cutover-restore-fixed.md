# EG-W1 2-route-cutover-restore-fixed

- SHA: `f7f6db3f61e4c34b8a838ddae520b6c6b9b604ea`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 60.2
- cargo: cargo 1.98.0-nightly (a335d47ff 2026-06-26)
- rustc: rustc 1.98.0-nightly (13f1859f2 2026-06-27)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/eg-multi-route-disk-aware-heavy.sh cargo check --locked -p rtdb-multi --features=dst --tests` (rust): exit 101
- `gate.py` exited 1. The invocation used `--range HEAD..HEAD`, `LANE=eg-multi-route`, `CARGO_TARGET_DIR` resolved from `$HOME/code/kernel-wave/targets/rtdb-t2`, `CARGO_BUILD_BUILD_DIR="$HOME/code/kernel-wave/targets/rtdb-t2/eg-multi-route-cutover-build"`, `CARGO_INCREMENTAL=0`, `CARGO_BUILD_JOBS=2`, `CARGO_PROFILE_DEV_DEBUG=0` and `CARGO_PROFILE_TEST_DEBUG=0`.
- The pin includes the Index restore and pin expiry repair `8beb6fa832`. Cargo proceeded through Index and Maintenance and reached pinned Logkeeper `eb4f9aa2` without reporting those earlier errors.
- `rtdb-directory` reported E0255 at `src/lib.rs:123`. The legacy `DueKind` declaration collides with the re-export from `registers`.
- Main subsequently removed the legacy declaration in `7bfca549c0`. Cargo stopped before compiling `rtdb-multi` at the tested pin, and no test ran.
- Axioms: none.

Result: FAIL — Directory's legacy and replacement types collided.
