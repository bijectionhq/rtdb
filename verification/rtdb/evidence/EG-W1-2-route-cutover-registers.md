# EG-W1 2-route-cutover-registers

- SHA: `d867d3be8284537bba844f7a6faa4e2b5b861dcd`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 48.0
- cargo: cargo 1.98.0-nightly (a335d47ff 2026-06-26)
- rustc: rustc 1.98.0-nightly (13f1859f2 2026-06-27)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/eg-multi-route-disk-aware-heavy.sh cargo check --locked -p rtdb-multi --features=dst --tests` (rust): exit 101
- `gate.py` exited 1. The invocation used `--range HEAD..HEAD`, `LANE=eg-multi-route`, `CARGO_TARGET_DIR` resolved from `$HOME/code/kernel-wave/targets/rtdb-t2`, `CARGO_BUILD_BUILD_DIR="$HOME/code/kernel-wave/targets/rtdb-t2/eg-multi-route-cutover-build"`, `CARGO_INCREMENTAL=0`, `CARGO_BUILD_JOBS=2`, `CARGO_PROFILE_DEV_DEBUG=0` and `CARGO_PROFILE_TEST_DEBUG=0`.
- The pin includes the Directory and Multi register cutovers `7bfca549c0`, `7bca759ca0` and `1655a797da`.
- Cargo refused dependency resolution under `--locked`. The Directory, Lineage and Multi manifest changes remove dependencies and features whose entries still appear in `Cargo.lock`.
- No crate compiled and no test ran.
- Axioms: none.

Result: FAIL — the registers cutover needs a synchronized Rust lockfile.
