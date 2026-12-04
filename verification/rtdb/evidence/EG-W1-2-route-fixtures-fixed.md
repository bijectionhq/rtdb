# EG-W1 2-route-fixtures-fixed

- SHA: `36075da06e18fcd0b1634caa2684fa763f16f25e`
- Host: `sachas-mini-2.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 49.3
- cargo: cargo 1.98.0-nightly (a335d47ff 2026-06-26)
- rustc: rustc 1.98.0-nightly (13f1859f2 2026-06-27)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/eg-multi-route-disk-aware-heavy.sh cargo check --locked -p rtdb-multi --features=dst --tests` (rust): exit 0
- `gate.py` exited 0. The invocation used `--range HEAD..HEAD`, `LANE=eg-multi-route`, `CARGO_TARGET_DIR` resolved from `$HOME/code/kernel-wave/targets/rtdb-t2`, `CARGO_BUILD_BUILD_DIR="$HOME/code/kernel-wave/targets/rtdb-t2/eg-multi-route-cutover-build"`, `CARGO_INCREMENTAL=0`, `CARGO_BUILD_JOBS=2`, `CARGO_PROFILE_DEV_DEBUG=0` and `CARGO_PROFILE_TEST_DEBUG=0`.
- The layer-4 Multi production and test targets compiled with `dst`, including the fixture fixes in `4f853912a8`.
- Axioms: none. This command checks compilation. The route regression verdict at the same pin is in `EG-W1-3-route-layer4-tests.md`.

Result: PASS
