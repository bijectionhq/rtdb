# EG-W1 2-route-cutover-store-holds-fixed

- SHA: `37bc1499b4e9ea0ea7a4013b39332283cb6a6600`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 73.6
- cargo: cargo 1.98.0-nightly (a335d47ff 2026-06-26)
- rustc: rustc 1.98.0-nightly (13f1859f2 2026-06-27)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/eg-multi-route-disk-aware-heavy.sh cargo check --locked -p rtdb-multi --features=dst --tests` (rust): exit 101
- `gate.py` exited 1. The invocation used `--range HEAD..HEAD`, `LANE=eg-multi-route`, `CARGO_TARGET_DIR` resolved from `$HOME/code/kernel-wave/targets/rtdb-t2`, `CARGO_BUILD_BUILD_DIR="$HOME/code/kernel-wave/targets/rtdb-t2/eg-multi-route-cutover-build"`, `CARGO_INCREMENTAL=0`, `CARGO_BUILD_JOBS=2`, `CARGO_PROFILE_DEV_DEBUG=0` and `CARGO_PROFILE_TEST_DEBUG=0`.
- The pin includes the Store hold expiry repair `afd2d8b783`. Its earlier `retain` error did not recur.
- `rtdb-index` reported four E0599 diagnostics. `fold_meta/pins.rs` calls `retain` twice on a persistent ordered map. `head.rs` calls unavailable `LiveIndex::is_empty` and `TrieCatalog::with_fork_capped` methods.
- Cargo stopped before compiling `rtdb-multi`. No test ran.
- Axioms: none.

Result: FAIL — pin expiry and restore-head preparation failed to compile in Index.
