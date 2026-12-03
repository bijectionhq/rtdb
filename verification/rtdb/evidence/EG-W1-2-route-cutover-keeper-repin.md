# EG-W1 2-route-cutover-keeper-repin

- SHA: `03b78a8de1e87ce439495e6b40db7675855ce999`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 83.2
- cargo: cargo 1.98.0-nightly (a335d47ff 2026-06-26)
- rustc: rustc 1.98.0-nightly (13f1859f2 2026-06-27)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/eg-multi-route-disk-aware-heavy.sh cargo check --locked -p rtdb-multi --features=dst --tests` (rust): exit 101
- `gate.py` exited 1. The invocation used `--range HEAD..HEAD`, `LANE=eg-multi-route`, `CARGO_TARGET_DIR` resolved from `$HOME/code/kernel-wave/targets/rtdb-t2`, `CARGO_BUILD_BUILD_DIR="$HOME/code/kernel-wave/targets/rtdb-t2/eg-multi-route-cutover-build"`, `CARGO_INCREMENTAL=0`, `CARGO_BUILD_JOBS=2`, `CARGO_PROFILE_DEV_DEBUG=0` and `CARGO_PROFILE_TEST_DEBUG=0`.
- The pin includes RTDB `a4870ba1fd` and locked Logkeeper `978bc8c8`.
- `rtdb-index` reported E0599 at `fold_meta/store_holds.rs:46` because its persistent ordered map has no `retain` method.
- Cargo stopped before compiling `rtdb-multi`. The run did not establish a verdict for the repinned Logkeeper dependency or execute any test.
- Axioms: none.

Result: FAIL — Store hold expiry failed to compile in Index.
