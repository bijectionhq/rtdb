# EG-W1 2-route-node-fixed

- SHA: `a8570986f6312d5b81edde79b7605e1bf145b030`
- Host: `sachas-mini-2.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 31.5
- cargo: cargo 1.98.0-nightly (a335d47ff 2026-06-26)
- rustc: rustc 1.98.0-nightly (13f1859f2 2026-06-27)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/eg-multi-route-disk-aware-heavy.sh cargo check --locked -p rtdb-multi --features=dst --tests` (rust): exit 101
- `gate.py` exited 1. The invocation used `--range HEAD..HEAD`, `LANE=eg-multi-route`, `CARGO_TARGET_DIR` resolved from `$HOME/code/kernel-wave/targets/rtdb-t2`, `CARGO_BUILD_BUILD_DIR="$HOME/code/kernel-wave/targets/rtdb-t2/eg-multi-route-cutover-build"`, `CARGO_INCREMENTAL=0`, `CARGO_BUILD_JOBS=2`, `CARGO_PROFILE_DEV_DEBUG=0` and `CARGO_PROFILE_TEST_DEBUG=0`.
- Cargo proceeded past the previous Node diagnostics. `rtdb-server` stopped at `runtime.rs:191` on E0609 for the removed `ReplicationConfig::deferred_checkpoints` field.
- Main subsequently removed the obsolete setting in `63124f7a26`.
- Cargo stopped before compiling `rtdb-multi`. No test ran.
- Axioms: none.

Result: FAIL — the Server dependency failed to compile.
