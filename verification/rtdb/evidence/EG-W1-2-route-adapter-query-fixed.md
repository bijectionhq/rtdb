# EG-W1 2-route-adapter-query-fixed

- SHA: `e4e8619feb335c0d2739c50ced197e9e2a3af096`
- Host: `sachas-mini-2.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 44.9
- cargo: cargo 1.98.0-nightly (a335d47ff 2026-06-26)
- rustc: rustc 1.98.0-nightly (13f1859f2 2026-06-27)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/eg-multi-route-disk-aware-heavy.sh cargo check --locked -p rtdb-multi --features=dst --tests` (rust): exit 101
- `gate.py` exited 1. The invocation used `--range HEAD..HEAD`, `LANE=eg-multi-route`, `CARGO_TARGET_DIR` resolved from `$HOME/code/kernel-wave/targets/rtdb-t2`, `CARGO_BUILD_BUILD_DIR="$HOME/code/kernel-wave/targets/rtdb-t2/eg-multi-route-cutover-build"`, `CARGO_INCREMENTAL=0`, `CARGO_BUILD_JOBS=2`, `CARGO_PROFILE_DEV_DEBUG=0` and `CARGO_PROFILE_TEST_DEBUG=0`.
- The earlier journal adapter and Query join reborrow diagnostics did not recur before Cargo stopped.
- `rtdb-tx` reported three lifetime diagnostics in `adapter.rs:173,177,190` for the borrowed-key helpers in `Submit::keys` and its returned iterator.
- Main subsequently added the borrowed-key repair `b3e91a5d18`. Cargo stopped before compiling `rtdb-multi` at the tested pin, and no test ran.
- Axioms: none.

Result: FAIL — the transaction adapter failed to compile.
