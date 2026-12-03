# EG-W1 2-route-fold-fixed

- SHA: `3c84e136abec40870e7b5b28aa4118f0fe4f3085`
- Host: `sachas-mini-2.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 49.1
- cargo: cargo 1.98.0-nightly (a335d47ff 2026-06-26)
- rustc: rustc 1.98.0-nightly (13f1859f2 2026-06-27)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/eg-multi-route-disk-aware-heavy.sh cargo check --locked -p rtdb-multi --features=dst --tests` (rust): exit 101
- `gate.py` exited 1. The invocation used `--range HEAD..HEAD`, `LANE=eg-multi-route`, `CARGO_TARGET_DIR` resolved from `$HOME/code/kernel-wave/targets/rtdb-t2`, `CARGO_BUILD_BUILD_DIR="$HOME/code/kernel-wave/targets/rtdb-t2/eg-multi-route-cutover-build"`, `CARGO_INCREMENTAL=0`, `CARGO_BUILD_JOBS=2`, `CARGO_PROFILE_DEV_DEBUG=0` and `CARGO_PROFILE_TEST_DEBUG=0`.
- The Fold lifetime and Query IID diagnostics from earlier checks did not recur at this pin.
- `rtdb-journal-logkeeper` reported five errors against Logkeeper `dda679a9` for missing `checkpoint` and `durable` fields, an omitted `RootBasis::lost` argument, and unhandled log refusal variants.
- `rtdb-query` concurrently reported five statistics reborrow errors in `optimize.rs`. Cargo stopped before compiling `rtdb-multi`. No test ran.
- Main subsequently added the adapter repair `f6e7e120d4` and Query reborrow fix `6c152f80ed`.
- Axioms: none.

Result: FAIL — the journal adapter and Query dependencies failed to compile.
