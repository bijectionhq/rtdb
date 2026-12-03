# EG-W1 2-route-registers-locked

- SHA: `ddf7b6acbe8ceb10f251e54ac1f979b4360e437f`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 47.9
- cargo: cargo 1.98.0-nightly (a335d47ff 2026-06-26)
- rustc: rustc 1.98.0-nightly (13f1859f2 2026-06-27)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/eg-multi-route-disk-aware-heavy.sh cargo check --locked -p rtdb-multi --features=dst --tests` (rust): exit 101
- `gate.py` exited 1. The invocation used `--range HEAD..HEAD`, `LANE=eg-multi-route`, `CARGO_TARGET_DIR` resolved from `$HOME/code/kernel-wave/targets/rtdb-t2`, `CARGO_BUILD_BUILD_DIR="$HOME/code/kernel-wave/targets/rtdb-t2/eg-multi-route-cutover-build"`, `CARGO_INCREMENTAL=0`, `CARGO_BUILD_JOBS=2`, `CARGO_PROFILE_DEV_DEBUG=0` and `CARGO_PROFILE_TEST_DEBUG=0`.
- Cargo resolved the refreshed lockfile and proceeded through Directory without the previous duplicate type diagnostic.
- `rtdb-query` reported E0308 at `src/owned_relation.rs:266`. The IID derivation call supplies `&EntityIdRef<'_>` where `IidDeriver::of` takes `&EntityId`.
- Cargo stopped before compiling `rtdb-multi`. No test ran.
- Axioms: none.

Result: FAIL — the Query IID derivation call failed to compile.
