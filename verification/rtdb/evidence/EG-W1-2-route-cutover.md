# EG-W1 2-route-cutover

- SHA: `12f0bed9a9f349a248c157be41c6a9454279801e`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 31.3
- cargo: cargo 1.98.0-nightly (a335d47ff 2026-06-26)
- rustc: rustc 1.98.0-nightly (13f1859f2 2026-06-27)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/eg-multi-route-disk-aware-heavy.sh cargo check --locked -p rtdb-multi --features=dst --tests` (rust): exit 101
- `gate.py` exited 1. The invocation used `--range HEAD..HEAD`, `LANE=eg-multi-route`, `CARGO_TARGET_DIR` resolved from `$HOME/code/kernel-wave/targets/rtdb-t2`, `CARGO_BUILD_BUILD_DIR="$HOME/code/kernel-wave/targets/rtdb-t2/eg-multi-route-cutover-build"`, `CARGO_INCREMENTAL=0`, `CARGO_BUILD_JOBS=2`, `CARGO_PROFILE_DEV_DEBUG=0` and `CARGO_PROFILE_TEST_DEBUG=0`.
- `rtdb-index` reported 17 compiler errors before Cargo reached `rtdb-multi`.
- The errors include duplicate `decode_id`, imports from the private trie metadata module, persistent map calls to `values_mut`, incompatible position and error payload types, missing custody imports, and a moved custody occurrence.
- No test ran.
- Axioms: none.

Result: FAIL — the index dependency failed to compile.
