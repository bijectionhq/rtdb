# EG-W1 2-route-tx-fixed

- SHA: `fd46647fd07081bded48e15444ee33d18993734e`
- Host: `sachas-mini-2.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 40.9
- cargo: cargo 1.98.0-nightly (a335d47ff 2026-06-26)
- rustc: rustc 1.98.0-nightly (13f1859f2 2026-06-27)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/eg-multi-route-disk-aware-heavy.sh cargo check --locked -p rtdb-multi --features=dst --tests` (rust): exit 101
- `gate.py` exited 1. The invocation used `--range HEAD..HEAD`, `LANE=eg-multi-route`, `CARGO_TARGET_DIR` resolved from `$HOME/code/kernel-wave/targets/rtdb-t2`, `CARGO_BUILD_BUILD_DIR="$HOME/code/kernel-wave/targets/rtdb-t2/eg-multi-route-cutover-build"`, `CARGO_INCREMENTAL=0`, `CARGO_BUILD_JOBS=2`, `CARGO_PROFILE_DEV_DEBUG=0` and `CARGO_PROFILE_TEST_DEBUG=0`.
- Cargo passed the prior Tx lifetime errors and stopped in `rtdb-db` with 28 compiler errors.
- The diagnostics cover root publication and fork-basis schemas, private Query and DB APIs, object-name keys, held views, purge guards, restore admission, erasure identities and token-key installation.
- The main branch subsequently replaced the gateway session and replay with the layer-4 edge at `c56a85b31c`. This check never reached `rtdb-multi` at the pinned pre-edge SHA. No test ran.
- Axioms: none.

Result: FAIL — `rtdb-db` failed to compile.
