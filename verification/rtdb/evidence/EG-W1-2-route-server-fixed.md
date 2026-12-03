# EG-W1 2-route-server-fixed

- SHA: `a95745edbd4ae8e3dba03e4c5c5ed03f9510780a`
- Host: `sachas-mini-2.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 32.8
- cargo: cargo 1.98.0-nightly (a335d47ff 2026-06-26)
- rustc: rustc 1.98.0-nightly (13f1859f2 2026-06-27)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/eg-multi-route-disk-aware-heavy.sh cargo check --locked -p rtdb-multi --features=dst --tests` (rust): exit 101
- `gate.py` exited 1. The invocation used `--range HEAD..HEAD`, `LANE=eg-multi-route`, `CARGO_TARGET_DIR` resolved from `$HOME/code/kernel-wave/targets/rtdb-t2`, `CARGO_BUILD_BUILD_DIR="$HOME/code/kernel-wave/targets/rtdb-t2/eg-multi-route-cutover-build"`, `CARGO_INCREMENTAL=0`, `CARGO_BUILD_JOBS=2`, `CARGO_PROFILE_DEV_DEBUG=0` and `CARGO_PROFILE_TEST_DEBUG=0`.
- Cargo compiled through Server and checked the `rtdb-multi` library. The library test target stopped with three diagnostics in `cell/tests.rs`.
- Two `assert_eq!` messages treat the literal `Hot{itself}` as a format substitution. The pinned keeper API also retains `KeeperHint::incarnation` where the fixture names `database_id`.
- No test ran, including the edge and node-front tests.
- Axioms: none.

Result: FAIL — three Multi test fixture errors prevented a test-target compile.
