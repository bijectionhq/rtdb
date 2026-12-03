# EG-W1 2-route-layer4-edge

- SHA: `87f8dc784920c19f8cb58ba083b28de240674e3b`
- Host: `sachas-mini-2.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 37.2
- cargo: cargo 1.98.0-nightly (a335d47ff 2026-06-26)
- rustc: rustc 1.98.0-nightly (13f1859f2 2026-06-27)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/eg-multi-route-disk-aware-heavy.sh cargo check --locked -p rtdb-multi --features=dst --tests` (rust): exit 101
- `gate.py` exited 1. The invocation used `--range HEAD..HEAD`, `LANE=eg-multi-route`, `CARGO_TARGET_DIR` resolved from `$HOME/code/kernel-wave/targets/rtdb-t2`, `CARGO_BUILD_BUILD_DIR="$HOME/code/kernel-wave/targets/rtdb-t2/eg-multi-route-cutover-build"`, `CARGO_INCREMENTAL=0`, `CARGO_BUILD_JOBS=2`, `CARGO_PROFILE_DEV_DEBUG=0` and `CARGO_PROFILE_TEST_DEBUG=0`.
- The pin includes the layer-4 edge `c56a85b31c` and the DB compile repairs. Cargo proceeded past the preceding DB errors.
- `rtdb-node` reported 36 errors involving custody release and coverage APIs, compaction and derived indices, Store size reads, driver metrics and a Default serving lifetime.
- Cargo stopped before compiling `rtdb-multi`. The layer-4 ingress and node-front tests did not run.
- Axioms: none.

Result: FAIL — the Node dependency failed to compile.
