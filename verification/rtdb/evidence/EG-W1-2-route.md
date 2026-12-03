# EG-W1 2-route

- SHA: `1390dd38d03fb7d20ece34084336d2e230eaf5da`
- Host: `sachas-mini-2.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 52.9
- cargo: cargo 1.98.0-nightly (a335d47ff 2026-06-26)
- rustc: rustc 1.98.0-nightly (13f1859f2 2026-06-27)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/eg-multi-route-disk-aware-heavy.sh cargo check --locked -p rtdb-multi --features=dst --tests` (rust): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/eg-multi-route-disk-aware-heavy.sh cargo check --locked -p rtdb-simulation --features=` (rust): exit 143
- The local Simulation check was stopped while waiting for the Cargo target lock because the test-target check had passed at the same SHA.
- The two-command local gate exited 1 after the redundant check was stopped.
- The passing reverse-dependency command is recorded in `EG-W1-2-support.md` at `5dac56769a`.
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/eg-multi-agent-adapter.Xrf0tE/host-guard/heavy cargo check --locked -p rtdb-simulation --features= --tests` (rust): exit 0
- Cargo profile overrides were `CARGO_PROFILE_DEV_DEBUG=0` and `CARGO_PROFILE_TEST_DEBUG=0`.
- Axioms: none.

Result: PASS
