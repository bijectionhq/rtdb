# EG-W1 2-support

- SHA: `1390dd38d03fb7d20ece34084336d2e230eaf5da`
- Host: `sachas-mini-2.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 24.2
- cargo: cargo 1.98.0-nightly (a335d47ff 2026-06-26)
- rustc: rustc 1.98.0-nightly (13f1859f2 2026-06-27)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/eg-multi-agent-adapter.Xrf0tE/host-guard/heavy cargo check --locked -p rtdb-journal-logkeeper --features dst --tests` (rust): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/eg-multi-agent-adapter.Xrf0tE/host-guard/heavy cargo check --locked -p rtdb-simulation --features= --tests` (rust): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/eg-multi-agent-adapter.Xrf0tE/host-guard/heavy cargo check --locked -p rtdb-auth --features=` (rust): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/eg-multi-agent-adapter.Xrf0tE/host-guard/heavy cargo check --locked -p rtdb-pgwire --features=` (rust): exit 0

- Gate exit: 0.
- Axioms: none.
- The disk figure is the probe before the build wait. Each command rechecks available space after entering the machine semaphore and during execution.

Result: PASS
