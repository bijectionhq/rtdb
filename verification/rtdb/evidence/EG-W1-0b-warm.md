# EG-W1 0b warm-replica fixture

- SHA: `05f8940354694a90552f5ddc31d41f6f847ece4b`
- Host: `sachas-mini-2.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 42.1
- cargo: cargo 1.98.0-nightly (a335d47ff 2026-06-26)
- rustc: rustc 1.98.0-nightly (13f1859f2 2026-06-27)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/eg-multi-agent-adapter.Xrf0tE/host-guard/heavy cargo test --locked -p rtdb-multi --features dst --test cell dynamic_protected_placement_scales_drains_and_recovers_active_writers` (rust): exit 0
  - Tests passed: 1

The zone-loss case passed in 15.72 seconds at the landed fixture commit.
The run used `CARGO_PROFILE_DEV_DEBUG=0` and `CARGO_PROFILE_TEST_DEBUG=0`.
The following signed custody command was stopped by the disk guard at 29.93 GiB. It exited 75 with zero tests run, and the outer `EG-W1 0b-agent` gate exited 1.
Axioms: none.

Result: PASS
