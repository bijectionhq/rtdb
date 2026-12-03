# W5 maintenance-compaction-native-landed

- SHA: `40a1f6a8c4b0470de7f9c75fbaef8c73b6876bfb`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 42.1
- cargo: cargo 1.98.0-nightly (a335d47ff 2026-06-26)
- rustc: rustc 1.98.0-nightly (13f1859f2 2026-06-27)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/rtdb-w5-heavy-when-room.sh cargo test --locked -p rtdb-maintenance --features= --test jobs compact_jobs_leave_tainted_inputs` (rust): exit 0
  - Tests passed: 1
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/rtdb-w5-heavy-when-room.sh cargo test --locked -p rtdb-maintenance --features= compact` (rust): exit 0
  - Tests passed: 27
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/rtdb-w5-heavy-when-room.sh cargo test --locked -p rtdb-maintenance --features= layout` (rust): exit 0
  - Tests passed: 4
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/rtdb-w5-heavy-when-room.sh cargo test --locked -p rtdb-maintenance --features= refinement` (rust): exit 0
  - Tests passed: 2

Result: PASS
