# W9 p4-member-format-floor

- SHA: `d3f5660bc6c8134e5db129868a865e7b7ec8b1ad`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 77.8
- cargo: cargo 1.94.1 (29ea6fb6a 2026-03-24)
- rustc: rustc 1.94.1 (e408947bf 2026-03-25)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/code/lk-kernel-wave/heavy.sh cargo test --locked -p rtdb-directory --features dynamodb the_format_gate_opens_only_as_far_as_every_unexpired_member_reads` (rust): exit 0
  - Tests passed: 1
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/code/lk-kernel-wave/heavy.sh cargo test --locked -p rtdb-directory --features dynamodb a_member_is_a_candidate_for_every_floor_up_to_what_it_reads` (rust): exit 0
  - Tests passed: 1

Result: PASS
