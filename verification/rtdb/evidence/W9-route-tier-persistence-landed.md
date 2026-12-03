# W9 route-tier-persistence-landed

- SHA: `e57ca659bab046002c9986afd47dcb708a1aabe8`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 50.2
- cargo: cargo 1.94.1 (29ea6fb6a 2026-03-24)
- rustc: rustc 1.94.1 (e408947bf 2026-03-25)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/code/lk-kernel-wave/heavy.sh cargo test --locked -p rtdb-directory --features= --lib every_route_is_written_with_its_tier_and_one_without_reads_as_standard` (rust): exit 0
  - Tests passed: 1

Result: PASS
