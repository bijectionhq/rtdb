# W7 authenticated-erasure-image

- SHA: `4d5dd3bbf7bf1fa3e8b39bf6b317cb95303ea998`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 32.5
- cargo: cargo 1.98.0-nightly (a335d47ff 2026-06-26)
- rustc: rustc 1.98.0-nightly (13f1859f2 2026-06-27)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /usr/bin/env cargo test --locked -p rtdb-storage --lib reclaim::erase:: --features=` (rust): exit 0
  - Tests passed: 4
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /usr/bin/env cargo check --locked -p rtdb-replication --features=` (rust): exit 0

Result: PASS
