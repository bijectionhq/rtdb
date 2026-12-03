# W3 arrow-free-reclaim-profile

- SHA: `25b83a32a0b4865827d9ed87653da86695c47605`
- Host: `sachas-mini-2.home`
- Range: `HEAD..HEAD`
- Worktree changes: Reclaim manifest opt-out and dependency regression from `a9da28222e6b5dc00f6b53234fb8bd42bcb408d8`.
- free_disk_gib: 30.3
- cargo: cargo 1.98.0-nightly (a335d47ff 2026-06-26)
- rustc: rustc 1.98.0-nightly (13f1859f2 2026-06-27)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /usr/bin/env cargo test --locked -p rtdb-reclaim --features=` (rust): exit 0
  - Tests passed: 35

Result: PASS
