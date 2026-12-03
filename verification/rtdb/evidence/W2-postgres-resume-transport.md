# W2 postgres-resume-transport

- SHA: `8966ab60a3cef7d1f618b5e9e3d9c0ff4a2721f6`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 44.5
- cargo: cargo 1.98.0-nightly (a335d47ff 2026-06-26)
- rustc: rustc 1.98.0-nightly (13f1859f2 2026-06-27)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/r-w2-per-command-heavy.sh cargo test --locked --config 'profile.w2-native.inherits="dev"' --config profile.w2-native.debug=0 --profile w2-native -p rtdb-pg-source --no-default-features --features= --lib -- resume write_feedback` (rust): exit 0
  - Tests passed: 4

Result: PASS
