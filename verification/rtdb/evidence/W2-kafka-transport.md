# W2 kafka-transport

- SHA: `1b722e5ddab88ded03ccae5d2aae1c23a3a8a1f9`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 50.4
- cargo: cargo 1.98.0-nightly (a335d47ff 2026-06-26)
- rustc: rustc 1.98.0-nightly (13f1859f2 2026-06-27)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/r-w2-per-command-heavy.sh cargo test --locked --config 'profile.w2-native.inherits="dev"' --config profile.w2-native.debug=0 --profile w2-native -p rtdb-kafka --no-default-features --features= --lib -- topic_config seal` (rust): exit 0
  - Tests passed: 16

Result: PASS
