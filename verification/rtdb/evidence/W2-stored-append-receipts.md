# W2 stored-append-receipts

- SHA: `7887db34b115f5ce5daa257fd78bcdd1a8f91e2a`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 41.7
- cargo: cargo 1.98.0-nightly (a335d47ff 2026-06-26)
- rustc: rustc 1.98.0-nightly (13f1859f2 2026-06-27)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/r-w2-per-command-heavy.sh cargo test --locked --config 'profile.w2-native.inherits="dev"' --config profile.w2-native.debug=0 --profile w2-native -p rtdb-storage --features= --lib -- a_stored_append_receipt sealing_byte_path_attests` (rust): exit 0
  - Tests passed: 2
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/r-w2-per-command-heavy.sh cargo test --locked --config 'profile.w2-native.inherits="dev"' --config profile.w2-native.debug=0 --profile w2-native -p rtdb-kafka --no-default-features --features= --test log kafka_stored_append_returns` (rust): exit 0
  - Tests passed: 1

Result: PASS
