# W2 post-fold-kafka-transport

- SHA: `3c84e136abec40870e7b5b28aa4118f0fe4f3085`
- Host: `sachas-mini-2.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 48.0
- cargo: cargo 1.98.0-nightly (a335d47ff 2026-06-26)
- rustc: rustc 1.98.0-nightly (13f1859f2 2026-06-27)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/r-w2-per-command-heavy.sh cargo test --locked --config 'profile.w2-native.inherits="dev"' --config profile.w2-native.debug=0 --profile w2-native -p rtdb-kafka --no-default-features --features= --lib -- topic_config seal trim::tests kafka_barrier` (rust): exit 0
  - Tests passed: 24

Result: PASS
