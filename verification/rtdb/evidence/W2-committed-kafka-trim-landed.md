# W2 committed-kafka-trim-landed

- SHA: `70567fdb505a474fbd3c07792946572e7901d946`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 46.9
- cargo: cargo 1.98.0-nightly (a335d47ff 2026-06-26)
- rustc: rustc 1.98.0-nightly (13f1859f2 2026-06-27)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/r-w2-per-command-heavy.sh cargo test --locked --config 'profile.w2-native.inherits="dev"' --config profile.w2-native.debug=0 --profile w2-native -p rtdb-kafka --no-default-features --features= --lib -- topic_config seal trim::tests kafka_barrier_producer_refuses_ordinary_appends_on_a_read_only_replica` (rust): exit 101
  - Tests passed: 0

Result: FAIL — command exited 101
