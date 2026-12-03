# W2 barrier-topic-role-landed

- SHA: `bf568f8737e2ecdf3500c9dceec5822150c2f2d6`
- Host: `sachas-mini-2.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 45.5
- cargo: cargo 1.98.0-nightly (a335d47ff 2026-06-26)
- rustc: rustc 1.98.0-nightly (13f1859f2 2026-06-27)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 /tmp/r-w2-allium-compare.py /tmp/r-w2-allium-skills.KwYDwn/allium a1f218c539` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/r-w2-per-command-heavy.sh cargo test --locked --config 'profile.w2-native.inherits="dev"' --config profile.w2-native.debug=0 --profile w2-native -p rtdb-kafka --no-default-features --features= --lib -- topic_config_default_openers_refuse_weak_acks kafka_barrier_refuses_a_source_journal_before_append kafka_barrier_producer_refuses_ordinary_appends_on_a_read_only_replica` (rust): exit 101
  - Tests passed: 0

Result: FAIL — command exited 101
