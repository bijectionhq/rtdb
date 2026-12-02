# W2 transport-preview

- SHA: `a6d894af3e54925e198a7ab76f0341175796771a`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 136.6
- cargo: cargo 1.98.0-nightly (a335d47ff 2026-06-26)
- rustc: rustc 1.98.0-nightly (13f1859f2 2026-06-27)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /usr/bin/env cargo test --locked -p rtdb-format --features= --lib envelope_chained` (rust): exit 0
  - Tests passed: 5
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /usr/bin/env cargo test --locked -p rtdb-format --features= --lib envelope_kafka_barrier` (rust): exit 0
  - Tests passed: 1
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /usr/bin/env cargo test --locked -p rtdb-storage --features= --lib sealing_byte_path_replays_local_frames_with_the_stored_frame_digest` (rust): exit 0
  - Tests passed: 1
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /usr/bin/env cargo test --locked -p rtdb-kafka --features= --lib topic_config` (rust): exit 0
  - Tests passed: 3
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /usr/bin/env cargo test --locked -p rtdb-kafka --features= --test log kafka_barrier_reads_back` (rust): exit 0
  - Tests passed: 1
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /usr/bin/env cargo test --locked -p rtdb-kafka --features= --test log shared_log_kafka_durable_delivery` (rust): exit 0
  - Tests passed: 1
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /usr/bin/env cargo test --locked -p rtdb-replication --features= --lib fold_` (rust): exit 0
  - Tests passed: 2
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /usr/bin/env cargo test --locked -p rtdb-replication --features= --lib db_op` (rust): exit 0
  - Tests passed: 3

Result: PASS
