# W4 timed-cutoff-audit

- SHA: `218352096a761101b9c03705d01848f83a887ab5`
- Host: `sachas-mini-2.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 38.5
- cargo: cargo 1.98.0-nightly (a335d47ff 2026-06-26)
- rustc: rustc 1.98.0-nightly (13f1859f2 2026-06-27)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /usr/bin/env cargo test --locked -p rtdb-types --features= --lib timed_journal_cutoff_requires_positive_time_and_nonzero_certificate` (rust): exit 0
  - Tests passed: 1
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /usr/bin/env cargo check --locked -p rtdb-adapter -p rtdb-auth -p rtdb-azure -p rtdb-columnar -p rtdb-config -p rtdb-conformance -p rtdb-crypt -p rtdb-directory -p rtdb-expr -p rtdb-ffi -p rtdb-filesystem-observer -p rtdb-flight-sql -p rtdb-fold -p rtdb-format -p rtdb-gcs -p rtdb-index -p rtdb-java-date -p rtdb-kafka -p rtdb-keystore-file -p rtdb-lineage -p rtdb-maintenance -p rtdb-metrics -p rtdb-pg-codec -p rtdb-pg-source -p rtdb-pgwire -p rtdb-plan -p rtdb-query -p rtdb-reclaim -p rtdb-replication -p rtdb-s3 -p rtdb-search -p rtdb-spatial -p rtdb-sql -p rtdb-storage -p rtdb-store -p rtdb-temporal -p rtdb-tenure -p rtdb-tls -p rtdb-trie -p rtdb-tx -p rtdb-vector -p rtdb-xtql --features=` (rust): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /usr/bin/env cargo check --locked -p rtdb-db -p rtdb-multi -p rtdb-node -p rtdb-server -p rtdb-simulation --features=rtdb-db/dst,rtdb-node/multi,rtdb-server/multi` (rust): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/run_area.py --affected 'HEAD^..HEAD'` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/shell_gate.py` (.): exit 0

Result: PASS
