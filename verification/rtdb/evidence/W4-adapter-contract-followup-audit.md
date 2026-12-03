# W4 adapter-contract-followup-audit

- SHA: `0519c794f3ee69e7e069e815f164ac5c7235292e`
- Host: `sachas-mini-2.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 53.5
- cargo: cargo 1.98.0-nightly (a335d47ff 2026-06-26)
- rustc: rustc 1.98.0-nightly (13f1859f2 2026-06-27)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/code/lk-kernel-wave/heavy.sh cargo test --locked -p rtdb-tx --features= --lib adapter::tests` (rust): exit 0
  - Tests passed: 14
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/code/lk-kernel-wave/heavy.sh cargo check --locked -p rtdb-auth -p rtdb-config -p rtdb-conformance -p rtdb-ffi -p rtdb-filesystem-observer -p rtdb-flight-sql -p rtdb-kafka -p rtdb-metrics -p rtdb-pg-source -p rtdb-pgwire -p rtdb-query -p rtdb-replication -p rtdb-search -p rtdb-spatial -p rtdb-sql -p rtdb-vector --features=` (rust): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/code/lk-kernel-wave/heavy.sh cargo check --locked -p rtdb-db -p rtdb-multi -p rtdb-node -p rtdb-server -p rtdb-simulation --features=rtdb-db/dst,rtdb-node/multi,rtdb-server/multi` (rust): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/run_area.py --affected 'HEAD~5..HEAD'` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/shell_gate.py` (.): exit 0

Result: PASS
