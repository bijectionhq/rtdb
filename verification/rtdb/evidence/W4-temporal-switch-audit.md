# W4 temporal-switch-audit

- SHA: `21ca8fd2e124a8a616a915402a6c3e3f84cc8970`
- Host: `sachas-mini-2.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 30.3
- lean: Lean (version 4.35.0, arm64-apple-darwin24.6.0, commit eb6cafb7290e8bd5f2937522d8d804f58f02bafc, Release)
- cargo: cargo 1.98.0-nightly (a335d47ff 2026-06-26)
- rustc: rustc 1.98.0-nightly (13f1859f2 2026-06-27)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /usr/bin/env /Users/sachaichbiah/.elan/bin/lake +leanprover/lean4:v4.35.0 exe rtdb-oracle --emit temporal` (verification/rtdb): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized git diff --exit-code HEAD -- verification/traces/temporal.tsv` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /usr/bin/env cargo test --locked -p rtdb-tx --features= -- system_time supplied_time receipts retry adapter::tests grouped_budget_and_close_share_one_ordered_primary closure_scan empty_fact_marker_pages timed_store_pair_refuses_non_effects_and_companion_conflicts_without_staging` (rust): exit 0
  - Tests passed: 51
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /usr/bin/env cargo test --locked -p rtdb-temporal --features=` (rust): exit 0
  - Tests passed: 40
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /usr/bin/env cargo test --locked -p rtdb-maintenance --features= merge` (rust): exit 0
  - Tests passed: 31
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /usr/bin/env cargo check --locked -p rtdb-adapter -p rtdb-auth -p rtdb-config -p rtdb-conformance -p rtdb-ffi -p rtdb-filesystem-observer -p rtdb-flight-sql -p rtdb-index -p rtdb-kafka -p rtdb-maintenance -p rtdb-metrics -p rtdb-pg-source -p rtdb-pgwire -p rtdb-query -p rtdb-replication -p rtdb-search -p rtdb-spatial -p rtdb-sql -p rtdb-temporal -p rtdb-tx -p rtdb-vector --features=` (rust): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /usr/bin/env cargo check --locked -p rtdb-db -p rtdb-multi -p rtdb-node -p rtdb-server -p rtdb-simulation --features=rtdb-db/dst,rtdb-node/multi,rtdb-server/multi` (rust): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /usr/bin/env cargo clippy --no-deps --locked -p rtdb-temporal --features= -- -D clippy::disallowed_methods` (rust): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/run_area.py --affected 308f88b4f70d7b05ad982dafdc76ec91f6c42fb0..HEAD system_time temporal idempotency_window sql_resolution_candidate apply_before_observe interval_intersection ceiling temporal_admission` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/shell_gate.py` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/link/run.py --area temporal` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/link/run.py --area system_time` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/link/run.py --area idempotency_window` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/link/run.py --area sql_resolution_candidate` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/link/run.py --area apply_before_observe` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/link/run.py --area interval_intersection` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /usr/bin/env /Users/sachaichbiah/.elan/bin/lake +leanprover/lean4:v4.35.0 build RTDB.Core.History.Time RTDB.Core.Temporal RTDB.Repr.Temporal RTDB.Trace.Temporal` (verification/rtdb): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/.local/share/mise/installs/python/3.13/bin/python3 /Users/sachaichbiah/code/kernel-wave/r-w4-temporal/verification/rtdb/audit_axioms.py --module RTDB.Core.History.Time --module RTDB.Core.Temporal --module RTDB.Repr.Temporal --module RTDB.Trace.Temporal` (verification/rtdb): exit 0

Result: PASS
