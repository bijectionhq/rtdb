# W4 transact-carve-audit

- SHA: `c2b94a28583b260fb386ff33109056e0cb8e36ff`
- Host: `sachas-mini-2.home`
- Range: `aad4594209^..c2b94a2858`
- Worktree changes: none
- free_disk_gib: 33.1
- cargo: cargo 1.98.0-nightly (a335d47ff 2026-06-26)
- rustc: rustc 1.98.0-nightly (13f1859f2 2026-06-27)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/code/lk-kernel-wave/heavy.sh cargo test --locked -p rtdb-tx --features= --lib receipt` (rust): exit 0
  - Tests passed: 38
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/code/lk-kernel-wave/heavy.sh cargo test --locked -p rtdb-tx --features= --lib logical_fact_close_keeps_its_first_position_and_cannot_be_substituted` (rust): exit 0
  - Tests passed: 1
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/code/lk-kernel-wave/heavy.sh cargo check --locked -p rtdb-auth --features=` (rust): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/code/lk-kernel-wave/heavy.sh cargo check --locked -p rtdb-config --features=` (rust): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/code/lk-kernel-wave/heavy.sh cargo check --locked -p rtdb-conformance --features=` (rust): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/code/lk-kernel-wave/heavy.sh cargo check --locked -p rtdb-db --features=dst` (rust): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/code/lk-kernel-wave/heavy.sh cargo check --locked -p rtdb-ffi --features=` (rust): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/code/lk-kernel-wave/heavy.sh cargo check --locked -p rtdb-filesystem-observer --features=` (rust): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/code/lk-kernel-wave/heavy.sh cargo check --locked -p rtdb-flight-sql --features=` (rust): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/code/lk-kernel-wave/heavy.sh cargo check --locked -p rtdb-kafka --features=` (rust): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/code/lk-kernel-wave/heavy.sh cargo check --locked -p rtdb-metrics --features=` (rust): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/code/lk-kernel-wave/heavy.sh cargo check --locked -p rtdb-multi --features=` (rust): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/code/lk-kernel-wave/heavy.sh cargo check --locked -p rtdb-node --features=multi` (rust): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/code/lk-kernel-wave/heavy.sh cargo check --locked -p rtdb-pg-source --features=` (rust): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/code/lk-kernel-wave/heavy.sh cargo check --locked -p rtdb-pgwire --features=` (rust): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/code/lk-kernel-wave/heavy.sh cargo check --locked -p rtdb-query --features=` (rust): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/code/lk-kernel-wave/heavy.sh cargo check --locked -p rtdb-replication --features=` (rust): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/code/lk-kernel-wave/heavy.sh cargo check --locked -p rtdb-search --features=` (rust): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/code/lk-kernel-wave/heavy.sh cargo check --locked -p rtdb-server --features=multi` (rust): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/code/lk-kernel-wave/heavy.sh cargo check --locked -p rtdb-simulation --features=` (rust): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/code/lk-kernel-wave/heavy.sh cargo check --locked -p rtdb-spatial --features=` (rust): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/code/lk-kernel-wave/heavy.sh cargo check --locked -p rtdb-sql --features=` (rust): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/code/lk-kernel-wave/heavy.sh cargo check --locked -p rtdb-vector --features=` (rust): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/.local/share/mise/installs/python/3.13/bin/python3 /private/tmp/rtdb-w4-carve-audit.zbwSeV/verification/rtdb/run_area.py --affected 'aad4594209^..c2b94a2858'` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/.local/share/mise/installs/python/3.13/bin/python3 /private/tmp/rtdb-w4-carve-audit.zbwSeV/verification/rtdb/shell_gate.py` (.): exit 0

Result: PASS
