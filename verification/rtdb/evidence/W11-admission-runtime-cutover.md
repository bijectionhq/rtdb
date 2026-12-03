# W11 admission-runtime-cutover

- SHA: `21777efff4a62983fa3940ac4abe81b2ff5fd1bd`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 60.1
- cargo: cargo 1.98.0-nightly (a335d47ff 2026-06-26)
- rustc: rustc 1.98.0-nightly (13f1859f2 2026-06-27)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/rtdb-w11-heavy-disk-guard.py cargo test --locked -p rtdb-adapter --features= --lib adapter_refusals_name_the_overload_dimension_gone_and_not_holder` (rust): exit 101
  - Tests passed: 0

- Cargo compiled Index and Query and stopped in Tx before reaching the adapter tests.
- Tx uses private `rtdb_index::live` and `rtdb_query::read_set` modules, references the missing `holder::RECEIPT_COLUMN`, and expects a mandatory timestamp from the optional batch-time lookup.
- The gate stopped after the first command, before the Submit session regression.

Result: FAIL — Tx failed to compile and neither adapter test ran.
