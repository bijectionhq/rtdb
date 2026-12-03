# W11 typed-refusals-landed

- SHA: `5d55c39a3bfab73ce62f638aa61334efdd034c9e`
- Host: `sachas-mini-2.home`
- Range: `HEAD~2..HEAD`
- Worktree changes: none
- free_disk_gib: 35.8
- cargo: cargo 1.98.0-nightly (a335d47ff 2026-06-26)
- rustc: rustc 1.98.0-nightly (13f1859f2 2026-06-27)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_owners.py rust/crates/adapter/src/anomaly.rs rust/crates/adapter/src/feed/projection/tests.rs rust/crates/adapter/src/flight/tests.rs dev/doc/tx.allium verification/rtdb/evidence/W11-typed-refusals-landed.md` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/rtdb-w11-heavy-disk-guard.py cargo test --locked -p rtdb-adapter --features= --lib -- adapter_refusals adapter_restore_reply adapter_cursor adapter_change_projection adapter_native_submit` (rust): exit 0
  - Tests passed: 14
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/rtdb-w11-heavy-disk-guard.py cargo check --locked -p rtdb-config --features=` (rust): exit 101

- The first reverse check reached `rtdb-node` and stopped with 34 compile errors. The diagnostics cover mounted custody release, the compaction and serving APIs, and metrics. The remaining reverse checks and the area and shell checks did not run.

Result: FAIL — the focused adapter suite passed and the first reverse check was blocked in Node.
