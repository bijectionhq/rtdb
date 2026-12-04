# W11 held-cut-journal-identity

- SHA: `4e889ec74d5fab47436128a723d43b738175c390`
- Host: `sachas-mini-2.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 32.6
- cargo: cargo 1.98.0-nightly (a335d47ff 2026-06-26)
- rustc: rustc 1.98.0-nightly (13f1859f2 2026-06-27)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_owners.py rust/crates/adapter/src/held.rs rust/crates/adapter/src/held/tests.rs rust/crates/adapter/README.md dev/doc/tx.allium` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/rtdb-w11-heavy-recreated.OjNIKH/guard cargo test --locked -p rtdb-adapter --features= --lib -- adapter_held_read_cut_evidence` (rust): exit 0
  - Tests passed: 4

Result: PASS
