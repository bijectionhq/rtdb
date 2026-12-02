# W11 submit-entry

- SHA: `4ab5c8e6b898bc45ac15063996f6fa29853b0079`
- Host: `sachas-mini-2.home`
- Range: `979d2259c0..4ab5c8e6b8`
- Worktree changes: none
- free_disk_gib: 30.5
- cargo: cargo 1.98.0-nightly (a335d47ff 2026-06-26)
- rustc: rustc 1.98.0-nightly (13f1859f2 2026-06-27)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_owners.py rust/crates/adapter/src/flight.rs verification/rtdb/evidence/W11-submit-entry.md` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/rtdb-w11-heavy-disk-guard.py cargo test --locked -p rtdb-adapter --features= --lib -- adapter_submit_entry adapter_contract_pipelined adapter_session_loss adapter_writer_binding_does_not_follow_a_handoff adapter_feed_single_request_verbs_return_typed_replies adapter_read_entry_keeps_the_general_backend_alive_until_delivery` (rust): exit 0
  - Tests passed: 6
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/.local/share/mise/installs/python/3.13/bin/python3 /Users/sachaichbiah/code/kernel-wave/r-w11-adapter/verification/rtdb/run_area.py --affected 979d2259c0..4ab5c8e6b8` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/.local/share/mise/installs/python/3.13/bin/python3 /Users/sachaichbiah/code/kernel-wave/r-w11-adapter/verification/rtdb/shell_gate.py` (.): exit 0

Result: PASS
