# W9 post-r4-inventory-and-case-parity

- SHA: `7b2256bd47f09d86b5018bd2e1d5fc5f0d85fc02`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 32.7
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_inventory.py` (.): exit 1

Result: FAIL — command exited 1

The inventory stopped at the withdrawn `rust/crates/multi/src/admin/holder_handoff.rs` input in `holder_handoff`.
The paired case-parity command ran separately in `W9-post-r4-case-parity.md`.
A separate per-area read found four first missing inputs.

| Area | File | Owner |
| --- | --- | --- |
| `holder_handoff` | `rust/crates/multi/src/admin/holder_handoff.rs` | `eg-multi-route` |
| `member_probe` | `rust/crates/multi/src/member_probe.rs` | `eg-multi-route` |
| `receiver_clock` | `rust/crates/directory/src/receiver_clock_step.rs` | `r-w6-tenure` |
| `replicated_terminal_disposal` | `rust/crates/multi/src/application/disposal/decision.rs` | `eg-multi-agent` |
