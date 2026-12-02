# W3 link

- SHA: `b1ed4ffb71af4f77bbef2393e8eb25c3793f63c4`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: present
- free_disk_gib: 149.8
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/link/run.py --area reclaim_kernel` (.): exit 0

Result: PASS

The production runner passed the seven reclamation equivalences and their axiom audit.
The `grant-skips-reach` control was rejected at `link_grantable`.

- `rust/crates/reclaim/src/decision.rs` matched `ddfda1cbcd349fcf47601d15eb26614973149622`.
- `verification/rtdb/link/areas/reclaim_kernel` matched `df0739169509f9466f8c190e7f57eba229a0d7d1`.
- `verification/rtdb/RTDB/Reclaim/LinkReference.lean` matched `96f43deaed82bf3445c19d2fbf57a3571b64a6ee`.
- `verification/rtdb/link/specs.json` in the execution snapshot had blob `76290142a2a9ae9aacdd8eb672f678badac6a02b`.

The listed proof inputs and the selected `reclaim_kernel` registration match `8264733c9b`.
