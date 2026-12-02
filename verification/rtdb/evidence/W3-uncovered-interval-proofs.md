# W3 uncovered-interval-proofs

- SHA: `6c541c75f6dc4b0382013abf69bc7a47bc5488a0`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 31.3
- lean: Lean (version 4.35.0, arm64-apple-darwin24.6.0, commit eb6cafb7290e8bd5f2937522d8d804f58f02bafc, Release)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/.local/share/mise/installs/python/3.13/bin/python3 /Users/sachaichbiah/code/kernel-wave/r-w3-reclaim/verification/rtdb/run_area.py reclaim_kernel` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /usr/bin/env /Users/sachaichbiah/.elan/bin/lake +leanprover/lean4:v4.35.0 build RTDB.Reclaim.Interval` (verification/rtdb): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/.local/share/mise/installs/python/3.13/bin/python3 /Users/sachaichbiah/code/kernel-wave/r-w3-reclaim/verification/rtdb/audit_axioms.py --module RTDB.Reclaim.Interval` (verification/rtdb): exit 0

Result: PASS

Verus verified the 29 registered functions and matched all 14 named controls.
The two endpoint controls rejected revisiting the covered boundary with the original and the weakened function contract.
Lake built `RTDB.Reclaim.Interval` and the audit checked 1,488 declarations.

At `c2c3ec15d6`, `cargo test --locked -p rtdb-reclaim --features= interval` passed the multiple-gap regression and the 4,096-seed per-cut differential.
The portable `reclaim_kernel` link passed twelve equivalences and rejected three controls, including `uncovered-revisits-endpoint` at `link_uncovered_beside`.
The reclaim and shared type sources, reclamation link and named proof inputs are unchanged between the two runs.
The initial affected check was superseded when storage landed with a larger reverse package graph.

Both revisions contain these Git objects and the same registered reclamation link mapping.

- `rust/crates/reclaim` `d69b611c505d39f2cab7b2e269577d79f4d93b2f`
- `rust/crates/types` `f8782eeee7fd01b854000f5954c2f2788f97cc44`
- `verification/rtdb/RTDB/Reclaim/Interval.lean` `55fc4e28455f9858e99a12846b51af2c0242f440`
- `verification/rtdb/RTDB/Reclaim/LinkReference.lean` `fcc6d84a9af6dc3df75153933afec2e9b53e8565`
- `verification/rtdb/link/areas/reclaim_kernel` `05958315149d02cbcd9f90037f0762955c8fa14c`
- `verification/verus/reclaim_kernel` `4559003bdd5d09bed77dc7aadd65ae6e1d26d4d2`
- `reclaim_kernel` link registration SHA-256 `dc922f06d7eeeb8ce1f2a5b3f8f38739fbdf69ade95e71b2ede0897695c9adb3`

The intervening lockfile change adds the `rtdb-storage` dependency on `rtdb-reclaim`.
