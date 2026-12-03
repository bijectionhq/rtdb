# W0 W10-fresh-quorum-evidence

- SHA: `06caa4a011fda8089f19b6b268ef0cf51039a439`
- Host: `sachas-mini-2.home`
- Range: `HEAD..HEAD`
- Worktree changes: present
- free_disk_gib: 32.1
- lean: Lean (version 4.35.0, arm64-apple-darwin24.6.0, commit eb6cafb7290e8bd5f2937522d8d804f58f02bafc, Release)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/rtdb-w10-quorum-overlap.SleGm3/heavy-guard /Users/sachaichbiah/.elan/bin/lake +leanprover/lean4:v4.35.0 build RTDB.System RTDB.System.Multi.Freshness` (verification/rtdb): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/.local/share/mise/installs/python/3.13/bin/python3 /Users/sachaichbiah/code/kernel-wave/r-w10-system/verification/rtdb/audit_axioms.py --module RTDB.System --module RTDB.System.Multi.Freshness` (verification/rtdb): exit 0

Result: PASS

The System build passed 133 jobs. Source fences passed and the audit checked 13,012 RTDB declarations.
The tracked proof inputs match the landed proof `d51b93f91974040cd72eec3a118578f887c7dedb`.
The 132-module transitive closure of `RTDB.System` and `RTDB.System.Multi.Freshness`, together with the gate inputs, has fingerprint `1317334a9984a69dde6033f203c640dd89c8351d112cabca5df325636df14031`.
The [first-settlement receipt](W0-W10-first-key-settlement-direct.md) defines the fingerprint procedure.
Lake materialized the tracked Logkeeper dependency at `12891da799adef388b303367947dca23f4a0bdf6`.
The worktree changes were generated Lean cache files.

The proof uses the same admitted roster for the intersecting quorums.
The controls show how a lone query reply can miss an earlier quorum write and how a fenced reply can be the only intersection with a successor quorum.
The joint runtime projection still needs to attribute dispatch, keeper samples and durable acceptance to their exact round and segment.
