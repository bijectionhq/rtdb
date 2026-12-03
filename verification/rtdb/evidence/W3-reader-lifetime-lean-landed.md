# W3 reader-lifetime-lean-landed

- SHA: `55e3925e5b8bc8d4f683f3511ea6cc653859f25d`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 68.8
- lean: Lean (version 4.35.0, arm64-apple-darwin24.6.0, commit eb6cafb7290e8bd5f2937522d8d804f58f02bafc, Release)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 -B /tmp/r-w3-check-reader-lifetime-release.py` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/rtdb-w3-skills.nxoPtC/draft/heavy-disk-guard.sh /Users/sachaichbiah/.elan/bin/lake +leanprover/lean4:v4.35.0 build RTDB.Reclaim.GenerationRetention RTDB.Reclaim.ReplicaHoldClose RTDB.Reclaim.SnapshotOwnership RTDB.Reclaim.Refines.Default` (verification/rtdb): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/.local/share/mise/installs/python/3.13/bin/python3 /private/tmp/r-w3-reader-lifetime-proof-landed.J20MGby1/worktree/verification/rtdb/audit_axioms.py --module RTDB.Reclaim.GenerationRetention --module RTDB.Reclaim.ReplicaHoldClose --module RTDB.Reclaim.SnapshotOwnership --module RTDB.Reclaim.Refines.Default` (verification/rtdb): exit 0

Result: PASS
