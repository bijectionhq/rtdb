# W5 compaction-forwarder-landed

- SHA: `8f0c0face003f8998298784306d19b43b9be550d`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 58.7
- lean: Lean (version 4.35.0, arm64-apple-darwin24.6.0, commit eb6cafb7290e8bd5f2937522d8d804f58f02bafc, Release)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_retired_names.py --selftest` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_retired_names.py` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 /tmp/rtdb-w5-check-native-merge-controls.py` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/rtdb-w5-heavy-when-room.sh /Users/sachaichbiah/.elan/bin/lake +leanprover/lean4:v4.35.0 build RTDB.Repr.Layout.IidProjection RTDB.Repr.Layout.Intervals RTDB.Repr.Merge` (verification/rtdb): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/.local/share/mise/installs/python/3.13/bin/python3 /private/tmp/rtdb-w5-retire-lean-forwarders.8Um0sJ/verification/rtdb/audit_axioms.py --module RTDB.Repr.Layout.IidProjection --module RTDB.Repr.Layout.Intervals --module RTDB.Repr.Merge` (verification/rtdb): exit 0

Result: PASS
