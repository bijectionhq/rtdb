# W5 range-version-landed

- SHA: `fb466c9f727cebade56a0c29f2229e4e44bafd87`
- Host: `sachas-mini-2.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 30.7
- lean: Lean (version 4.35.0, arm64-apple-darwin24.6.0, commit eb6cafb7290e8bd5f2937522d8d804f58f02bafc, Release)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /usr/bin/env /Users/sachaichbiah/.elan/bin/lake +leanprover/lean4:v4.35.0 build RTDB.Repr RTDB.Reclaim.Compaction RTDB` (verification/rtdb): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/.local/share/mise/installs/python/3.13/bin/python3 /private/tmp/rtdb-w5-named-verus.sJIDuV/verification/rtdb/audit_axioms.py --module RTDB.Reclaim.Compaction --module RTDB` (verification/rtdb): exit 0

Result: PASS
