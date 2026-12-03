# W3 native-counter-width-lean

- SHA: `fdab173e50cdfdf7ad8028229d68a5a22100620f`
- Host: `sachas-mini-2.home`
- Range: `HEAD..HEAD`
- Worktree changes: present
- free_disk_gib: 36.4
- lean: Lean (version 4.35.0, arm64-apple-darwin24.6.0, commit eb6cafb7290e8bd5f2937522d8d804f58f02bafc, Release)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/rtdb-w3-skills.nxoPtC/draft/heavy-disk-guard.sh /Users/sachaichbiah/.elan/bin/lake +leanprover/lean4:v4.35.0 build RTDB.Reclaim.NativeControls` (verification/rtdb): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/.local/share/mise/installs/python/3.13/bin/python3 /Users/sachaichbiah/code/kernel-wave/r-w3-reclaim/verification/rtdb/audit_axioms.py --module RTDB.Reclaim.NativeControls` (verification/rtdb): exit 0

Result: PASS

The focused build completed eight jobs and the audit checked 2,324 RTDB declarations.
The new controls accepted the largest unsigned 64-bit counter and refused all nine oversized fields.
The checked blobs were `240b4ffb3c6b18087477eb93995ae3a2e5e982ec` for Native and `4889950a6c7e4002f61f8e0b5c080108f260ff18` for NativeControls.
