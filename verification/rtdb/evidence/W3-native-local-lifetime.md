# W3 native-local-lifetime

- SHA: `d6815a71a77a124ffc7f678e059d687d91725a07`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: present
- free_disk_gib: 37.7
- lean: Lean (version 4.35.0, arm64-apple-darwin24.6.0, commit eb6cafb7290e8bd5f2937522d8d804f58f02bafc, Release)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/code/lk-kernel-wave/heavy.sh /Users/sachaichbiah/.elan/bin/lake +leanprover/lean4:v4.35.0 build RTDB.Reclaim.NativeControls` (verification/rtdb): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/.local/share/mise/installs/python/3.13/bin/python3 /private/tmp/r-w3-native-identities.o9Cd1C/verification/rtdb/audit_axioms.py --module RTDB.Reclaim.NativeControls` (verification/rtdb): exit 0

Result: PASS

The compiled Native and NativeControls sources match commit `cab476b08a`.
The controls accept equal slot sequences in separate sessions and reject a drop before drain, a begin after close, a drain on a slot with no active I/O and reuse of a dropped identity.
The axiom audit checked 2,083 declarations.
