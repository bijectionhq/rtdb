# W3 native-trim-floors

- SHA: `376ba4ce7e01efd5879f1aa400b828aa16abc522`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: present
- free_disk_gib: 39.4
- lean: Lean (version 4.35.0, arm64-apple-darwin24.6.0, commit eb6cafb7290e8bd5f2937522d8d804f58f02bafc, Release)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/code/lk-kernel-wave/heavy.sh /Users/sachaichbiah/.elan/bin/lake +leanprover/lean4:v4.35.0 build RTDB.Reclaim.NativeControls` (verification/rtdb): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/.local/share/mise/installs/python/3.13/bin/python3 /private/tmp/r-w3-native-identities.o9Cd1C/verification/rtdb/audit_axioms.py --module RTDB.Reclaim.NativeControls` (verification/rtdb): exit 0

Result: PASS

The compiled Native and NativeControls sources match commit `ef10c7d675`.
The controls accept repeated inclusive replica trim and distinguish the built-in source from the external ID named `source`.
They reject a regressing replica or source floor, a replica trim beyond the applied head, a changed reported head and an out-of-range ordinal.
The axiom audit checked 2,000 declarations.
