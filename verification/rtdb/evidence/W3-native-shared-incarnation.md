# W3 native-shared-incarnation

- SHA: `5b34f5185b242a97e33d6bb056e3c490e231d3fd`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: present
- free_disk_gib: 41.5
- lean: Lean (version 4.35.0, arm64-apple-darwin24.6.0, commit eb6cafb7290e8bd5f2937522d8d804f58f02bafc, Release)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/code/lk-kernel-wave/heavy.sh /Users/sachaichbiah/.elan/bin/lake +leanprover/lean4:v4.35.0 build RTDB.Reclaim.NativeControls` (verification/rtdb): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/.local/share/mise/installs/python/3.13/bin/python3 /private/tmp/r-w3-native-identities.o9Cd1C/verification/rtdb/audit_axioms.py --module RTDB.Reclaim.NativeControls` (verification/rtdb): exit 0

Result: PASS

The compiled worktree content is the source change recorded in commit `648336694f`.
The two trace controls accept the mixed-width database, object and key identities and reject a producer padded on the opposite side.
Lean built seven jobs and the axiom audit checked 1,978 declarations.
