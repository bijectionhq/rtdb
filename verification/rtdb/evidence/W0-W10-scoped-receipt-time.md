# W0 W10-scoped-receipt-time

- SHA: `b575b49343821c5d8a02d0473e3a0adba1787f2c`
- Host: `sachas-mini-2.home`
- Range: `HEAD..HEAD`
- Worktree changes: present
- free_disk_gib: 67.4
- lean: Lean (version 4.35.0, arm64-apple-darwin24.6.0, commit eb6cafb7290e8bd5f2937522d8d804f58f02bafc, Release)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/rtdb-w10-quorum-overlap.SleGm3/heavy-guard /Users/sachaichbiah/.elan/bin/lake +leanprover/lean4:v4.35.0 build RTDB.System RTDB.System.Default.History` (verification/rtdb): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/.local/share/mise/installs/python/3.13/bin/python3 /Users/sachaichbiah/code/kernel-wave/r-w10-system/verification/rtdb/audit_axioms.py --module RTDB.System --module RTDB.System.Default.History` (verification/rtdb): exit 0

Result: PASS

The System build passed 131 jobs.
The source fences passed and the audit checked 13,001 RTDB declarations.
The tracked proof sources and gate inputs match the landed proof `b575b49343821c5d8a02d0473e3a0adba1787f2c`.
The 130-module transitive closure of `RTDB.System` and `RTDB.System.Default.History`, together with the gate inputs, has fingerprint `85b939577b68bb2607334dc7ef08f63de618bfff6a3e2702ddc2db467caec90a`.
The [first-settlement receipt](W0-W10-first-key-settlement-direct.md) defines the fingerprint procedure.
The worktree changes were generated Lean cache files.

The fixture gives both histories the same authorized write and clock input of 20.
An earlier off-scope write to another IID changes the raw assigned time from 20 to 21, while both scoped bases and logical times stay at 2.
Qualification of the native scoped receipt helper remains open.
