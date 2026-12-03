# W0 W10-declared-loss-quorum

- SHA: `d9b14784eb637cb47d3630457fc6e89ef13dda41`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: present
- free_disk_gib: 40.6
- lean: Lean (version 4.35.0, arm64-apple-darwin24.6.0, commit eb6cafb7290e8bd5f2937522d8d804f58f02bafc, Release)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/code/lk-kernel-wave/heavy.sh /Users/sachaichbiah/.elan/bin/lake +leanprover/lean4:v4.35.0 build RTDB.System RTDB.System.Assumptions.DeclaredLoss` (verification/rtdb): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/.local/share/mise/installs/python/3.13/bin/python3 /Users/sachaichbiah/code/kernel-wave/r-w10-system/verification/rtdb/audit_axioms.py --module RTDB.System --module RTDB.System.Assumptions.DeclaredLoss` (verification/rtdb): exit 0

Result: PASS

Lake built 128 jobs with the working-tree `DeclaredLoss.lean`.
The source fences passed and the axiom audit checked 12,847 imported RTDB declarations.
The partition control proves that losing the reachable majority temporarily does not establish permanent termination.
The checked tracked tree is `234f70da4a1549ddb50d8c3298c3b5a4577fe0ec`.
The landed proof at `a40f0abe34` matches that tree's 127-module source and gate fingerprint `d01113292e2db1ab9c3ffaa0a651d8b4888dfeb9b20bafb293fb094f2716f726`.
Use the [fingerprint procedure](W0-W10-first-key-settlement-direct.md) with roots `RTDB.System` and `RTDB.System.Assumptions.DeclaredLoss`.
