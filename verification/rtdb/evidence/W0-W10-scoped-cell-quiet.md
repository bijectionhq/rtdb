# W0 W10-scoped-cell-quiet

- SHA: `8d16c7cdcb0e61203e8f67caa41c51e2bad6e6d5`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: present
- free_disk_gib: 81.2
- lean: Lean (version 4.35.0, arm64-apple-darwin24.6.0, commit eb6cafb7290e8bd5f2937522d8d804f58f02bafc, Release)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/code/lk-kernel-wave/heavy.sh /Users/sachaichbiah/.elan/bin/lake +leanprover/lean4:v4.35.0 build RTDB.System RTDB.System.Assumptions.KeeperQuiet` (verification/rtdb): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/.local/share/mise/installs/python/3.13/bin/python3 /Users/sachaichbiah/code/kernel-wave/r-w10-system/verification/rtdb/audit_axioms.py --module RTDB.System --module RTDB.System.Assumptions.KeeperQuiet` (verification/rtdb): exit 0

Result: PASS

Lake built 128 jobs with the working-tree `KeeperQuiet.lean`, and the source fence and axiom audit passed for 12,837 imported RTDB declarations.
The worked control shows that an exact 10,000 ms keeper interval can end during a 30 s predecessor lease.
The checked tracked tree is `1f7d56bdc96ce675692e9a9c10de1a694805cb8b`.
The landed proof at `34cc6f9437` has the same 127-module source and gate fingerprint `d6a4c3f4da74e9134ff1687ca63149d391cf751296d9fa45995f1c19406d9aca`.
The [rebased audit](W0-W10-scoped-cell-quiet-rebase.md) checked the same compiled inputs.
Use the [fingerprint procedure](W0-W10-first-key-settlement-direct.md) with roots `RTDB.System` and `RTDB.System.Assumptions.KeeperQuiet`.
