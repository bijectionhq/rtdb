# W4 temporal-runtime-proof-audit

- SHA: `5b34f5185b242a97e33d6bb056e3c490e231d3fd`
- Host: `sachas-mini-2.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 36.9
- lean: Lean (version 4.35.0, arm64-apple-darwin24.6.0, commit eb6cafb7290e8bd5f2937522d8d804f58f02bafc, Release)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/run_area.py --affected 'HEAD~2..HEAD'` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/shell_gate.py` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /usr/bin/env /Users/sachaichbiah/.elan/bin/lake +leanprover/lean4:v4.35.0 build RTDB.Core.Temporal RTDB.Repr.Temporal RTDB.Trace.Temporal` (verification/rtdb): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/.local/share/mise/installs/python/3.13/bin/python3 /private/tmp/rtdb-w4-runtime-surface.ptsBcT/verification/rtdb/audit_axioms.py --module RTDB.Core.Temporal --module RTDB.Repr.Temporal --module RTDB.Trace.Temporal` (verification/rtdb): exit 0

Result: PASS
