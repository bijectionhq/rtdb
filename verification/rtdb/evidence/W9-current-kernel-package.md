# W9 current-kernel-package

- SHA: `b5ad6d6c5467564cdbe404b45b4cef9dca0626aa`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 57.5
- lean: Lean (version 4.35.0, arm64-apple-darwin24.6.0, commit eb6cafb7290e8bd5f2937522d8d804f58f02bafc, Release)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/check_retired_names.py` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/code/lk-kernel-wave/heavy.sh /Users/sachaichbiah/.elan/bin/lake +leanprover/lean4:v4.35.0 build RTDB` (verification/rtdb): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/.local/share/mise/installs/python/3.13/bin/python3 /Users/sachaichbiah/code/kernel-wave/r-w9-retire-docs/verification/rtdb/audit_axioms.py --module RTDB` (verification/rtdb): exit 0

Result: PASS

Lean completed all 244 root build jobs and audited 20,394 RTDB declarations.
The audit scanned the source of the 16 peripheral Query modules and the simulation registry executable outside the root's import closure.
