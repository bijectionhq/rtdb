# W4 temporal-minimality-retirement-audit

- SHA: `c092ec43ebb019d8bcc3ffafeeba6902723a4818`
- Host: `sachas-mini.home`
- Range: `3844e941c634e41cd6839cbf6e5a5d6afff274c3..HEAD`
- Worktree changes: none
- free_disk_gib: 32.5
- lean: Lean (version 4.35.0, arm64-apple-darwin24.6.0, commit eb6cafb7290e8bd5f2937522d8d804f58f02bafc, Release)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 /tmp/rtdb-w4-check-proof-retirement.py 3844e941c634e41cd6839cbf6e5a5d6afff274c3 lean-Minimality` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /usr/bin/env /Users/sachaichbiah/.elan/bin/lake +leanprover/lean4:v4.35.0 build RTDB.Core.Temporal.Controls RTDB.Core.Temporal` (verification/rtdb): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/.local/share/mise/installs/python/3.13/bin/python3 /private/tmp/rtdb-w4-minimality.KTK1oo/verification/rtdb/audit_axioms.py --module RTDB.Core.Temporal.Controls --module RTDB.Core.Temporal` (verification/rtdb): exit 0

Result: PASS
