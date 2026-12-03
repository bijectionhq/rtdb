# W4 read-frontier-retirement-audit

- SHA: `3844e941c634e41cd6839cbf6e5a5d6afff274c3`
- Host: `sachas-mini.home`
- Range: `094089b3e0db69271518cf269d8017aa08cd41c3..HEAD`
- Worktree changes: none
- free_disk_gib: 34.0
- lean: Lean (version 4.35.0, arm64-apple-darwin24.6.0, commit eb6cafb7290e8bd5f2937522d8d804f58f02bafc, Release)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 /tmp/rtdb-w4-check-proof-retirement.py 094089b3e0db69271518cf269d8017aa08cd41c3 lean-ReadIndexFrontiers` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /usr/bin/env /Users/sachaichbiah/.elan/bin/lake +leanprover/lean4:v4.35.0 build RTDB.Core.Temporal.Basis RTDB.Core.Temporal` (verification/rtdb): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/.local/share/mise/installs/python/3.13/bin/python3 /private/tmp/rtdb-w4-read-frontier.cL7aWW/verification/rtdb/audit_axioms.py --module RTDB.Core.Temporal.Basis --module RTDB.Core.Temporal` (verification/rtdb): exit 0

Result: PASS
