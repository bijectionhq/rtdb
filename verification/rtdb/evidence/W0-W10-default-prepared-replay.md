# W0 W10-default-prepared-replay

- SHA: `44ffce58e74ed87a619286f5d8c5a2731e6c6a83`
- Host: `sachas-mini.home`
- Range: `origin/main..HEAD`
- Worktree changes: present
- free_disk_gib: 30.0
- lean: Lean (version 4.35.0, arm64-apple-darwin24.6.0, commit eb6cafb7290e8bd5f2937522d8d804f58f02bafc, Release)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /usr/bin/env /Users/sachaichbiah/.elan/bin/lake +leanprover/lean4:v4.35.0 build RTDB.System RTDB.System.Default.Validation RTDB.System.Default.PhysicalReplay` (verification/rtdb): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/.local/share/mise/installs/python/3.13/bin/python3 /Users/sachaichbiah/code/kernel-wave/r-w10-system/verification/rtdb/audit_axioms.py --module RTDB.System --module RTDB.System.Default.Validation --module RTDB.System.Default.PhysicalReplay` (verification/rtdb): exit 0

Result: PASS

The scoped build completed 108 jobs and the axiom audit checked 10,543 RTDB declarations.
The 107-module proof input and gate fingerprint for all three named roots is `a492b48ce5c8ce729eefa45099366321f0f85e745bb469a86c6b5cf2064c9d92`, using the source closure procedure in [the retained execution rebase evidence](W0-W10-retained-execution-rebase.md).
The reported worktree changes are Lake artifacts and the generated manifest, which were excluded from the commit.
