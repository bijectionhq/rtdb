# W0 W10-range-projection

- SHA: `99871f5d90703815a18b4776f934f9df717278d1`
- Host: `sachas-mini.home`
- Range: `origin/main..HEAD`
- Worktree changes: present
- free_disk_gib: 32.0
- lean: Lean (version 4.35.0, arm64-apple-darwin24.6.0, commit eb6cafb7290e8bd5f2937522d8d804f58f02bafc, Release)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /usr/bin/env /Users/sachaichbiah/.elan/bin/lake +leanprover/lean4:v4.35.0 build RTDB.System RTDB.System.Default.Validation RTDB.System.Execution.ByteRange RTDB.System.Execution.Storage` (verification/rtdb): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/.local/share/mise/installs/python/3.13/bin/python3 /Users/sachaichbiah/code/kernel-wave/r-w10-system/verification/rtdb/audit_axioms.py --module RTDB.System --module RTDB.System.Default.Validation --module RTDB.System.Execution.ByteRange --module RTDB.System.Execution.Storage` (verification/rtdb): exit 0

Result: PASS

The Lake build completed 69 jobs and the axiom audit checked 7,726 RTDB declarations.
The 68-module proof input and gate fingerprint at the tested SHA is `ce25c8bd4d4bcc38fbcf924fa1adbb63367ef3e7f745bdfe36090a8a14e22056`, using the source closure procedure in [the retained execution rebase evidence](W0-W10-retained-execution-rebase.md).
