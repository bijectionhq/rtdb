# W0 W10-stored-history-rebase

- SHA: `358d98824a88c15e3d9c8073c5032c0410a1a52b`
- Host: `sachas-mini.home`
- Range: `origin/main..HEAD`
- Worktree changes: present
- free_disk_gib: 30.5
- lean: Lean (version 4.35.0, arm64-apple-darwin24.6.0, commit eb6cafb7290e8bd5f2937522d8d804f58f02bafc, Release)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /usr/bin/env /Users/sachaichbiah/.elan/bin/lake +leanprover/lean4:v4.35.0 build RTDB.System RTDB.System.Execution.RecordedHistory RTDB.System.Execution.Storage RTDB.System.Assumptions.ErasureReceipts` (verification/rtdb): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/.local/share/mise/installs/python/3.13/bin/python3 /Users/sachaichbiah/code/kernel-wave/r-w10-system/verification/rtdb/audit_axioms.py --module RTDB.System --module RTDB.System.Execution.RecordedHistory --module RTDB.System.Execution.Storage --module RTDB.System.Assumptions.ErasureReceipts` (verification/rtdb): exit 0

Result: PASS

The upstream erase-range change modifies `RTDB.Core.Resolve`, an input to the scoped target.
The rebased gate ran 67 Lake jobs and audited 7,602 declarations.

Proof-input SHA-256 `ac049cb652f137dec2e1effe09d175b9b0d3428fa551c809229117acd48616c9` covers 66 Lean sources and the gate inputs.
Use the path and Git blob fingerprint procedure in `W0-W10-retained-execution-rebase.md` with this revision’s `RTDB.System` import closure.
