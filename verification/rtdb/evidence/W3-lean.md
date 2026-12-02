# W3 lean

- SHA: `67e560ecfef4265453174f43c636c3a84aaf9fbd`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 143.6
- lean: Lean (version 4.35.0, arm64-apple-darwin24.6.0, commit eb6cafb7290e8bd5f2937522d8d804f58f02bafc, Release)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /usr/bin/env /Users/sachaichbiah/.elan/bin/lake +leanprover/lean4:v4.35.0 build RTDB.Reclaim RTDB.Reclaim.TraceMain RTDB.Reclaim.LinkReference` (verification/rtdb): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/.local/share/mise/installs/python/3.13/bin/python3 /Users/sachaichbiah/code/kernel-wave/r-w3-reclaim/verification/rtdb/audit_axioms.py --module RTDB.Reclaim --module RTDB.Reclaim.TraceMain --module RTDB.Reclaim.LinkReference` (verification/rtdb): exit 0

- Reclamation proof tree: `42d320e881e6b6699ac728cba349b0fc09411ec3`
- The gate held one shared semaphore slot for the build and audit.
- Lake compiled 25 jobs, including the trace checker and the shared history dependency.
- The package audit checked 2,526 declarations with the programme axiom allowlist and import fences.

Result: PASS
