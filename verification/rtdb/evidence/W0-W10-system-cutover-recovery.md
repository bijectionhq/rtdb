# W0 W10-system-cutover-recovery

- SHA: `e7a3044221a5659fd31cb99b4f4ee6c14d1a0a06`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: present
- free_disk_gib: 56.4
- lean: Lean (version 4.35.0, arm64-apple-darwin24.6.0, commit eb6cafb7290e8bd5f2937522d8d804f58f02bafc, Release)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/code/lk-kernel-wave/heavy.sh /Users/sachaichbiah/.elan/bin/lake +leanprover/lean4:v4.35.0 build RTDB.System RTDB.System.Assumptions.Kafka RTDB.System.Assumptions.ErasureRewrite RTDB.System.Assumptions.ErasureSettlement` (verification/rtdb): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/.local/share/mise/installs/python/3.13/bin/python3 /Users/sachaichbiah/code/kernel-wave/r-w10-system/verification/rtdb/audit_axioms.py --module RTDB.System --module RTDB.System.Assumptions.Kafka --module RTDB.System.Assumptions.ErasureRewrite --module RTDB.System.Assumptions.ErasureSettlement` (verification/rtdb): exit 0

Result: PASS

Lake completed all 121 jobs and the source fences passed.
The axiom audit checked 12,314 declarations.
All tracked proof and gate inputs matched the checked revision, including the updated recovery image encoding from `71bdfc37d7`.
The worktree status recorded the untracked local Lake cache.
The imported closure has 120 modules and fingerprint `9ecd1d04f34f374db9de83468c50017aedfc3dfdc35b7036d9311fe158f8b11d`.
Use the [path and Git blob fingerprint procedure](W0-W10-retained-execution-rebase.md) with the four reported targets.
