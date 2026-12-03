# W0 W10-system-query-and-receipts

- SHA: `9ccf935f59f3ddcd9bde588917d653f6b2fb3c8f`
- Host: `sachas-mini.home`
- Range: `f1fd3dee7b^..f1fd3dee7b`
- Worktree changes: present
- free_disk_gib: 78.9
- lean: Lean (version 4.35.0, arm64-apple-darwin24.6.0, commit eb6cafb7290e8bd5f2937522d8d804f58f02bafc, Release)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/code/lk-kernel-wave/heavy.sh /Users/sachaichbiah/.elan/bin/lake +leanprover/lean4:v4.35.0 build RTDB.System RTDB.System.Default.ReadRepresentation RTDB.System.Assumptions.ErasureSettlement` (verification/rtdb): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/.local/share/mise/installs/python/3.13/bin/python3 /Users/sachaichbiah/code/kernel-wave/r-w10-system/verification/rtdb/audit_axioms.py --module RTDB.System --module RTDB.System.Default.ReadRepresentation --module RTDB.System.Assumptions.ErasureSettlement` (verification/rtdb): exit 0

Result: PASS

Lake completed all 119 jobs.
The axiom audit checked 12,268 declarations and the source fences passed.
Every tracked proof and gate input matched the reported SHA.
The worktree status recorded the untracked local Lake cache.
The scoped import closure has 118 modules and fingerprint `449bdd7e1f6022e96c96b959f2365576cebc582922ec2c5b899fea34cee9d030`.
The [recovery-source continuation](W0-W10-system-query-and-receipts-rebase.md) checks the imported Recovery changes published after this run’s source revision.
