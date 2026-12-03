# W0 W10-keeper-quorum-overlap

- SHA: `a2ee06b289cd9b53e9b704ca27cb711d577f6c54`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: present
- free_disk_gib: 35.4
- lean: Lean (version 4.35.0, arm64-apple-darwin24.6.0, commit eb6cafb7290e8bd5f2937522d8d804f58f02bafc, Release)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/rtdb-w10-quorum-overlap.SleGm3/heavy-guard /Users/sachaichbiah/.elan/bin/lake +leanprover/lean4:v4.35.0 build RTDB.System RTDB.System.Params RTDB.System.Assumptions.DeclaredLoss` (verification/rtdb): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/.local/share/mise/installs/python/3.13/bin/python3 /Users/sachaichbiah/code/kernel-wave/r-w10-system/verification/rtdb/audit_axioms.py --module RTDB.System --module RTDB.System.Params --module RTDB.System.Assumptions.DeclaredLoss` (verification/rtdb): exit 0

Result: PASS

The build guard checked the 30 GiB disk floor again after acquiring the machine semaphore.
Lake built 129 jobs and the source fences and axiom audit passed for 12,851 imported RTDB declarations.
The checked tracked tree is `a977c645fc8e26ae37b6ba999948510d8a36372d`.
The landed proof at `593141a076` matches that tree's 128-module source and gate fingerprint `a71ea333e408ef861995de25e3dc3e1b45fe261be33b0462bbce8ba2a17374f0`.
Use the [fingerprint procedure](W0-W10-first-key-settlement-direct.md) with roots `RTDB.System`, `RTDB.System.Params` and `RTDB.System.Assumptions.DeclaredLoss`.
