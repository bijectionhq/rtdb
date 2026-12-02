# W0 W10-multi-serving-and-quiet

- SHA: `dc7296443d7ea9ccda2330eb1bfde71f5819b656`
- Host: `sachas-mini-2.home`
- Range: `origin/main..HEAD`
- Worktree changes: present
- free_disk_gib: 30.6
- lean: Lean (version 4.35.0, arm64-apple-darwin24.6.0, commit eb6cafb7290e8bd5f2937522d8d804f58f02bafc, Release)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /usr/bin/env /Users/sachaichbiah/.elan/bin/lake +leanprover/lean4:v4.35.0 build RTDB.System RTDB.System.Multi.Ready RTDB.System.Params` (verification/rtdb): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/.local/share/mise/installs/python/3.13/bin/python3 /Users/sachaichbiah/code/kernel-wave/r-w10-system/verification/rtdb/audit_axioms.py --module RTDB.System --module RTDB.System.Multi.Ready --module RTDB.System.Params` (verification/rtdb): exit 0

Result: PASS

The scoped build completed 108 jobs and the axiom audit checked 10,576 RTDB declarations.
The 107-module proof input and gate fingerprint for all three named roots is `958df92dd404c504756958d679dfccc12e6132577cdda1d94941f0867a332593`, using the source closure procedure in [the retained execution rebase evidence](W0-W10-retained-execution-rebase.md).
The reported worktree changes are Lake artifacts and the generated manifest, which were excluded from the commit.
