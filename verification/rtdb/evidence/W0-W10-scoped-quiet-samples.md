# W0 W10-scoped-quiet-samples

- SHA: `c690fbd840c4656511ffd6abccab80f99a7ee376`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: present
- free_disk_gib: 76.7
- lean: Lean (version 4.35.0, arm64-apple-darwin24.6.0, commit eb6cafb7290e8bd5f2937522d8d804f58f02bafc, Release)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/code/lk-kernel-wave/heavy.sh /Users/sachaichbiah/.elan/bin/lake +leanprover/lean4:v4.35.0 build RTDB.System RTDB.System.Assumptions.KeeperQuiet` (verification/rtdb): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/.local/share/mise/installs/python/3.13/bin/python3 /Users/sachaichbiah/code/kernel-wave/r-w10-system/verification/rtdb/audit_axioms.py --module RTDB.System --module RTDB.System.Assumptions.KeeperQuiet` (verification/rtdb): exit 0

Result: PASS

Lake built 128 jobs with the working-tree `Units.lean` and `KeeperQuiet.lean`.
The source fences passed and the axiom audit checked 12,839 imported RTDB declarations.
The earlier pass exposed an elaborator-inserted native clock projection, and the checked proof fixes its sample coordinates before applying the native lease theorem.
The checked tracked tree is `72ec48371684e1375ab6f4a10940ee66b696c0d1`.
The landed proof at `27f14b64c8` matches that tree’s 127-module source and gate fingerprint `a0aa81826cc4444c7f7748432a5566017563ed5bdea672d8eb5371493ed62984`.
Use the [fingerprint procedure](W0-W10-first-key-settlement-direct.md) with roots `RTDB.System` and `RTDB.System.Assumptions.KeeperQuiet`.
