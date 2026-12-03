# W7 revocation-valid-span-after-logkeeper-pin

- SHA: `b5ef580578a09bf004ea8d7cb7bd610f2841750f`
- Host: `sachas-mini-2.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 31.7
- lean: Lean (version 4.35.0, arm64-apple-darwin24.6.0, commit eb6cafb7290e8bd5f2937522d8d804f58f02bafc, Release)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/rtdb-w7-per-command-heavy.sh /Users/sachaichbiah/.elan/bin/lake +leanprover/lean4:v4.35.0 build RTDB.Erase` (verification/rtdb): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/.local/share/mise/installs/python/3.13/bin/python3 /private/tmp/rtdb-w7-held-cut-proof.iFHgvD/verification/rtdb/audit_axioms.py --module RTDB.Erase` (verification/rtdb): exit 0

Result: PASS

The build completed 42 jobs and the axiom audit checked 6,168 declarations.
The landing comparison found 40 byte-identical reachable RTDB modules, the same toolchain and audit, and no external Logkeeper import in this build’s dependency graph.
The unrelated Logkeeper dependency pin moved from `12891da7` to `c28ee87a` during the landing rebase.
