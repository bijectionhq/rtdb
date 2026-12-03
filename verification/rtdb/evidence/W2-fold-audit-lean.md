# W2 fold-audit-lean

- SHA: `a3211d6aa72fa18635cb86d62318ca0385649e5c`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 30.0
- lean: Lean (version 4.35.0, arm64-apple-darwin24.6.0, commit eb6cafb7290e8bd5f2937522d8d804f58f02bafc, Release)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/code/lk-kernel-wave/heavy.sh /Users/sachaichbiah/.elan/bin/lake +leanprover/lean4:v4.35.0 build RTDB.Recovery RTDB.Recovery.Cursor RTDB.Recovery.Install RTDB.Recovery.Select RTDB.Recovery.Readiness RTDB.Recovery.OrderedIndex RTDB.Recovery.OrderedTemporal RTDB.Read.Ack RTDB.Read.Changes RTDB.Read.Fresh rtdb-tracecheck` (verification/rtdb): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/.local/share/mise/installs/python/3.13/bin/python3 /Users/sachaichbiah/code/kernel-wave/r-w2-fold/verification/rtdb/audit_axioms.py --module RTDB.Recovery.Cursor --module RTDB.Recovery.Install --module RTDB.Recovery.Select --module RTDB.Recovery.Readiness --module RTDB.Recovery.OrderedIndex --module RTDB.Recovery.OrderedTemporal --module RTDB.Read.Ack --module RTDB.Read.Changes --module RTDB.Read.Fresh` (verification/rtdb): exit 0

Result: PASS
