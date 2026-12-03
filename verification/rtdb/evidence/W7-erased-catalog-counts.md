# W7 erased-catalog-counts

- SHA: `431ef8e5b85c9f950cee619d1f938c6d65e56079`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 47.1
- lean: Lean (version 4.35.0, arm64-apple-darwin24.6.0, commit eb6cafb7290e8bd5f2937522d8d804f58f02bafc, Release)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/rtdb-w7-per-command-heavy.sh /Users/sachaichbiah/.elan/bin/lake +leanprover/lean4:v4.35.0 build RTDB.Erase` (verification/rtdb): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/.local/share/mise/installs/python/3.13/bin/python3 /private/tmp/rtdb-w7-held-cut-proof.iFHgvD/verification/rtdb/audit_axioms.py --module RTDB.Erase` (verification/rtdb): exit 0

Result: PASS

The `RTDB.Erase` build completed 42 jobs and the axiom audit checked 6,135 declarations.
`invalidated_catalog_statistics_agree_iff` states when two catalog images with invalidated sketches agree.
`dropping_sketches_can_leave_a_count_of_erased_rows` checks two resulting images with the same sketches and different retained row counts.
The planner and catalog runtime cases are unverified.
