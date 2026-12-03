# W7 held-cut-proof-landed

- SHA: `5bd47a1bdd2bea42a6476fdf2d99f1683e4aaaf1`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 49.2
- lean: Lean (version 4.35.0, arm64-apple-darwin24.6.0, commit eb6cafb7290e8bd5f2937522d8d804f58f02bafc, Release)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized git merge-base --is-ancestor HEAD origin/main` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/rtdb-w7-per-command-heavy.sh /Users/sachaichbiah/.elan/bin/lake +leanprover/lean4:v4.35.0 build RTDB.Erase` (verification/rtdb): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/.local/share/mise/installs/python/3.13/bin/python3 /private/tmp/rtdb-w7-held-cut-proof.iFHgvD/verification/rtdb/audit_axioms.py --module RTDB.Erase` (verification/rtdb): exit 0

Result: PASS

Lean built 41 jobs and audited 6,104 declarations.
With complete captured history and rooted key coverage, the held-view proof keeps the answer at its captured cut before the deadline.
The newer-cut control returns 99 after an intervening ERASE and same-entity write, while the held cut returns 42.
