# W7 lost-page-whole-coverage

- SHA: `b61e7d8b3c2aac5d44bab0b91bb11b9954969753`
- Host: `sachas-mini-2.home`
- Range: `HEAD..HEAD`
- Worktree changes: present
- free_disk_gib: 31.2
- lean: Lean (version 4.35.0, arm64-apple-darwin24.6.0, commit eb6cafb7290e8bd5f2937522d8d804f58f02bafc, Release)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/rtdb-w7-per-command-heavy.sh /Users/sachaichbiah/.elan/bin/lake +leanprover/lean4:v4.35.0 build RTDB.Erase` (verification/rtdb): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/.local/share/mise/installs/python/3.13/bin/python3 /private/tmp/rtdb-w7-held-cut-proof.iFHgvD/verification/rtdb/audit_axioms.py --module RTDB.Erase` (verification/rtdb): exit 0

Result: PASS

Lean built 42 jobs and the axiom audit checked 6,166 declarations.
The worktree status came from a pre-existing generated `.lake` directory and `lake-manifest.json`; it carried no tracked changes.
The landing rebase to `228341483c` left the Lean modules, Lake and toolchain inputs, and axiom audit byte-identical to the tested revision.
