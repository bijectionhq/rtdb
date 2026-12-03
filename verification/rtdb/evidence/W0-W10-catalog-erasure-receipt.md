# W0 W10-catalog-erasure-receipt

- SHA: `783af6d197d389cb75a7cf6b744aedce06447420`
- Host: `sachas-mini-2.home`
- Range: `HEAD~2..HEAD`
- Worktree changes: present
- free_disk_gib: 48.6
- lean: Lean (version 4.35.0, arm64-apple-darwin24.6.0, commit eb6cafb7290e8bd5f2937522d8d804f58f02bafc, Release)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/code/lk-kernel-wave/heavy.sh /Users/sachaichbiah/.elan/bin/lake +leanprover/lean4:v4.35.0 build RTDB.System RTDB.System.Assumptions.ErasureReceipts` (verification/rtdb): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/.local/share/mise/installs/python/3.13/bin/python3 /Users/sachaichbiah/code/kernel-wave/r-w10-system/verification/rtdb/audit_axioms.py --module RTDB.System --module RTDB.System.Assumptions.ErasureReceipts` (verification/rtdb): exit 0

Result: PASS

The build completed 110 jobs and the axiom audit checked 10,775 built RTDB declarations.
The gate also sees the untracked local Lake cache.
The tested and rebased proof sources have fingerprint `702c5df417c6055d790481c1963870a9ee58469cc6ac2b2b1c3ae1d198ae76e5`.
At the tested SHA above or the parent of the evidence commit, collect the 109 source files reachable by following `RTDB` imports from `RTDB.System` and `RTDB.System.Assumptions.ErasureReceipts`.
Include `verification/rtdb/{audit_axioms.py,gate.py,lakefile.lean,lake-manifest.json,lean-toolchain,tools.env}`, sort the repository-relative paths, and hash one `<path> <git blob SHA>\n` line per path.
Use `git rev-parse <SHA>:<path>` for each Git blob SHA and `-` for the absent manifest.
The local ref `kernel/r-w10-catalog-erasure-checked-20261203` preserves the tested SHA across rebases.
