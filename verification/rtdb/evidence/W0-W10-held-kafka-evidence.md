# W0 W10-held-kafka-evidence

- SHA: `84c396f19eb049fe775747bdc39c9897b353cad9`
- Host: `sachas-mini-2.home`
- Range: `HEAD^..HEAD`
- Worktree changes: present
- free_disk_gib: 30.8
- lean: Lean (version 4.35.0, arm64-apple-darwin24.6.0, commit eb6cafb7290e8bd5f2937522d8d804f58f02bafc, Release)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/code/lk-kernel-wave/heavy.sh /Users/sachaichbiah/.elan/bin/lake +leanprover/lean4:v4.35.0 build RTDB.System RTDB.System.Default.HeldEvidence` (verification/rtdb): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/.local/share/mise/installs/python/3.13/bin/python3 /Users/sachaichbiah/code/kernel-wave/r-w10-system/verification/rtdb/audit_axioms.py --module RTDB.System --module RTDB.System.Default.HeldEvidence` (verification/rtdb): exit 0

Result: PASS

The build completed 111 jobs and the axiom audit checked 10,878 built RTDB declarations.
The gate also sees the untracked local Lake cache.
The tested and latest rebased proof inputs have fingerprint `802e0fd1b57b02c327f7698ec3a8500dd94773998e6d1adcca9614dd470c0312`.
Collect 110 source files by following `RTDB` imports from `RTDB.System` and `RTDB.System.Default.HeldEvidence` at the tested SHA or the parent of the evidence commit.
Include `verification/rtdb/{audit_axioms.py,gate.py,lakefile.lean,lake-manifest.json,lean-toolchain,tools.env}`, sort the repository-relative paths, and hash one `<path> <git blob SHA>\n` line per path.
Use `git rev-parse <SHA>:<path>` for each Git blob SHA and `-` for the absent manifest.
