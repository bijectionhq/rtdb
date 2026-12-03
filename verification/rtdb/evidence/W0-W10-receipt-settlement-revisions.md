# W0 W10-receipt-settlement-revisions

- SHA: `d9802b8f9f6c29caa4e27b10149d1eb3840b6a2e`
- Host: `sachas-mini-2.home`
- Range: `HEAD^..HEAD`
- Worktree changes: present
- free_disk_gib: 35.4
- lean: Lean (version 4.35.0, arm64-apple-darwin24.6.0, commit eb6cafb7290e8bd5f2937522d8d804f58f02bafc, Release)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/code/lk-kernel-wave/heavy.sh /Users/sachaichbiah/.elan/bin/lake +leanprover/lean4:v4.35.0 build RTDB.System RTDB.System.Assumptions.ErasureSettlement` (verification/rtdb): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/.local/share/mise/installs/python/3.13/bin/python3 /Users/sachaichbiah/code/kernel-wave/r-w10-system/verification/rtdb/audit_axioms.py --module RTDB.System --module RTDB.System.Assumptions.ErasureSettlement` (verification/rtdb): exit 0

Result: PASS

The build completed 114 jobs and the axiom audit checked 11,762 built RTDB declarations.
The gate also sees the untracked local Lake cache.
The tested and current proof inputs have fingerprint `7bd8b7bdfb3ada8eba6791ab9dde7a841a497ff3a071c959974ac9dce517a96b`.
At the tested SHA or the parent of the evidence commit, follow `RTDB` imports from `RTDB.System` and `RTDB.System.Assumptions.ErasureSettlement` to collect 113 proof sources.
Include `verification/rtdb/{audit_axioms.py,gate.py,lakefile.lean,lake-manifest.json,lean-toolchain,tools.env}`, sort the repository-relative paths, and hash one `<path> <git blob SHA>\n` line per path.
Use `git rev-parse <SHA>:<path>` for each Git blob SHA and `-` for the absent manifest.
The local ref `kernel/r-w10-settlement-revision-checked-20261203` preserves the tested SHA across rebases.
