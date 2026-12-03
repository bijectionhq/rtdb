# W0 W10-terminal-disposal-revisions

- SHA: `8e065499569715a7195a5d5d5be5244d0a09b311`
- Host: `sachas-mini-2.home`
- Range: `HEAD^..HEAD`
- Worktree changes: present
- free_disk_gib: 30.1
- lean: Lean (version 4.35.0, arm64-apple-darwin24.6.0, commit eb6cafb7290e8bd5f2937522d8d804f58f02bafc, Release)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/code/lk-kernel-wave/heavy.sh /Users/sachaichbiah/.elan/bin/lake +leanprover/lean4:v4.35.0 build RTDB.System RTDB.System.Assumptions.ErasureSettlement RTDB.System.Units RTDB.System.Assumptions.DeclaredLoss` (verification/rtdb): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/.local/share/mise/installs/python/3.13/bin/python3 /Users/sachaichbiah/code/kernel-wave/r-w10-system/verification/rtdb/audit_axioms.py --module RTDB.System --module RTDB.System.Assumptions.ErasureSettlement --module RTDB.System.Units --module RTDB.System.Assumptions.DeclaredLoss` (verification/rtdb): exit 0

Result: PASS

Lake completed 114 jobs and the strict axiom and clock-fence audit checked 11,856 RTDB declarations.
The tracked worktree matched the tested commit, and the local `.lake` cache was untracked.
The tested proof commit and the landed parent of this evidence have identical proof inputs.
The fingerprint is `18c29375ab45e78694e26f884233c9584d16f59cd0aae50288f5536d45ff5f8a`, computed from sorted `path blob-id` rows for the 113 transitive RTDB modules, `audit_axioms.py`, `gate.py`, `lakefile.lean`, `lake-manifest.json`, `lean-toolchain` and `tools.env` under `verification/rtdb`.
The manifest row uses `-` for the absent tracked file.
