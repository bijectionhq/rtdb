# W0 W10-native-terminal-readback

- SHA: `974cd7bdb32e67ca896d5e5df22b67d6d39b897a`
- Host: `sachas-mini-2.home`
- Range: `HEAD^..HEAD`
- Worktree changes: present
- free_disk_gib: 30.8
- lean: Lean (version 4.35.0, arm64-apple-darwin24.6.0, commit eb6cafb7290e8bd5f2937522d8d804f58f02bafc, Release)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/code/lk-kernel-wave/heavy.sh /Users/sachaichbiah/.elan/bin/lake +leanprover/lean4:v4.35.0 build RTDB.System RTDB.System.Assumptions.ErasureSettlement` (verification/rtdb): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/.local/share/mise/installs/python/3.13/bin/python3 /Users/sachaichbiah/code/kernel-wave/r-w10-system/verification/rtdb/audit_axioms.py --module RTDB.System --module RTDB.System.Assumptions.ErasureSettlement` (verification/rtdb): exit 0

Result: PASS

Lake completed 114 jobs and the strict axiom and clock-fence audit checked 11,991 RTDB declarations.
The tracked worktree matched the tested commit, and the local `.lake` cache was untracked.
The tested proof commit and the landed parent of this evidence have identical proof inputs.
The fingerprint is `df4875994d2f2c6e2aa9975b8a2e2de6a0ac94a62e23a3d9f8e1e6b5c8fa064d`, computed from sorted `path blob-id` rows for the 113 transitive RTDB modules, `audit_axioms.py`, `gate.py`, `lakefile.lean`, `lake-manifest.json`, `lean-toolchain` and `tools.env` under `verification/rtdb`.
The manifest row uses `-` for the absent tracked file.
