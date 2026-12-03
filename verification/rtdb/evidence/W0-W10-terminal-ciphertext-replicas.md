# W0 W10-terminal-ciphertext-replicas

- SHA: `9d466439caf101666c45ac37282da58d86c0e636`
- Host: `sachas-mini-2.home`
- Range: `HEAD^..HEAD`
- Worktree changes: present
- free_disk_gib: 30.2
- lean: Lean (version 4.35.0, arm64-apple-darwin24.6.0, commit eb6cafb7290e8bd5f2937522d8d804f58f02bafc, Release)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/code/lk-kernel-wave/heavy.sh /Users/sachaichbiah/.elan/bin/lake +leanprover/lean4:v4.35.0 build RTDB.System RTDB.System.Assumptions.ErasureReceipts` (verification/rtdb): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/.local/share/mise/installs/python/3.13/bin/python3 /Users/sachaichbiah/code/kernel-wave/r-w10-system/verification/rtdb/audit_axioms.py --module RTDB.System --module RTDB.System.Assumptions.ErasureReceipts` (verification/rtdb): exit 0

Result: PASS

Lake completed 114 jobs and the strict axiom and clock-fence audit checked 11,858 RTDB declarations.
The tracked worktree matched the tested commit, and the local `.lake` cache was untracked.
The tested proof commit and the landed parent of this evidence have identical proof inputs.
The fingerprint is `33ee0b70d24c67981b8adcb9def41f0d8c3af24c10bd166aae8e3fef108b3cde`, computed from sorted `path blob-id` rows for the 113 transitive RTDB modules, `audit_axioms.py`, `gate.py`, `lakefile.lean`, `lake-manifest.json`, `lean-toolchain` and `tools.env` under `verification/rtdb`.
The manifest row uses `-` for the absent tracked file.
