# W0 W10-held-kafka-link

- SHA: `8987c4dda0e332b880ea233aa845b45f7fc08361`
- Host: `sachas-mini-2.home`
- Range: `HEAD^..HEAD`
- Worktree changes: present
- free_disk_gib: 30.8
- lean: Lean (version 4.35.0, arm64-apple-darwin24.6.0, commit eb6cafb7290e8bd5f2937522d8d804f58f02bafc, Release)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/code/lk-kernel-wave/heavy.sh /Users/sachaichbiah/.elan/bin/lake +leanprover/lean4:v4.35.0 build RTDB.System RTDB.System.Default.HeldEvidence` (verification/rtdb): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/.local/share/mise/installs/python/3.13/bin/python3 /Users/sachaichbiah/code/kernel-wave/r-w10-system/verification/rtdb/audit_axioms.py --module RTDB.System --module RTDB.System.Default.HeldEvidence` (verification/rtdb): exit 0

Result: PASS

Lake completed 114 jobs and the axiom audit checked 11,808 RTDB declarations.
The tracked worktree matched the tested commit, and the local `.lake` cache was untracked.
The tested proof commit and the landed parent of this evidence have identical proof inputs.
The fingerprint is `05a9c3a2b7f91668b5aedac66094aa23be398ce0e711d81efee72d11f321c584`, computed from sorted `path blob-id` rows for the 113 transitive RTDB modules, `audit_axioms.py`, `gate.py`, `lakefile.lean`, `lake-manifest.json`, `lean-toolchain` and `tools.env` under `verification/rtdb`.
The manifest row uses `-` for the absent tracked file.
