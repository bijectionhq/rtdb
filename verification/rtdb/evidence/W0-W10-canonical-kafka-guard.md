# W0 W10-canonical-kafka-guard

- SHA: `02f1c879d774519e37f4bb1a3b4d9eefea4ed1da`
- Host: `sachas-mini-2.home`
- Range: `HEAD~2..HEAD~1`
- Worktree changes: present
- free_disk_gib: 30.0
- lean: Lean (version 4.35.0, arm64-apple-darwin24.6.0, commit eb6cafb7290e8bd5f2937522d8d804f58f02bafc, Release)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/code/lk-kernel-wave/heavy.sh /Users/sachaichbiah/.elan/bin/lake +leanprover/lean4:v4.35.0 build RTDB.System RTDB.System.Default.Port` (verification/rtdb): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/.local/share/mise/installs/python/3.13/bin/python3 /Users/sachaichbiah/code/kernel-wave/r-w10-system/verification/rtdb/audit_axioms.py --module RTDB.System --module RTDB.System.Default.Port` (verification/rtdb): exit 0

Result: PASS

Lake completed 114 jobs and the axiom audit checked 11,780 RTDB declarations.
The tracked worktree matched the tested commit, and the local `.lake` cache was untracked.
This run includes the updated native clock laws in `Core/History/Time.lean`.
The tested proof commit `6ce359c906` and the landed parent of this evidence have identical proof inputs.
The fingerprint is `608f612fb8a81928efa4f31d9aa838a7a351f3bbb07f771762a97a8c905fd491`, computed from sorted `path blob-id` rows for the 113 transitive RTDB modules, `audit_axioms.py`, `gate.py`, `lakefile.lean`, `lake-manifest.json`, `lean-toolchain` and `tools.env` under `verification/rtdb`.
The manifest row uses `-` for the absent tracked file.
