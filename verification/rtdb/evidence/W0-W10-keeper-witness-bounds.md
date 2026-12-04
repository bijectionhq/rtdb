# W0 W10-keeper-witness-bounds

- SHA: `457c34600dd306d4c1d4574ca1273c36b3343c0b`
- Host: `sachas-mini-2.home`
- Range: `HEAD..HEAD`
- Worktree changes: present
- free_disk_gib: 34.9
- lean: Lean (version 4.35.0, arm64-apple-darwin24.6.0, commit eb6cafb7290e8bd5f2937522d8d804f58f02bafc, Release)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/rtdb-w10-quorum-overlap.SleGm3/heavy-guard /Users/sachaichbiah/.elan/bin/lake +leanprover/lean4:v4.35.0 build RTDB.System RTDB.System.Assumptions.RecordedTime` (verification/rtdb): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/.local/share/mise/installs/python/3.13/bin/python3 /Users/sachaichbiah/code/kernel-wave/r-w10-system/verification/rtdb/audit_axioms.py --module RTDB.System --module RTDB.System.Assumptions.RecordedTime` (verification/rtdb): exit 0
- Tested source tree: `94c619d815e483738ffc719ee95531d5e57348d7`
- Matching rebased proof revision: the parent of the commit that adds this receipt.
- Proof inputs: 134 RTDB modules, pinned Logkeeper `c28ee87a61c5c7ea2da725342bd18de174c9d6a7`, and fingerprint `97bc86840d72f7bb0872ae9244107f3d9d95a6eb78a7ac9bfbec45662fc67127`.
- The fingerprint is SHA-256 over sorted `path blob-id` rows with a newline after each row.
  The paths cover `RTDB.System`, `RTDB.System.Assumptions.RecordedTime`, their transitive RTDB imports, and the six verification inputs under `verification/rtdb/` (`audit_axioms.py`, `gate.py`, `lakefile.lean`, `lake-manifest.json`, `lean-toolchain`, and `tools.env`).
- Lean completed 141 jobs. The audit checked source fences and 13,096 RTDB declarations.
- The fixture uses two fast keeper clocks within the error bound whose raw minimum reaches an expiry before true time does.

Result: PASS
