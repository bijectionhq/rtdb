# W0 W10-segment-key-at-decryption

- SHA: `cd626c17bf2af06b8db060970de11b35b39b22be`
- Host: `sachas-mini-2.home`
- Range: `HEAD..HEAD`
- Worktree changes: present
- free_disk_gib: 39.7
- lean: Lean (version 4.35.0, arm64-apple-darwin24.6.0, commit eb6cafb7290e8bd5f2937522d8d804f58f02bafc, Release)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/rtdb-w10-quorum-overlap.SleGm3/heavy-guard /Users/sachaichbiah/.elan/bin/lake +leanprover/lean4:v4.35.0 build RTDB.System RTDB.System.Assumptions.KeyLease` (verification/rtdb): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/.local/share/mise/installs/python/3.13/bin/python3 /Users/sachaichbiah/code/kernel-wave/r-w10-system/verification/rtdb/audit_axioms.py --module RTDB.System --module RTDB.System.Assumptions.KeyLease` (verification/rtdb): exit 0
- Tested source tree: `4b033fec10f64e3860e363c0918944974f636c31`
- Matching rebased proof revision: the parent of the commit that adds this receipt.
- Proof inputs: 134 RTDB modules, pinned Logkeeper `c28ee87a61c5c7ea2da725342bd18de174c9d6a7`, and fingerprint `637c72b0d1f9d90f445371352f3702bd47c988770c732d8e31f916c5ee0f430f` before and after the rebase.
- The fingerprint is SHA-256 over sorted `path blob-id` rows with a newline after each row.
  The paths cover `RTDB.System`, `RTDB.System.Assumptions.KeyLease`, their transitive RTDB imports, and the six verification inputs under `verification/rtdb/` (`audit_axioms.py`, `gate.py`, `lakefile.lean`, `lake-manifest.json`, `lean-toolchain`, and `tools.env`).
- Lean completed 141 jobs. The audit checked source fences and 13,092 RTDB declarations.
- The lease fixture checks a valid checkout one nanosecond before expiry and invalid use exactly at expiry.

Result: PASS
