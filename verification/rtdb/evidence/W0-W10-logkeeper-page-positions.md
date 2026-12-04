# W0 W10-logkeeper-page-positions

- SHA: `fcb924d7758fc7d57a4432aed1fbae6204c5936a`
- Host: `sachas-mini-2.home`
- Range: `HEAD..HEAD`
- Worktree changes: present
- free_disk_gib: 32.8
- lean: Lean (version 4.35.0, arm64-apple-darwin24.6.0, commit eb6cafb7290e8bd5f2937522d8d804f58f02bafc, Release)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/rtdb-w10-page-positions.hnF1QZ/heavy-guard /Users/sachaichbiah/.elan/bin/lake +leanprover/lean4:v4.35.0 build RTDB.System RTDB.System.Multi.Logkeeper` (verification/rtdb): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/.local/share/mise/installs/python/3.13/bin/python3 /Users/sachaichbiah/code/kernel-wave/r-w10-system/verification/rtdb/audit_axioms.py --module RTDB.System --module RTDB.System.Multi.Logkeeper` (verification/rtdb): exit 0
- Tested source tree: `61d0b2852bd9d1f429e159163cf5213e30af4ccf`
- Matching rebased proof revision: the parent of the commit that adds this receipt.
- Proof inputs: 134 RTDB modules, pinned Logkeeper `c28ee87a61c5c7ea2da725342bd18de174c9d6a7`, and fingerprint `60a7c64503bcd8119af2ffeec342c22e87ad099e50f9c8279292a2af8c839447`.
- The fingerprint is SHA-256 over sorted `path blob-id` rows with a newline after each row.
  The paths cover `RTDB.System`, `RTDB.System.Multi.Logkeeper`, their transitive RTDB imports, and the six verification inputs under `verification/rtdb/` (`audit_axioms.py`, `gate.py`, `lakefile.lean`, `lake-manifest.json`, `lean-toolchain`, and `tools.env`).
- Lean completed 141 jobs. The audit checked source fences and 13,109 RTDB declarations.
- The fixture numbers the first two child records at 11 and 12 after cap 10 and excludes the first record at 21, the result of adding an erroneous offset of 10.

Result: PASS
