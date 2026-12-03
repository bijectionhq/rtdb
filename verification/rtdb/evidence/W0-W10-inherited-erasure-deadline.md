# W0 W10-inherited-erasure-deadline

- SHA: `af0ba92ebd561d8c7cb7415c8b0f617e0055b434`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: present
- free_disk_gib: 45.7
- lean: Lean (version 4.35.0, arm64-apple-darwin24.6.0, commit eb6cafb7290e8bd5f2937522d8d804f58f02bafc, Release)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 /tmp/rtdb-w10-inherited-erasure.f3vyYs/check-max-control.py` (.): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /tmp/rtdb-w10-quorum-overlap.SleGm3/heavy-guard /Users/sachaichbiah/.elan/bin/lake +leanprover/lean4:v4.35.0 build RTDB.System RTDB.System.Assumptions.Erasure` (verification/rtdb): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/.local/share/mise/installs/python/3.13/bin/python3 /Users/sachaichbiah/code/kernel-wave/r-w10-system/verification/rtdb/audit_axioms.py --module RTDB.System --module RTDB.System.Assumptions.Erasure` (verification/rtdb): exit 0

Result: PASS

The System build passed 130 jobs.
The source fences passed and the audit checked 12,870 RTDB declarations.
The landed proof `57ec3730f6db13901088d71bce32ca9c4fbcf0f5` matches the audited RTDB sources and gate inputs.
The 129-module transitive closure of `RTDB.System` and `RTDB.System.Assumptions.Erasure`, together with the gate inputs, has fingerprint `b126e3a7d63ae0b5ec9fdbc8851616b8f2074b6486a196f577cb772e94b7a53c` at both commits.
The [first-settlement receipt](W0-W10-first-key-settlement-direct.md) defines the fingerprint procedure.
The worktree changes were generated Lean cache files.

The scratch control copied `later_pulls_keep_a_due_inherited_read_withheld` and replaced `foldl min` with `foldl max` in the concrete assertion.
Lean rejected that assertion at `decide` because later observations at 12 and 14 move the cached deadline beyond the read time 11.
The cut and applied positions both equal the erasure position in the fixture, so the inherited-read branch determines the refusal.
The gate checks the Lean projection of the merge. The runtime pull qualification remains open.
