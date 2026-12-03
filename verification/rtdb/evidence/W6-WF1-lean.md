# W6 WF1-lean

- SHA: `11bc30bd2b48247107728dd810d4237ad9e2c8e2`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 70.5
- lean: Lean (version 4.35.0, arm64-apple-darwin24.6.0, commit eb6cafb7290e8bd5f2937522d8d804f58f02bafc, Release)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/code/rtdb-kernel-wave/reports/r-evidence-run.pa5ROU/w0-heavy.sh /Users/sachaichbiah/.elan/bin/lake +leanprover/lean4:v4.35.0 build RTDB` (verification/rtdb): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/.local/share/mise/installs/python/3.13/bin/python3 /Users/sachaichbiah/code/kernel-wave/r-evidence/verification/rtdb/audit_axioms.py --module RTDB` (verification/rtdb): exit 0

Result: PASS

A fresh Lake build directory was used for the build.
Lake completed 207 jobs.
Audited 17195 RTDB declarations

### Input digests

Each group is SHA-256 over sorted repository-relative paths, a NUL separator, and the raw SHA-256 of each file.

- RTDB root, proof sources and tracked fixtures (226 files) — `f04ef9144158ce9b2b8120f2683ab0a178ca08135b4fc13573771eea5ded5195`
- Core proofs (21 files) — `e40ae37d20dc152ace7dd1f0473a506b2a25600009f69212dfb610603774901f`
- Lake configuration and toolchain pin (2 files) — `545d8a537aa24aa1efe33387a163a23afe41958888764e70036d3733260cd341`
- Gate runner, axiom audit and environment pins (3 files) — `8f4656da52def9e56ec924843a54305e6de789c34a5dc75afbdbd0ce44b7de33`

### Checklist coverage

- RTDB imports the C1-Fold, C1-Control, C1-Resolve and C1-Values modules.
- The import and axiom audit checks C2-session-install.
- `fold_append` in `RTDB.Core.Fold` ([line 20](../RTDB/Core/Fold.lean#L20)).
- `fold_congr` in `RTDB.Core.Fold` ([line 24](../RTDB/Core/Fold.lean#L24)).
- `control_invariance` in `RTDB.Core.Fold` ([line 32](../RTDB/Core/Fold.lean#L32)).
- `product_fold` in `RTDB.Core.Fold` ([line 42](../RTDB/Core/Fold.lean#L42)).
- `intake_monotone` in `RTDB.Core.Fold` ([line 170](../RTDB/Core/Fold.lean#L170)).
- `resume_exact` in `RTDB.Core.Fold` ([line 216](../RTDB/Core/Fold.lean#L216)).
- `replay_from_exact` in `RTDB.Core.Fold` ([line 51](../RTDB/Core/Fold.lean#L51)).
- `attach_unique` in `RTDB.Core.Control` ([line 46](../RTDB/Core/Control.lean#L46)).
- `detach_terminal` in `RTDB.Core.Control` ([line 147](../RTDB/Core/Control.lean#L147)).
- `resolve_serializable` in `RTDB.Core.Resolve` ([line 45](../RTDB/Core/Resolve.lean#L45)).
- `retry_one_effect` in `RTDB.Core.Resolve` ([line 612](../RTDB/Core/Resolve.lean#L612)).
- `retry_expired_refused` in `RTDB.Core.Resolve` ([line 629](../RTDB/Core/Resolve.lean#L629)).
- `retry_unverifiable_definite` in `RTDB.Core.Resolve` ([line 642](../RTDB/Core/Resolve.lean#L642)).
- `resume_from_intake_hw_violates_resume_exact` in `RTDB.Core.Controls` ([line 33](../RTDB/Core/Controls.lean#L33)).
- `redacted_retry_claims_success_violates_definite_refusal` in `RTDB.Core.Controls` ([line 187](../RTDB/Core/Controls.lean#L187)).

The resume control proves the NC36 negative case.
The retry-expiration theorem covers definite refusal in G10.3.
