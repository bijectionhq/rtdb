# W6 WF1-lean

- SHA: `42af64696ac26014c00bffaa77fdb27365ce0a1e`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 30.1
- lean: Lean (version 4.35.0, arm64-apple-darwin24.6.0, commit eb6cafb7290e8bd5f2937522d8d804f58f02bafc, Release)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/code/lk-kernel-wave/heavy.sh /Users/sachaichbiah/.elan/bin/lake +leanprover/lean4:v4.35.0 build RTDB` (verification/rtdb): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/.local/share/mise/installs/python/3.13/bin/python3 /Users/sachaichbiah/code/kernel-wave/r-evidence/verification/rtdb/audit_axioms.py --module RTDB` (verification/rtdb): exit 0

Result: PASS

A fresh Lake directory was used for the build.
Lake completed 191 jobs and the axiom audit checked 15,462 declarations.

### Input digests

Each group is SHA-256 over sorted repository-relative paths, a NUL separator, and the raw SHA-256 of each file.

- RTDB root, proof sources and tracked fixtures (193 files) — `9e2015a4e8e01c065c7088b87c29e91727e46da672a32aa546daf6e4d8fa6431`
- Core proofs (21 files) — `f74869871c69b0e3414edabb59453a00d28c596c2721b35c8ef4d530319a7203`
- Lake configuration and toolchain pin (2 files) — `6126a4ba85908876ba6abd6ba8760663dafed5c2e156cec65772acff25218e39`
- Gate runner, axiom audit and environment pins (3 files) — `75a42e5fe3420c2cd09590616f845064d9d23708e6874875a0840f7194967cd4`

### Checklist coverage

- C1-Fold, C1-Control, C1-Resolve and C1-Values are imported by `RTDB.lean`.
- C2-session-install is checked by the axiom and import audit.
- `fold_append` in `RTDB.Core.Fold` ([line 20](../RTDB/Core/Fold.lean#L20)).
- `fold_congr` in `RTDB.Core.Fold` ([line 24](../RTDB/Core/Fold.lean#L24)).
- `control_invariance` in `RTDB.Core.Fold` ([line 32](../RTDB/Core/Fold.lean#L32)).
- `product_fold` in `RTDB.Core.Fold` ([line 42](../RTDB/Core/Fold.lean#L42)).
- `intake_monotone` in `RTDB.Core.Fold` ([line 170](../RTDB/Core/Fold.lean#L170)).
- `resume_exact` in `RTDB.Core.Fold` ([line 211](../RTDB/Core/Fold.lean#L211)).
- `replay_from_exact` in `RTDB.Core.Fold` ([line 51](../RTDB/Core/Fold.lean#L51)).
- `attach_unique` in `RTDB.Core.Control` ([line 46](../RTDB/Core/Control.lean#L46)).
- `detach_terminal` in `RTDB.Core.Control` ([line 147](../RTDB/Core/Control.lean#L147)).
- `resolve_serializable` in `RTDB.Core.Resolve` ([line 45](../RTDB/Core/Resolve.lean#L45)).
- `retry_one_effect` in `RTDB.Core.Resolve` ([line 607](../RTDB/Core/Resolve.lean#L607)).
- `retry_expired_refused` in `RTDB.Core.Resolve` ([line 624](../RTDB/Core/Resolve.lean#L624)).
- `retry_unverifiable_definite` in `RTDB.Core.Resolve` ([line 631](../RTDB/Core/Resolve.lean#L631)).
- `resume_from_intake_hw_restarts_at_an_applied_submission` in `RTDB.Core.Controls` ([line 21](../RTDB/Core/Controls.lean#L21)).
- `redacted_retry_claims_success_violates_definite_refusal` in `RTDB.Core.Controls` ([line 166](../RTDB/Core/Controls.lean#L166)).

The resume control is the NC36 negative case.
The retry-expiration theorem is the named Lean evidence for G10.3.
