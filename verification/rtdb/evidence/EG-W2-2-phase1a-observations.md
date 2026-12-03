# EG-W2 2-phase1a-observations

- SHA: `20a797bf2de8d98cfc74e05b03d9c4405a7e6329`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 38.6
- lean: Lean (version 4.35.0, arm64-apple-darwin24.6.0, commit eb6cafb7290e8bd5f2937522d8d804f58f02bafc, Release)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /private/tmp/eg-w2-sim-chalk.PlrVHt/cell-heavy-guard /Users/sachaichbiah/.elan/bin/lake +leanprover/lean4:v4.35.0 build RTDB.System.Sim` (verification/rtdb): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/.local/share/mise/installs/python/3.13/bin/python3 /private/tmp/eg-w2-sim-observations.1Y5jKr/verification/rtdb/audit_axioms.py --module RTDB.System.Sim` (verification/rtdb): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/.elan/bin/lake env lean /Users/sachaichbiah/code/rtdb-kernel-wave/reports/eg-w2-sim-wip/Phase1aObservationsAxioms.lean` (verification/rtdb): exit 0

Result: PASS

The semaphore admitted the build with 42.3 GiB free.
The build completed 35 jobs and the axiom audit checked 4,551 RTDB declarations.

The named theorems below depend on `propext` and `Quot.sound`.

- `unanswered_client_request_rejected`
- `repeated_client_answer_rejected`
- `route_lookup_without_retry_rejected`
- `unrelated_route_trigger_rejected`
- `different_database_route_trigger_rejected`
- `periodic_route_scan_rejected`
- `route_name_binding_rejected`
- `missing_canary_scan_rejected`
- `live_decryption_after_erasure_rejected`
- `plaintext_after_erasure_rejected`

The build also ran the framed client-answer, clock and canary decoder examples.
The native whole-cell producer, its red corpus and phase closure remain unverified.
