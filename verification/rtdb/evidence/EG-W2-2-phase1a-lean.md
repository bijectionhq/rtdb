# EG-W2 2-phase1a-lean

- SHA: `2720b477a51e031aca74824a1b23b5ac0bf17851`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 29.4
- lean: Lean (version 4.35.0, arm64-apple-darwin24.6.0, commit eb6cafb7290e8bd5f2937522d8d804f58f02bafc, Release)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /private/tmp/eg-w2-sim-chalk.PlrVHt/cell-heavy-guard /Users/sachaichbiah/.elan/bin/lake +leanprover/lean4:v4.35.0 build RTDB.System.Sim` (verification/rtdb): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/.local/share/mise/installs/python/3.13/bin/python3 /private/tmp/eg-w2-sim-progress.VZhXis/verification/rtdb/audit_axioms.py --module RTDB.System.Sim` (verification/rtdb): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/system/cell/closure.py --check-registry` (repository root): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/.elan/bin/lake env lean /Users/sachaichbiah/code/rtdb-kernel-wave/reports/eg-w2-sim-wip/Phase1aAxioms.lean` (verification/rtdb): exit 0

Result: PASS

The semaphore admitted the build with 57.6 GiB free.
The build completed 29 jobs and the axiom audit checked 3,951 RTDB declarations.
The registered file matched the Lean registry.

The named theorems below depend on `propext` and `Quot.sound`.

- `fork_copy_rejected`
- `reachable_delete_rejected`
- `collection_with_unreachable_object_rejected`
- `missing_canary_scan_rejected`
- `live_decryption_after_erasure_rejected`
- `plaintext_after_erasure_rejected`
- `wake_hydration_rejected`
- `larger_history_twin_data_read_rejected`
- `common_data_read_rejected`
- `late_failover_rejected`
- `timely_holder_fence_rejected`
- `uncompleted_admitted_request_rejected`

The receipt covers Lean and the registry comparison.
The native whole-cell replay and production red tapes remain unverified.
