# EG-W2 2-identity-clocks

- SHA: `05ecb8db03732af918c5fdcff5927c1b85b80de0`
- Host: `sachas-mini.home`
- Range: `HEAD..HEAD`
- Worktree changes: none
- free_disk_gib: 58.5
- lean: Lean (version 4.35.0, arm64-apple-darwin24.6.0, commit eb6cafb7290e8bd5f2937522d8d804f58f02bafc, Release)
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /private/tmp/eg-w2-sim-chalk.PlrVHt/cell-heavy-guard /Users/sachaichbiah/.elan/bin/lake +leanprover/lean4:v4.35.0 build RTDB.System.Sim.Oracles.Identity RTDB.System.Sim.Oracles.Clocks` (verification/rtdb): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/.local/share/mise/installs/python/3.13/bin/python3 /private/tmp/eg-w2-sim-clocks.eUKHwA/verification/rtdb/audit_axioms.py --module RTDB.System.Sim.Oracles.Identity --module RTDB.System.Sim.Oracles.Clocks` (verification/rtdb): exit 0
- `BIJECTION_LOCAL_EXECUTION=owner-authorized /Users/sachaichbiah/.elan/bin/lake env lean /Users/sachaichbiah/code/rtdb-kernel-wave/reports/eg-w2-sim-wip/IdentityClocksAxioms.lean` (verification/rtdb): exit 0

Result: PASS

The semaphore admitted the build with 39.3 GiB free.
The build completed seven jobs and the axiom audit checked 2,256 RTDB declarations.

The named theorems below depend on `propext` and `Quot.sound`.

- `replacement_incarnation_rejected`
- `relocated_commit_rejected`
- `changed_commit_digest_rejected`
- `missing_committed_entry_rejected`
- `lost_placement_token_rejected`
- `moved_cursor_snapshot_rejected`
- `cross_host_safety_comparison_rejected`
- `boot_change_invalidates_lease`
- `slow_clock_does_not_extend_service`
- `late_erased_view_disclosure_rejected`
- `stamp_without_bounded_honest_sample_rejected`
- `untimed_failure_remains_a_failure`

The receipt covers the typed placement and clock oracles.
The native placement and clock-fault projections remain unverified.
