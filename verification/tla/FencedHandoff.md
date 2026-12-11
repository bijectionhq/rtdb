# R84 fenced handoff

The model uses one ledger, a cell directory and lineage register, and a configurable set of data databases and slots.
Ledger positions are counters on each lineage, data positions are local witnesses, and sealed ranges are sets of points in the bounded lineage universe.
The profiles divide the interleavings into seat transfer, split, merge, admission during a split, data recovery, first enrollment, writer open, admission, ledger rewind, sweep, competing forks, consecutive losses, cell rebuild, and wire boundary checks.
The small configurations use two data databases, two slots, and two progress-clock ticks.
Each data incarnation or outage is injected at most once per applicable actor.
A data identity created by lifecycle recovery uses the same model index, with a new incarnation for its claims and receipts.

TH5 uses weak fairness on sweep, timeout, abort, and the per-database progress actions.
Expiry makes `Unassign` eligible during the next ledger commit opportunity.
Ticks measure time since durable progress and stop advancing during that commit opportunity.
Weak fairness guarantees that the enabled abort eventually commits and assigns no elapsed time to TLA+ stuttering.
The assigned order must end even if one data database remains unavailable.
The remaining completion obligations assume eventual availability.

## Appendix D re-traces

TH10 tracks stamped lineages and the lineages that reached re-seat.
A rebuild may discard a tentative, unstamped CAS, as F6 explicitly permits.
The authoritative lineage must survive rebuild, and a generation may identify only one stamped lineage.
Rebuild scans live roots including parked roots, adds all retained issuer pairs and stamp floors to its generation calculation, and recovers the sealed ranges from the highest stamps and the roots.
The model retains issuer pairs across compaction and incarnation changes.

- **P1, superseded seal (TH9) is excluded.** `Restore` swaps at generation 1, stamps and lists its targets.
  Before it seals a target, `RestoreAgain` swaps at generation 2.
  A seal judged now under `(1, Restore)` fails issuer equality even though its range is within the retired set.
  A seal already judged before the swap may append while the target's floor is at most 1, with the old retired-range check recorded at decision.
  Once generation 2 reaches the target, the same delayed append fails the atomic floor check.
- **P2, rebuild between swap and re-seat (F6) is excluded.** `Restore` swaps at generation 1.
  A rebuild before its stamp recovers generation 0 and the driver is still in the stamp phase.
  The attempted stamp sees `register-behind` and returns to swap, which regenerates the same pair.
  A rebuild after the stamp and before re-seat recovers generation 1 from the ledger root even while the data confirms remain at generation 0.
  The driver runs the re-read of its stamp before it re-seats.

## New TH10 violation

The unmutated `stamp-race` profile separates the stamp's cell decision from its local append.
`Restore` swaps to generation 1 and passes the exact issuer check.
The cell store is then lost before the append, and the rebuild recovers generation 0.
A second driver starts the ledger at `Fork`, which dominates the recovered `Root`, and the swap assigns generation 1 again.
The pending `Restore` stamp can append on its own database at either side of the second swap, because it already passed the decision and its local floor is still 0.
The `Fork` stamp then passes its check at generation 1 and appends on a different database.
Re-reading before re-seat can stop the first driver, but both conflicting stamps are already durable.
The new focused case checks uniqueness directly, so TLC reaches the two-stamp state even if the full TH10 invariant can fail earlier.
The trace assumes a previously approved local stamp can survive the cell-store rebuild, which has no step that drains or invalidates those approvals.

The focused `FencedHandoff_design_stale_seal.cfg` and `FencedHandoff_design_rebuild.cfg` check the amended traces without mutation.
`FencedHandoff_design_delayed_stamp.cfg` expects the new uniqueness violation without mutation.
`FencedHandoff.cfg` includes the delayed-stamp profile and checks TH10.
`FencedHandoff_protocol.cfg` checks the other profiles separately.

## Appendix A controls

Each named mutation has a standalone configuration, and the case manifest requires the corresponding invariant violation.
The encoding probes model wire decisions at the interface, with executable encoding, join, and range proofs recorded in `PROOF-TASKS.md`.

| Round and finding | Controls |
| --- | --- |
| 1 cross-database Xact | `foreign_xact` |
| 1 B1, B2, B3 | `reuse_lineage_key`, `global_mixed_s1`, `skip_sweep` |
| 1 M1–M6 | `retain_receipt`, `retain_confirmation`, `skip_start_read`, `n1_checkpoint_gate`, `route_tenure_consumer`, `wrong_principal`, `zero_fence`, `non_equal_claim` |
| 1 minors and W1 | `reuse_applied_tag`, `absent_means_sealed`, `n1_extra_checkpoint`, `cut_fence_read` |
| 2 N1–N4 | `exact_prefix_seal`, `roster_only_sweep`, `no_s0`, `roster_guard` |
| 2 N5–N7 | `speculative_reply`, `cut_fence_read`, `broad_confirm`, `wrong_principal`, `omit_epoch_key`, `empty_loss_gate` |
| 2 N8 | `truncate_pages`, `skip_expected_incarnation`, `exact_prefix_seal`, `rewind_register`, `drop_donor_head`, `incomplete_cut` |
| 3 R1–R4 and cell scope | `skip_other_ids`, `append_before_enroll`, `skip_inherited_open`, `unfolded_owner`, `skip_free_slots`, `transfer_assigned`, `skip_topology_reissue`, `cross_cell` |
| 4 B1, M1, M2 | `post_listing_confirm`, `check_before_enroll`, `mutual_sealing`, `unfolded_owner`, `no_unassign` |
| 4 minors | `omit_orphan_join`, `skip_cold_roots`, `cross_cell`, `store_blocks_claims` |
| 5 L1, L2, L2b | `equality_swap`, `unconditional_swap`, `hold_grants`, `reenroll_plain_wake` |
| 5 minors | `outage_superseded`, `cleanup_after_write`, `assign_based_timer` |
| Appendix D P1 and P2 | `stamp_unchecked_issuer`, `act_before_stamp`, `rebuild_by_confirm`, `no_stamp_floor` |

The repository harness discovers the model and controls through `verification/cases/tla-FencedHandoff.json`.

The four Appendix D controls exercise, respectively, a superseded stamp judged after the swap (TH9), re-seat under an unstamped issuer (TH10), a rebuild after a stamp but before a confirm (F6), and a previously judged seal that lands after a newer target stamp (TH9).

## TLC replay

TLC 1.7.4 completed both Appendix D re-traces and found the expected invariant violation in all 55 mutation controls.
It reproduced TH10 in the combined safety run and the two durable generation-1 stamps in the focused design case.
The full protocol run with TH5 exceeded the harness's 120-second limit.
The combined run initially reproduced an existing TH2 model error after disposal, which this model corrects by applying the disposal guard to the claim predicate as well as the write action.
