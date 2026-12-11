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

## Design counterexamples

These traces are derived from the actions and await TLC replay.

- **TH9 superseded seal.** The driver for `(id, 1, 0)` wins its swap and reaches sealing before any target is sealed.
  The driver for `(id, 2, 0)` wins the next swap.
  The first driver then submits `[id‖0‖0, id‖1‖0)`.
  The new register permits the range, and `SealFenceRange` carries no expected current lineage to identify the submitting driver.
  The append changes the target's register after the driver's authority was superseded, contrary to F7 and TH9.
- **F6 rebuild after an in-flight swap.** A restore swaps the cell register from `(id, 0, 0)` to `(id, 1, 0)` and the cell register store is lost before any re-admission confirms the winner.
  Every live data root still confirms only `(id, 0, 0)`.
  The specified rebuild therefore reconstructs the previous lineage, contrary to F6's requirement that the lineage register never rewind.
  This witness exercises the prescribed rebuild after store loss, with ordinary cell rewind outside the state machine.

`FencedHandoff.cfg` retains the TH9 check and includes its counterexample profile.
`FencedHandoff_protocol.cfg` runs the same laws over the remaining normal profiles so the known TH9 counterexample does not stop the rest of the exploration.
The two focused `FencedHandoff_design_*.cfg` cases check the specific invariant of each unmodified design trace.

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

The repository harness discovers the model and controls through `verification/cases/tla-FencedHandoff.json`.
