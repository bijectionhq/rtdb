import RTDB.Link.Generated
import RTDB.Writer.Burst

namespace RTDB.Link.writer_burst

open RTDB.Writer

theorem link_nonempty_window_spec (slots : Nat) :
    nonempty_window_spec slots = Burst.nonemptyWindow slots := by
  unfold nonempty_window_spec Burst.nonemptyWindow
  split <;> omega

theorem link_mutation_cost_spec (records : Nat) :
    mutation_cost_spec records = Burst.mutationCost records := by
  unfold mutation_cost_spec Burst.mutationCost
  split <;> omega

theorem link_append_idle_spec (in_flight unclaimed : Bool) :
    append_idle_spec in_flight unclaimed ↔ Burst.appendIdle in_flight unclaimed := by
  unfold append_idle_spec Burst.appendIdle
  grind

theorem link_deadline_must_wait_spec (deadlines in_flight : Bool) :
    deadline_must_wait_spec deadlines in_flight ↔ Burst.deadlineMustWait deadlines in_flight := by
  unfold deadline_must_wait_spec Burst.deadlineMustWait
  grind

theorem link_burst_drained_spec (preparing unclaimed staged refresh : Bool) :
    burst_drained_spec preparing unclaimed staged refresh ↔ Burst.burstDrained preparing unclaimed staged refresh := by
  unfold burst_drained_spec Burst.burstDrained
  grind

theorem link_intake_open_spec (allows pending barrier held : Bool) :
    intake_open_spec allows pending barrier held ↔ Burst.intakeOpen allows pending barrier held := by
  unfold intake_open_spec Burst.intakeOpen
  grind

theorem link_can_fill_spec (queued limit : Nat) (full barrier priority : Bool) :
    can_fill_spec queued limit full barrier priority ↔ Burst.canFill queued limit full barrier priority := by
  unfold can_fill_spec Burst.canFill
  grind

theorem link_requires_individual_spec (publication fence : Bool) :
    requires_individual_spec publication fence ↔ Burst.requiresIndividual publication fence := by
  unfold requires_individual_spec Burst.requiresIndividual
  grind

theorem link_bypasses_refresh_spec (pinned individual batchable : Bool) :
    bypasses_refresh_spec pinned individual batchable ↔ Burst.bypassesRefresh pinned individual batchable := by
  unfold bypasses_refresh_spec Burst.bypassesRefresh
  grind

theorem link_refresh_priority_spec (held active_batches : Bool) :
    refresh_priority_spec held active_batches ↔ Burst.refreshPriority held active_batches := by
  unfold refresh_priority_spec Burst.refreshPriority
  grind

theorem link_start_refresh_spec (active pending : Bool) :
    start_refresh_spec active pending ↔ Burst.startRefresh active pending := by
  unfold start_refresh_spec Burst.startRefresh
  grind

theorem link_oversized_copies_spec (record_too_large reads_too_long : Bool) :
    oversized_copies_spec record_too_large reads_too_long ↔ Burst.oversizedCopies record_too_large reads_too_long := by
  unfold oversized_copies_spec Burst.oversizedCopies
  grind

theorem link_wait_for_copies_spec (too_large reserve_lent : Bool) :
    wait_for_copies_spec too_large reserve_lent ↔ Burst.waitForCopies too_large reserve_lent := by
  unfold wait_for_copies_spec Burst.waitForCopies
  grind

theorem link_installed_tail_spec (installed : Nat) (within : installed < 2 ^ 64) :
    installed_tail_spec installed = Burst.installedTail installed := by
  unfold installed_tail_spec Burst.installedTail
  cases installed with
  | zero => simp
  | succ i =>
    simp only [Nat.succ_pos, ↓reduceIte, Nat.succ_ne_zero, Nat.add_sub_cancel]
    rw [show (↑(i + 1 : Nat) : Int) - 1 = ↑i by omega, clipUnsigned_nat 64 i (by omega)]

theorem link_stop_at_pinned_spec (missed pinned : Bool) :
    stop_at_pinned_spec missed pinned ↔ Burst.stopAtPinned missed pinned := by
  unfold stop_at_pinned_spec Burst.stopAtPinned
  grind

theorem link_wave_capacity_spec (requests room : Nat) :
    wave_capacity_spec requests room = Burst.waveCapacity requests room := by
  unfold wave_capacity_spec Burst.waveCapacity
  split <;> omega

theorem link_needs_staged_versions_spec (index : Nat) (checks_versions : Bool) :
    needs_staged_versions_spec index checks_versions ↔ Burst.needsStagedVersions index checks_versions := by
  unfold needs_staged_versions_spec Burst.needsStagedVersions
  grind

theorem link_repair_charge_spec (charged bytes : Nat) :
    repair_charge_spec charged bytes = Burst.repairCharge charged bytes := by
  unfold repair_charge_spec Burst.repairCharge
  split <;> omega

theorem link_needs_read_task_spec (missing replay : Bool) :
    needs_read_task_spec missing replay ↔ Burst.needsReadTask missing replay := by
  unfold needs_read_task_spec Burst.needsReadTask
  grind

theorem link_rebase_locally_spec (same_cut needs_task : Bool) :
    rebase_locally_spec same_cut needs_task ↔ Burst.rebaseLocally same_cut needs_task := by
  unfold rebase_locally_spec Burst.rebaseLocally
  grind

theorem link_erase_room_spec (closing removals : Nat) :
    erase_room_spec closing removals = Burst.eraseRoom closing removals := by
  unfold erase_room_spec Burst.eraseRoom
  rw [← Int.natCast_add]
  split
  · rw [clipUnsigned_nat _ _ (by omega)]
    omega
  · omega

theorem link_complete_attempt_spec (replayed suspended : Bool) :
    complete_attempt_spec replayed suspended ↔ Burst.completeAttempt replayed suspended := by
  unfold complete_attempt_spec Burst.completeAttempt
  grind

theorem link_check_register_spec (same_head same_limit : Bool) :
    check_register_spec same_head same_limit ↔ Burst.checkRegister same_head same_limit := by
  unfold check_register_spec Burst.checkRegister
  grind

theorem link_retained_cut_spec (proposed current : Nat) (loss : Option Nat) :
    retained_cut_spec proposed current loss = Burst.retainedCut proposed current loss := by
  unfold retained_cut_spec Burst.retainedCut
  cases loss <;> simp only [Option.getD] <;> (repeat' split) <;> omega

theorem link_same_predecessor_spec (through time expected_through expected_at : Nat) :
    same_predecessor_spec through time expected_through expected_at ↔ Burst.samePredecessor through time expected_through expected_at := by
  unfold same_predecessor_spec Burst.samePredecessor
  grind

theorem link_must_reprepare_spec (exact ordered : Bool) :
    must_reprepare_spec exact ordered ↔ Burst.mustReprepare exact ordered := by
  unfold must_reprepare_spec Burst.mustReprepare
  grind

theorem link_job_head_matches_spec (head through : Nat) (same_meta : Bool) :
    job_head_matches_spec head through same_meta ↔ Burst.jobHeadMatches head through same_meta := by
  unfold job_head_matches_spec Burst.jobHeadMatches
  grind

theorem link_boundary_matches_spec (base first sealed last : Nat) :
    boundary_matches_spec base first sealed last ↔ Burst.boundaryMatches base first sealed last := by
  unfold boundary_matches_spec Burst.boundaryMatches
  grind

end RTDB.Link.writer_burst
