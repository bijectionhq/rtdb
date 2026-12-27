import RTDB.Link.Generated
import RTDB.Transaction.Submission

namespace RTDB.Link.submit_order

open RTDB.Transaction

theorem link_shift_fits (held delta lower upper : Int) :
    shift_fits held delta lower upper ↔ Submission.shiftFits held delta lower upper := by
  unfold shift_fits Submission.shiftFits
  omega

theorem link_edit_width (removed : Nat) (put : Bool) :
    edit_width removed put = Submission.editWidth removed put := by
  cases put <;> simp [edit_width, Submission.editWidth]

#print axioms link_shift_fits
#print axioms link_edit_width
#print axioms Submission.coincident_shift_returns
#print axioms Submission.every_removal_precedes_the_put

theorem link_lease_fits (attached reserved : Nat) :
    lease_fits attached reserved ↔ Submission.leaseCovers attached reserved := by
  simp [lease_fits, Submission.lease_covers]

theorem link_operation_fits (bytes limit : Nat) :
    operation_fits bytes limit ↔ Submission.withinLimit bytes limit := by
  simp [operation_fits, Submission.withinLimit]

theorem link_held_through (held : Option Nat) :
    held_through held = Submission.scopePosition held := by
  cases held <;> simp [held_through, Submission.scopePosition]

theorem link_scope_admitted (width through tuples : Nat) :
    scope_admitted width through tuples ↔ Submission.scopeFrame width through tuples := by
  simp [scope_admitted, Submission.scopeFrame, and_assoc]

theorem link_open_ticket_spec (database : Bool) (sequence : Nat) (lapse : Bool) :
    open_ticket_spec database sequence lapse ↔ Submission.ticketFrame database sequence lapse := by
  simp [open_ticket_spec, Submission.ticketFrame, and_assoc]

theorem ticket_readback {Database : Type} (id : Option Database) (sequence : Nat) (atTime : Option Int) :
    open_ticket_spec id.isSome sequence atTime.isSome ↔
      ∃ owner prior instant, id = some owner ∧ sequence = Nat.succ prior ∧ atTime = some instant :=
  (link_open_ticket_spec _ _ _).trans (Submission.ticket_coordinates id sequence atTime)

theorem retry_within_reservation {attached reserved stable limit : Nat}
    (lease : lease_fits attached reserved)
    (budget : operation_fits (stable + reserved + 99) limit) :
    operation_fits (stable + attached + 99) limit :=
  (link_operation_fits _ _).mpr
    (Submission.retry_fits ((link_lease_fits _ _).mp lease) ((link_operation_fits _ _).mp budget))

theorem scope_readback (held : Option Nat) (tuples : Nat) :
    scope_admitted (if held.isSome then 32 else 0) (held_through held) tuples ↔
      (match held with
       | none => tuples = 0
       | some position => 0 < position ∧ 0 < tuples) := by
  rw [link_scope_admitted, link_held_through]
  exact Submission.scoped_submission held tuples

theorem link_write_lineage_spec (named primary alternative : Bool) :
    write_lineage_spec named primary alternative ↔ Submission.lineageFrame named primary alternative := by
  cases named <;> cases primary <;> cases alternative <;> simp [write_lineage_spec, Submission.lineageFrame]

#print axioms link_write_lineage_spec

theorem link_is_alone (operations guards : Nat) (alternative timed : Bool) :
    is_alone operations guards alternative timed ↔ Submission.isolated operations guards alternative timed := by
  cases alternative <;> cases timed <;> simp [is_alone, Submission.isolated]

theorem link_is_filled (entries limit : Nat) :
    is_filled entries limit ↔ Submission.filled entries limit := by
  simp [is_filled, Submission.filled]

theorem link_tells_only_its_cut (guards : Nat) (alternative : Bool) (cancelled : Nat) (erases : Bool) :
    tells_only_its_cut guards alternative cancelled erases ↔
      Submission.cutOnly guards alternative cancelled erases := by
  cases alternative <;> cases erases <;> simp [tells_only_its_cut, Submission.cutOnly]

theorem link_binds_later (primary alternative conditional binds : Bool) :
    binds_later primary alternative conditional binds ↔
      Submission.defersBindings primary alternative conditional binds := by
  simp [binds_later, Submission.defersBindings, and_assoc]

#print axioms link_lease_fits
#print axioms link_operation_fits
#print axioms link_held_through
#print axioms link_scope_admitted
#print axioms link_open_ticket_spec
#print axioms ticket_readback
#print axioms retry_within_reservation
#print axioms scope_readback
#print axioms link_binds_later
#print axioms Submission.a_single_arm_never_defers
#print axioms link_is_alone
#print axioms link_is_filled
#print axioms link_tells_only_its_cut
#print axioms Submission.maintenance_page
#print axioms Submission.no_disclosed_rows

open RTDB.Transaction.Submission

theorem link_progress_floor_spec (basis : Option Nat) :
    progress_floor_spec basis = progressFloor basis := by
  cases basis <;> rfl

theorem link_progress_decision_spec (previous : Option Nat) (refusalSite : Bool) (position : Nat)
    (floor : Option Nat) (generation : Nat) (basis : Option (Bool × Nat)) :
    progress_decision_spec previous refusalSite position floor generation basis =
      progressDecision previous refusalSite position floor generation basis := by
  cases previous <;> cases refusalSite <;> cases basis <;>
    simp [progress_decision_spec, progressDecision, optionNone, link_progress_floor_spec, and_assoc]

theorem link_position_matches_spec (position : Nat) (cut : Option Nat) :
    position_matches_spec position cut ↔ recordedAt position cut := by
  cases cut <;> simp [position_matches_spec, recordedAt]

theorem link_terminal_consistent_spec (decided cut : Option Nat) :
    terminal_consistent_spec decided cut ↔ terminalCut decided cut := by
  cases decided <;> simp [terminal_consistent_spec, terminalCut, link_position_matches_spec]

theorem link_can_validate_spec (decided : Option Nat) :
    can_validate_spec decided ↔ canValidate decided := by
  cases decided <;> simp [can_validate_spec, canValidate]

theorem link_exceptional_refusal_spec (ended withdrawn : Bool) :
    exceptional_refusal_spec ended withdrawn ↔ exceptionalRefusal ended withdrawn := by
  simp [exceptional_refusal_spec, exceptionalRefusal]

theorem link_recorded_refusal_spec (decided : Nat) (cut : Option Nat) (ended withdrawn : Bool) :
    recorded_refusal_spec decided cut ended withdrawn ↔ recordedRefusal decided cut ended withdrawn := by
  simp [recorded_refusal_spec, recordedRefusal, recordedAt, exceptionalRefusal, or_assoc]

theorem link_requires_status_evidence_spec (position : Option Nat) :
    requires_status_evidence_spec position ↔ requiresStatusEvidence position := by
  cases position <;> simp [requires_status_evidence_spec, requiresStatusEvidence]

theorem link_single_reply_complete_spec (extra : Bool) :
    single_reply_complete_spec extra ↔ singleReply extra := by
  cases extra <;> simp [single_reply_complete_spec, singleReply]

theorem link_late_time_spec (upper assigned : Int) :
    late_time_spec upper assigned ↔ outsideLate upper assigned := by
  simp [late_time_spec, outsideLate]

theorem link_recorded_cut_spec (localDb : Bool) (atPos : Nat) (timed definite bound : Bool) :
    recorded_cut_spec localDb atPos timed definite bound ↔
      recordedCut localDb atPos timed definite bound := by
  simp [recorded_cut_spec, recordedCut, and_assoc]

#print axioms link_late_time_spec
#print axioms link_recorded_cut_spec
#print axioms link_progress_decision_spec
#print axioms link_terminal_consistent_spec
#print axioms Submission.after_progress
#print axioms Submission.excluded_has_local_final_decision

end RTDB.Link.submit_order
