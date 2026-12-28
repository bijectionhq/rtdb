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

theorem link_unary_fields (keys : Nat) (basis timed replayed erasure : Bool) :
    unary_fields keys basis timed replayed erasure ↔
      Submission.unaryFields keys basis timed replayed erasure := by
  simp [unary_fields, Submission.unaryFields]

#print axioms link_unary_fields
#print axioms Submission.unary_excludes_replay

theorem link_erase_scope_present (keys : Nat) :
    erase_scope_present keys ↔ Submission.eraseScopePresent keys := by
  simp [erase_scope_present, Submission.eraseScopePresent]

#print axioms link_erase_scope_present
#print axioms Submission.erase_names_a_key

theorem link_operation_fits (bytes limit : Nat) :
    operation_fits bytes limit ↔ Submission.withinLimit bytes limit := by
  simp [operation_fits, Submission.withinLimit]

theorem retry_within_reservation {attached reserved stable limit : Nat}
    (lease : Submission.leaseCovers attached reserved)
    (budget : operation_fits (stable + reserved + 99) limit) :
    operation_fits (stable + attached + 99) limit :=
  (link_operation_fits _ _).mpr
    (Submission.retry_fits lease ((link_operation_fits _ _).mp budget))

theorem link_is_alone (operations guards : Nat) (timed : Bool) :
    is_alone operations guards timed ↔ Submission.isolated operations guards timed := by
  cases timed <;> simp [is_alone, Submission.isolated]

theorem link_is_filled (entries limit : Nat) :
    is_filled entries limit ↔ Submission.filled entries limit := by
  simp [is_filled, Submission.filled]

theorem link_tells_only_its_cut (guards : Nat) (erases : Bool) :
    tells_only_its_cut guards erases ↔
      Submission.cutOnly guards erases := by
  cases erases <;> simp [tells_only_its_cut, Submission.cutOnly]

#print axioms link_operation_fits
#print axioms retry_within_reservation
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

theorem link_progress_decision_spec (previous : Option Nat) (hasRefusalFields : Bool) (position : Nat)
    (floor : Option Nat) (generation : Nat) (basis : Option (Bool × Nat)) :
    progress_decision_spec previous hasRefusalFields position floor generation basis =
      progressDecision previous hasRefusalFields position floor generation basis := by
  cases previous <;> cases hasRefusalFields <;> cases basis <;>
    simp [progress_decision_spec, progressDecision, optionNone, link_progress_floor_spec]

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

theorem link_refusal_follows_spec (announced cut : Option Nat) (definite ended withdrawn : Bool) :
    refusal_follows_spec announced cut definite ended withdrawn ↔
      refusalFollows announced cut definite ended withdrawn := by
  cases announced <;> simp [refusal_follows_spec, refusalFollows, link_recorded_refusal_spec]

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
#print axioms link_refusal_follows_spec
#print axioms Submission.after_progress
#print axioms Submission.excluded_has_local_final_decision

end RTDB.Link.submit_order
