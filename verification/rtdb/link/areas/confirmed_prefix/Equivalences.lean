import RTDB.Link.Generated
import RTDB.Writer.ConfirmedPrefix

namespace RTDB.Link.confirmed_prefix

open RTDB.Writer

theorem link_captured_through_spec (head : Nat) (owed : Bool) :
    captured_through_spec head owed = ConfirmedPrefix.capture head owed := by
  cases owed <;> simp [captured_through_spec, ConfirmedPrefix.capture]

theorem link_doubted_spec (fenced unknown nowFenced nowUnknown : Bool) :
    doubted_spec fenced unknown nowFenced nowUnknown ↔
      ConfirmedPrefix.doubted fenced unknown nowFenced nowUnknown = true := by
  cases fenced <;> cases unknown <;> cases nowFenced <;> cases nowUnknown <;>
    simp [doubted_spec, ConfirmedPrefix.doubted]

theorem link_prefix_stands (owns suspect live : Bool) :
    prefix_stands owns suspect live ↔ ConfirmedPrefix.stands owns suspect live := by
  cases owns <;> cases suspect <;> cases live <;> simp [prefix_stands, ConfirmedPrefix.stands]

theorem link_prefix_covers (through target : Nat) :
    prefix_covers through target ↔ ConfirmedPrefix.covers through target := by
  unfold prefix_covers ConfirmedPrefix.covers
  omega

theorem link_in_flight_spec (decided applied : Nat) :
    in_flight_spec decided applied ↔ ConfirmedPrefix.pending decided applied := by
  unfold in_flight_spec ConfirmedPrefix.pending
  omega

theorem link_after_masks_spec (answersNow closed : Bool) :
    after_masks_spec answersNow closed ↔ ConfirmedPrefix.releaseAfterMasks answersNow closed := by
  cases answersNow <;> cases closed <;> simp [after_masks_spec, ConfirmedPrefix.releaseAfterMasks]

#print axioms link_captured_through_spec
#print axioms link_doubted_spec
#print axioms link_prefix_stands
#print axioms link_prefix_covers
#print axioms link_in_flight_spec
#print axioms link_after_masks_spec
#print axioms ConfirmedPrefix.waiting_cannot_release
#print axioms ConfirmedPrefix.shutdown_blocks_release
#print axioms ConfirmedPrefix.answered_capture
#print axioms ConfirmedPrefix.acknowledged_record

end RTDB.Link.confirmed_prefix
