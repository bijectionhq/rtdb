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

theorem link_prefix_covers (through target masking : Nat) :
    prefix_covers through target masking ↔ ConfirmedPrefix.covers through target masking := by
  unfold prefix_covers ConfirmedPrefix.covers
  omega

#print axioms link_captured_through_spec
#print axioms link_doubted_spec
#print axioms link_prefix_stands
#print axioms link_prefix_covers
#print axioms ConfirmedPrefix.answered_capture
#print axioms ConfirmedPrefix.acknowledged_record

end RTDB.Link.confirmed_prefix
