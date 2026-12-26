import RTDB.Link.Generated
import RTDB.Erase.HeldCopy

namespace RTDB.Link.hold_cover

open RTDB.Erase

theorem link_shown (source : Bool) (suffix : Option Nat) :
    shown source suffix ↔ HeldCopy.shown source suffix := by
  simp [shown, HeldCopy.shown]

theorem link_ordinary (held preparation visible generation : Bool) :
    ordinary held preparation visible generation ↔ HeldCopy.ordinary held preparation visible generation := by
  simp [ordinary, HeldCopy.ordinary, and_assoc]

theorem link_header (width limit subjects : Nat) :
    header width limit subjects ↔ HeldCopy.header width limit subjects := by
  simp [header, HeldCopy.header, and_assoc]

theorem link_record (width limit : Nat) (copies bindings : Bool) :
    record width limit copies bindings ↔ HeldCopy.record width limit copies bindings := by
  simp [record, HeldCopy.record, and_assoc]

theorem link_erasable (preparation source keeping : Bool) (paired : Option Bool) :
    erasable preparation source keeping paired ↔ HeldCopy.erasable preparation source keeping paired := by
  cases paired <;> simp [erasable, HeldCopy.erasable, and_assoc]

#print axioms link_shown
#print axioms link_ordinary
#print axioms link_header
#print axioms link_record
#print axioms link_erasable
#print axioms RTDB.Erase.HeldCopy.named_record_requires_subjects
#print axioms RTDB.Erase.HeldCopy.ordinary_excludes_copy
#print axioms RTDB.Erase.HeldCopy.companion_without_hold

end RTDB.Link.hold_cover
