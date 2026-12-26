import RTDB.Link.Generated
import RTDB.Writer.KeyedWake

namespace RTDB.Link.keyed_wake

open RTDB.Writer

def wakeOf : Wake → KeyedWake.Wake
  | .One h => .one h
  | .Every => .every

theorem link_enrolled (start frame : Nat) :
    enrolled start frame ↔ KeyedWake.enrolled start frame = true := by
  simp [enrolled, KeyedWake.enrolled]

theorem link_visible_layout (id generation observed : Nat) :
    visible_layout id generation observed ↔ KeyedWake.visibleLayout id generation observed := by
  simp [visible_layout, KeyedWake.visibleLayout, and_assoc]

theorem link_addressed (coordinate : Option Nat) (erase : Bool) :
    (addressed coordinate erase).map wakeOf = KeyedWake.addressed coordinate erase := by
  cases coordinate <;> cases erase <;> simp [addressed, KeyedWake.addressed, wakeOf]

theorem link_combined {H : Type} [Nonempty H] (held : Option H) (wake : Wake) :
    combined held wake = KeyedWake.combined held (wakeOf wake) := by
  cases held <;> cases wake <;> rfl

#print axioms link_enrolled
#print axioms link_visible_layout
#print axioms link_addressed
#print axioms link_combined

end RTDB.Link.keyed_wake
