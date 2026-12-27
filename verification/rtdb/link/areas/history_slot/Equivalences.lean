import RTDB.Link.Generated
import RTDB.Core.History.Slot

namespace RTDB.Link.history_slot

open RTDB.Core.History

theorem link_editable (target : Option Int) (vacant full : Bool) :
    editable target vacant full ↔ Slot.editable target vacant full := by
  cases target <;> cases vacant <;> cases full <;> simp [editable, Slot.editable]

theorem link_fresh (event : Nat) (current : Option Nat) :
    fresh event current ↔ Slot.fresh event current := by rfl

theorem link_due (held : Nat) (deadline : Int) (fired : Option Int) (event : Nat) (now : Int) :
    due held deadline fired event now ↔ Slot.due held deadline fired event now := by
  cases fired <;> simp [due, Slot.due]

theorem link_rearm (current : Option Nat) (event : Nat) (again : Bool) :
    rearm current event again ↔ Slot.rearm current event again := by
  exact and_comm

theorem link_from_cut (arming marker event cap : Nat) :
    from_cut arming marker event cap ↔ Slot.from_cut arming marker event cap := by
  exact and_comm

theorem link_retained (fired : Option Int) (cap : Int) :
    retained fired cap ↔ Slot.retained fired cap := by
  cases fired <;> simp [retained, Slot.retained]

theorem link_reuse (deadline : Int) (fired : Bool) (now : Int) :
    reuse deadline fired now ↔ Slot.reuse deadline fired now := by
  cases fired <;> simp [reuse, Slot.reuse]

end RTDB.Link.history_slot
