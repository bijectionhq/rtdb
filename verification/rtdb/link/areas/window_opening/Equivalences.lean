import RTDB.Link.Generated
import RTDB.Writer.Window

namespace RTDB.Link.window_opening

open RTDB.Writer

theorem link_wait (notBefore : Option Int) (lower : Int) :
    wait notBefore lower = Window.checkNotBefore notBefore lower := by
  cases notBefore with
  | none => simp [wait, Window.checkNotBefore]
  | some opens => by_cases closed : lower < opens <;> simp [wait, Window.checkNotBefore, closed]

theorem link_crossed (notBefore before : Option Int) :
    crossed notBefore before ↔ Window.Window.empty ⟨notBefore, before⟩ = true := by
  cases notBefore <;> cases before <;> simp [crossed, Window.Window.empty]

theorem link_ended (notBefore before : Option Int) (at_ : Int) :
    ended (before.map Timestamp.mk) ⟨at_⟩ ↔ Window.Window.expired ⟨notBefore, before⟩ at_ = true := by
  cases before <;> simp [ended, Window.Window.expired]

#print axioms link_wait
#print axioms link_crossed
#print axioms link_ended

end RTDB.Link.window_opening
