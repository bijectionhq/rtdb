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

#print axioms link_wait
#print axioms link_crossed

end RTDB.Link.window_opening
