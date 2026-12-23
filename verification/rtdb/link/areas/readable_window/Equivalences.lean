import RTDB.Link.Generated
import RTDB.Core.FoldMetaLaws

/-! `fold-persisted/src/history/retention/readable_window.rs` `readable`, the contract of `readable_window_micros` in Verus
area `readable_window`, is Lean `RTDB.Core.FoldMetaLaws.readableWindow`. -/

namespace RTDB.Link.readable_window

theorem link_readable (window default : Nat) :
    readable window default = RTDB.Core.FoldMetaLaws.readableWindow window default := by
  unfold readable RTDB.Core.FoldMetaLaws.readableWindow
  by_cases h : window = 0 <;> simp [h]

#print axioms link_readable

end RTDB.Link.readable_window
