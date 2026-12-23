import RTDB.Link.Generated
import RTDB.Writer.SuspensionKind

/-!
`erasure`, the contract of `typed/src/submit/erase_only.rs` `erases_only` in Verus area `erase_only`, is Lean
`SuspensionKind.erasesOnly` of the submit's branches.
-/

namespace RTDB.Link.erase_only

open RTDB.Writer

theorem link_erasure (s : SuspensionKind.Submit) :
    erasure s.conditionAdds (decide (s.allOps ≠ [])) (s.allOps.all SuspensionKind.Op.isErase) ↔
      SuspensionKind.erasesOnly s.ops s.alternative = true := by
  rw [SuspensionKind.erases_only_of_submit]
  cases s.conditionAdds <;> cases decide (s.allOps ≠ []) <;>
    cases s.allOps.all SuspensionKind.Op.isErase <;> simp [erasure]

end RTDB.Link.erase_only
