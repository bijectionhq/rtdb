import RTDB.Link.Generated
import RTDB.Writer.SuspensionKind

/-!
`erasure`, the contract of `typed/src/submit/erase_only.rs` `erases_only` in Verus area `erase_only`, is Lean
`SuspensionKind.erasesOnly` of the submit's branches.
-/

namespace RTDB.Link.erase_only

open RTDB.Writer

theorem link_erasure (s : SuspensionKind.Submit) :
    erasure (decide (s.ops ≠ [])) (s.ops.all SuspensionKind.Op.isErase) ↔
      SuspensionKind.erasesOnly s.ops = true := by
  simp [erasure, SuspensionKind.erasesOnly]

end RTDB.Link.erase_only
