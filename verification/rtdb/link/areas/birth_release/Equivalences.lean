import RTDB.Link.Generated
import RTDB.Erase.ReverseBirth

/-! `reclaim/src/birth_release.rs` `releasable`, the contract of `BirthReleaseCheck::may_check_kept` in Verus area
`birth_release`, is Lean `RTDB.Erase.ReverseBirth.BirthReleaseCheck.ready`. -/

namespace RTDB.Link.birth_release

open RTDB.Erase.ReverseBirth

theorem link_releasable (check : BirthReleaseCheck) :
    releasable check.certifiedDisposal check.hasLineageHolds check.hasPendingRegistry check.hasIncomingBirth ↔
      check.ready = true := by
  cases check with
  | mk certified held pending born =>
    cases certified <;> cases held <;> cases pending <;> cases born <;> simp [releasable, BirthReleaseCheck.ready]

#print axioms link_releasable

end RTDB.Link.birth_release
