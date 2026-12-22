import RTDB.Link.Generated
import RTDB.System.OpenedHead

/-! `fold-persisted/src/history/witness.rs` `combine` and `covering`, the contracts of `HeadWitness::witness` and
`HeadWitness::covers`, are Lean `RTDB.System.OpenedHead.raise` and `RTDB.Core.DecidedOnce.Covers`. -/

namespace RTDB.Link.witnessed_floor

open RTDB.System RTDB.Core

def stampOf (bound : Option Int) : Option Timestamp := bound.map Timestamp.mk

theorem link_combine (held : Option Int) (lo : Int) :
    combine (stampOf held) ⟨lo⟩ = stampOf (OpenedHead.raise held (some lo)) := by
  cases held with
  | none => rfl
  | some prior =>
    by_cases above : lo ≤ prior
    · have top : max prior lo = prior := by omega
      simp [combine, stampOf, OpenedHead.raise, above, top]
    · have top : max prior lo = lo := by omega
      simp [combine, stampOf, OpenedHead.raise, above, top]

theorem link_covering (next held : Option Int) :
    covering (stampOf next) (stampOf held) ↔ DecidedOnce.Covers next held := by
  cases held <;> cases next <;> simp [covering, stampOf, DecidedOnce.Covers]

#print axioms link_combine
#print axioms link_covering

end RTDB.Link.witnessed_floor
