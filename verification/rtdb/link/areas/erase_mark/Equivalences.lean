import RTDB.Link.Generated
import RTDB.System.Compose.EraseMark

/-! When a masking mark may move, and when an erase may be reported. `erase-ledger/src/masking_mark/decision.rs` states
`may_pass` and `may_tell` over these functions, which are the ones of Lean `EraseMark`. -/

namespace RTDB.Link.erase_mark

open RTDB.System.Compose

theorem link_reaches (mark : Option Nat) (at_ : Nat) :
    reaches mark at_ ↔ EraseMark.reachesTo mark at_ = true := by
  cases mark <;> simp [reaches, EraseMark.reachesTo]

theorem link_passes (mark after : Option Nat) :
    passes mark after ↔ EraseMark.mayPass mark after = true := by
  cases mark <;> cases after <;>
    simp [passes, reaches, EraseMark.mayPass, EraseMark.reachesTo]

theorem link_tells (mark owed : Option Nat) (at_ : Nat) :
    tells mark owed at_ ↔ EraseMark.mayTell mark owed at_ = true := by
  cases mark <;> cases owed <;>
    simp [tells, reaches, EraseMark.mayTell, EraseMark.reachesTo]

#print axioms link_reaches
#print axioms link_passes
#print axioms link_tells

end RTDB.Link.erase_mark
