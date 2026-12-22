import RTDB.Link.Generated
import RTDB.System.Compose.EraseMark
import RTDB.Erase.LedgerCount

/-! When a masking mark may move, when an erase may be reported, when an entry may be written, and which mark was lost.
`erase-ledger/src/masking_mark/decision.rs` states `may_pass`, `may_tell`, `may_enter` and `is_whole` over these functions,
which are the ones of Lean `EraseMark`. `counted` states over `numbers` that a listing holds every entry of the mark. -/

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

theorem link_honest (mark : Option Nat) (entries : Nat) (told : Bool) :
    honest mark entries told ↔ EraseMark.honestMark mark entries told = true := by
  cases mark <;> cases told <;> simp [honest, EraseMark.honestMark]

theorem link_enters (mark after : Option Nat) (others : Nat) (retired : Bool) :
    enters mark after others retired ↔ EraseMark.mayEnter mark after others retired = true := by
  cases mark <;> cases after <;> cases retired <;>
    simp [enters, passes, reaches, EraseMark.mayEnter, EraseMark.mayPass, EraseMark.reachesTo]

theorem link_numbers (entries gone listed : Nat) :
    numbers entries gone listed ↔ RTDB.Erase.LedgerCount.accounts entries gone listed = true := by
  simp [numbers, RTDB.Erase.LedgerCount.accounts]

#print axioms link_reaches
#print axioms link_passes
#print axioms link_tells
#print axioms link_honest
#print axioms link_enters
#print axioms link_numbers

end RTDB.Link.erase_mark
