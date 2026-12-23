import RTDB.Link.Generated
import RTDB.System.Compose.HeldLedger

/-! When a reader keeps an erase ledger that it holds. `erase-ledger/src/masking_mark/decision.rs` states `is_held`
over `already_holds`, and `ErasureReader::refresh` asks it for each database of the chain. `is_later` over `later` says which
of two readings of one ledger stays where refreshes overlap. -/

namespace RTDB.Link.held_ledger

open RTDB.System.Compose

theorem link_already_holds (newest mark retired : Option Nat) :
    already_holds newest mark retired ↔ RTDB.System.Compose.HeldLedger.alreadyHolds newest mark retired = true := by
  cases newest <;> cases mark <;> cases retired <;>
    simp [already_holds, passes, reaches, RTDB.System.Compose.HeldLedger.alreadyHolds, EraseMark.mayPass, EraseMark.reachesTo]

theorem link_later (newest retired held heldRetired : Option Nat) :
    later newest retired held heldRetired ↔
      RTDB.System.Compose.HeldLedger.later newest retired held heldRetired = true := by
  cases newest <;> cases retired <;> cases held <;> cases heldRetired <;>
    simp [later, passes, reaches, RTDB.System.Compose.HeldLedger.later, EraseMark.mayPass, EraseMark.reachesTo]

#print axioms link_already_holds
#print axioms link_later

end RTDB.Link.held_ledger
