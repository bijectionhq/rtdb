import RTDB.Link.Generated
import RTDB.System.Compose.HeldLedger

/-! When a reader keeps an erase ledger that it holds. `erase-ledger/src/masking_mark/decision.rs` states `is_held`
over `already_holds`, and `ErasureReader::refresh` asks it for each database of the chain. -/

namespace RTDB.Link.held_ledger

open RTDB.System.Compose

theorem link_already_holds (newest mark retired : Option Nat) :
    already_holds newest mark retired ↔ RTDB.System.Compose.HeldLedger.alreadyHolds newest mark retired = true := by
  cases newest <;> cases mark <;> cases retired <;>
    simp [already_holds, passes, reaches, RTDB.System.Compose.HeldLedger.alreadyHolds, EraseMark.mayPass, EraseMark.reachesTo]

#print axioms link_already_holds

end RTDB.Link.held_ledger
