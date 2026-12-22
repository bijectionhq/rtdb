import RTDB.Link.Generated
import RTDB.Writer.SuspensionKind

/-! `cell/src/residency/entry_step.rs` `entry`, the contract of `judge_entry` in Verus area `entry_step`, is Lean
`RTDB.Writer.SuspensionKind.enter` of a held seat. Lean's `handedOff` stands for both reasons that a held seat takes no use: it
is handed off, or it no longer serves. -/

namespace RTDB.Link.entry_step

open RTDB.Writer

def enteredOf : Entry → SuspensionKind.Entered
  | .NotHeld => .notHeld
  | .Suspended => .refused
  | .Entered => .entered

theorem link_entry (eraseOnly handedOff serving : Bool) (wake : SuspensionKind.WakeKind) :
    enteredOf (entry eraseOnly (decide (wake = .erasure)) handedOff serving) =
      SuspensionKind.enter true eraseOnly (handedOff || !serving) wake := by
  cases eraseOnly <;> cases handedOff <;> cases serving <;> cases wake <;>
    simp [entry, enteredOf, SuspensionKind.enter]

#print axioms link_entry

end RTDB.Link.entry_step
