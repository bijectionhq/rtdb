import RTDB.Link.Generated
import RTDB.Read.Changes

namespace RTDB.Link.retained_change_history

def windowTag : Except Read.Changes.Refusal Read.Changes.Basis → Nat
  | .ok _ => 0
  | .error .cursorExpired => 1
  | .error .regressed => 2
  | .error .incompleteHistory => 3
  | .error _ => 4

theorem link_changes (trimmed floor entries after through seen : Nat) :
    changes trimmed floor entries after through seen =
      windowTag (Read.Changes.admitWindow trimmed floor entries after through seen) := by
  have expired : after < max trimmed floor ↔ after < trimmed ∨ after < floor := by omega
  by_cases retained : after < trimmed ∨ after < floor
  · simp [changes, Read.Changes.admitWindow, windowTag, expired, retained]
  by_cases regressed : through < after ∨ seen < through
  · simp [changes, Read.Changes.admitWindow, windowTag, expired, retained, regressed]
  have complete : (entries : Int) = (seen : Int) - (trimmed : Int) ↔ entries = seen - trimmed := by
    omega
  simp [changes, Read.Changes.admitWindow, expired, retained, regressed, complete]
  split <;> rfl

theorem link_changes_erasure_masks (atPosition seen : Nat) (erasure : Option Nat) (visible withheld : Bool) :
    changes_erasure_masks atPosition seen erasure visible withheld ↔
      RTDB.Read.Changes.erasureMasks atPosition seen erasure visible withheld := by
  cases erasure with
  | none => cases visible <;> cases withheld <;>
      simp [changes_erasure_masks, RTDB.Read.Changes.erasureMasks, RTDB.Read.Changes.groupVisible]
  | some position =>
    cases visible <;> cases withheld <;> by_cases withinSeen : position ≤ seen <;>
      by_cases atOrAfter : position ≤ atPosition <;>
      simp [changes_erasure_masks, RTDB.Read.Changes.erasureMasks, RTDB.Read.Changes.groupVisible,
        withinSeen, atOrAfter] <;> omega

theorem link_pending (touches complete timeRemaining : Bool) :
    pending touches complete timeRemaining ↔ RTDB.Read.Changes.shouldWait touches complete timeRemaining = true := by
  cases touches <;> cases complete <;> cases timeRemaining <;>
    simp [pending, RTDB.Read.Changes.shouldWait]

end RTDB.Link.retained_change_history
