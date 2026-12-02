import RTDB.Link.Generated
import RTDB.Read.Changes

namespace RTDB.Link.retained_change_history

theorem link_changes_erasure_refused (cut seen : Nat) (erasure : Option Nat) (visible withheld : Bool) :
    changes_erasure_refused cut seen erasure visible withheld ↔ RTDB.Read.Changes.erasureRefuses cut seen erasure visible withheld := by
  cases erasure with
  | none => cases visible <;> cases withheld <;> simp [changes_erasure_refused, RTDB.Read.Changes.erasureRefuses, RTDB.Read.Changes.groupVisible]
  | some position =>
    cases visible <;> cases withheld <;> by_cases withinSeen : position ≤ seen <;>
      by_cases afterCut : cut < position <;>
      simp [changes_erasure_refused, RTDB.Read.Changes.erasureRefuses, RTDB.Read.Changes.groupVisible, *]

theorem link_pending (touches complete timeRemaining : Bool) :
    pending touches complete timeRemaining ↔ RTDB.Read.Changes.shouldWait touches complete timeRemaining = true := by
  cases touches <;> cases complete <;> cases timeRemaining <;>
    simp [pending, RTDB.Read.Changes.shouldWait]

end RTDB.Link.retained_change_history
