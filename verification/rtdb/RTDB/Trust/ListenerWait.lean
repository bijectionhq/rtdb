import Std

namespace RTDB.Trust.ListenerWait

/-- Pending I/O starts one wait. Only progress clears it. -/
def since (previous : Option Nat) (pending : Bool) (now : Nat) : Option Nat :=
  if pending then some (previous.getD now) else none

/-- Compare with the mathematical deadline even when it exceeds the listener clock. -/
def expired (started : Option Nat) (now limit : Nat) : Prop :=
  match started with
  | none => False
  | some start => start + limit ≤ now

theorem retries_keep_deadline (start now limit : Nat) (ticks : List Nat) :
    expired (ticks.foldl (fun prior tick => since prior true tick) (some start)) now limit ↔
      start + limit ≤ now := by
  induction ticks with
  | nil => rfl
  | cons _ _ ih => exact ih

theorem progress_resets (before : Option Nat) (now next limit : Nat) :
    ¬ expired (since before false now) now limit ∧
      (expired (since (since before false now) true next) next limit ↔ limit = 0) := by
  simp [since, expired] <;> omega

#print axioms retries_keep_deadline
#print axioms progress_resets

end RTDB.Trust.ListenerWait
