import Std

namespace RTDB.Trust.ListenerWait

inductive Admission where
  | serve
  | refuse
  | close
  deriving DecidableEq

def byOccupancy (serving refusing places : Nat) : Admission :=
  if places ≤ serving then
    if places ≤ refusing then .close else .refuse
  else .serve

def byAvailability (places service refusal : Nat) : Admission :=
  if 0 < service ∧ 0 < places then .serve
  else if 0 < refusal ∧ 0 < places then .refuse
  else .close

/-- Subtraction saturates even when a permit count exceeds the configured pool size. -/
theorem permit_projection (places service refusal : Nat) :
    byOccupancy (places - service) (places - refusal) places =
      byAvailability places service refusal := by
  unfold byOccupancy byAvailability
  repeat' first | rfl | split | omega

#print axioms permit_projection

/-- The negotiated application protocol is an opaque byte sequence. -/
def sameProtocol (left right : List UInt8) : Prop := left = right

/-- An empty list leaves the protocol unrestricted.
Otherwise the peer must have negotiated one of the configured names. -/
def protocolAccepted (allowed : List (List UInt8)) (negotiated : Option (List UInt8)) : Prop :=
  allowed = [] ∨ match negotiated with
    | none => False
    | some name => name ∈ allowed

theorem disjoint_protocols (left right : List (List UInt8)) (negotiated : Option (List UInt8))
    (first : left ≠ []) (second : right ≠ [])
    (separate : ∀ a ∈ left, ∀ b ∈ right, ¬ sameProtocol a b) :
    ¬ (protocolAccepted left negotiated ∧ protocolAccepted right negotiated) := by
  unfold protocolAccepted
  rintro ⟨hl, hr⟩
  have l := hl.resolve_left first
  have r := hr.resolve_left second
  cases negotiated with
  | none => exact l
  | some name => exact separate name l name r rfl

#print axioms disjoint_protocols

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
