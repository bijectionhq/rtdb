import Std

namespace RTDB.Trust.StreamTransfer

/-- A one-byte transfer cannot be shortened without reporting a spurious end. -/
def shortPart (length : Nat) : Option Nat :=
  if length ≤ 1 then none else some (length / 2)

def writePrefix (frame : List UInt8) (short : Bool) : List UInt8 :=
  if short then
    match shortPart frame.length with
    | none => frame
    | some width => frame.take width
  else frame

theorem short_room {length width : Nat} (room : shortPart length = some width) :
    0 < width ∧ width < length := by
  unfold shortPart at room
  split at room
  · contradiction
  · have := Option.some.inj room
    omega

/-- The transport may consume any part of an offer, including zero bytes. -/
theorem partial_transfer (frame : List UInt8) (short : Bool) (used : Nat)
    (fits : used ≤ (writePrefix frame short).length) :
    (writePrefix frame short).take used ++ frame.drop used = frame := by
  cases short with
  | false => exact List.take_append_drop used frame
  | true =>
    cases room : shortPart frame.length with
    | none =>
      have whole : writePrefix frame true = frame := by simp [writePrefix, room]
      rw [whole, List.take_append_drop]
    | some width =>
      have offer : writePrefix frame true = frame.take width := by simp [writePrefix, room]
      rw [offer, List.length_take] at fits
      have kept : (frame.take width).take used = frame.take used := by
        rw [List.take_take]
        congr 1 <;> omega
      rw [offer, kept, List.take_append_drop]

/-- Every retry starts at the end of the bytes actually sent.
The final unsent suffix belongs to the same frame. -/
inductive Transfers : List UInt8 → List UInt8 → List UInt8 → Prop where
  | stop (frame : List UInt8) : Transfers frame [] frame
  | poll {frame sent tail : List UInt8} (short : Bool) (used : Nat)
      (fits : used ≤ (writePrefix frame short).length)
      (later : Transfers (frame.drop used) sent tail) :
      Transfers frame ((writePrefix frame short).take used ++ sent) tail

theorem reassembly {frame sent tail : List UInt8} (steps : Transfers frame sent tail) :
    sent ++ tail = frame := by
  induction steps with
  | stop => rfl
  | poll short used fits _ ih =>
    rw [List.append_assoc, ih]
    exact partial_transfer _ short used fits

#print axioms short_room
#print axioms partial_transfer
#print axioms reassembly

end RTDB.Trust.StreamTransfer
