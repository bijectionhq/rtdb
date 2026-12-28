import Std

namespace RTDB.Trust.StreamTransfer

/-- Only a requested cut with room for at least two bytes may shorten a transfer. -/
def shortPart (length : Nat) (short : Bool) : Option Nat :=
  if short = true ∧ 1 < length then some (length / 2) else none

def writePrefix (frame : List UInt8) (short : Bool) : List UInt8 :=
  match shortPart frame.length short with
  | none => frame
  | some width => frame.take width

theorem short_room {length width : Nat} {short : Bool} (room : shortPart length short = some width) :
    short = true ∧ 0 < width ∧ width < length := by
  unfold shortPart at room
  split at room
  · rename_i cut
    have := Option.some.inj room
    exact ⟨cut.1, by omega⟩
  · contradiction

/-- The transport may consume any part of an offer, including zero bytes. -/
theorem partial_transfer (frame : List UInt8) (short : Bool) (used : Nat)
    (fits : used ≤ (writePrefix frame short).length) :
    (writePrefix frame short).take used ++ frame.drop used = frame := by
  cases room : shortPart frame.length short with
  | none => simp [writePrefix, room, List.take_append_drop]
  | some width =>
    have offer : writePrefix frame short = frame.take width := by simp [writePrefix, room]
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
