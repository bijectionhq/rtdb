import RTDB.Link.Generated
import RTDB.Trust.StreamTransfer

namespace RTDB.Link.stream_transfer

open RTDB.Trust.StreamTransfer

theorem link_short_part_spec (length : Nat) :
    short_part_spec length = shortPart length := by
  unfold short_part_spec shortPart
  split <;> split <;> first | rfl | omega

theorem link_write_prefix_spec (frame : List UInt8) (short : Bool) :
    write_prefix_spec frame short = writePrefix frame short := by
  cases short with
  | false => rfl
  | true =>
    unfold write_prefix_spec writePrefix
    rw [link_short_part_spec]
    cases room : shortPart frame.length with
    | none => rfl
    | some width =>
      have bound := short_room room
      change seqTake frame (width : Int) = frame.take width
      rw [seqTake, seqSubrange, ite_eq_left (by omega)]
      simp

theorem exact_remainder (frame : List UInt8) (short : Bool) (used : Nat)
    (fits : used ≤ (write_prefix_spec frame short).length) :
    (write_prefix_spec frame short).take used ++ frame.drop used = frame := by
  rw [link_write_prefix_spec] at fits ⊢
  exact partial_transfer frame short used fits

#print axioms link_short_part_spec
#print axioms link_write_prefix_spec
#print axioms exact_remainder

end RTDB.Link.stream_transfer
