import RTDB.Link.Generated
import RTDB.Writer.PlacedMove

/-! `tx/src/transact/candidate/counted_row.rs` `tallied`, the contract of `recount` in Verus area `counted_row`, is Lean
`RTDB.Writer.PlacedMove.tally`. -/

namespace RTDB.Link.counted_row

open RTDB.Writer

theorem link_tallied (count : Nat) (vacated head after : Bool) :
    tallied count vacated head after = (PlacedMove.tally count vacated head after : Nat) := by
  cases vacated <;> cases head <;> cases after <;> simp [tallied, PlacedMove.tally] <;> (split <;> omega)

#print axioms link_tallied

end RTDB.Link.counted_row
