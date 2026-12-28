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

theorem link_range_time_spec (fixed : Option Int) (assigned : Int) :
    range_time_spec fixed assigned = PlacedMove.rangeTime fixed assigned := by
  cases fixed <;> rfl

theorem link_range_fits_spec (count limit : Nat) :
    range_fits_spec count limit ↔ PlacedMove.rangeFits count limit := by
  simp [range_fits_spec, PlacedMove.rangeFits]

#print axioms link_range_time_spec
#print axioms link_range_fits_spec
#print axioms PlacedMove.a_range_reads_its_fixed_time_or_the_assigned_time
#print axioms PlacedMove.entering_at_capacity_crosses_the_limit

end RTDB.Link.counted_row
