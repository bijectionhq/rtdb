import RTDB.Link.Generated
import RTDB.Read.PlaceCensus

namespace RTDB.Link.place_census

open RTDB.Read

theorem link_retained_resume (cut context : Bool) :
    retained_resume cut context ↔ PlaceCensus.retained cut context := by
  cases cut <;> cases context <;> simp [retained_resume, PlaceCensus.retained]

theorem link_held_resume (database : Bool) (previous current : Nat) (context : Bool) :
    held_resume database previous current context ↔ PlaceCensus.held database previous current context := by
  cases database <;> cases context <;> simp [held_resume, PlaceCensus.held]

theorem link_range_admitted (enrollment : Bool) (lower witness upper : Nat) (table : Bool) :
    range_admitted enrollment lower witness upper table ↔
      PlaceCensus.admissible enrollment lower witness upper table := by
  cases enrollment <;> cases table <;> simp [range_admitted, PlaceCensus.admissible, and_assoc]

#print axioms link_retained_resume
#print axioms link_held_resume
#print axioms link_range_admitted

end RTDB.Link.place_census
