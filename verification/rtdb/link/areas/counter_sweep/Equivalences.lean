import RTDB.Link.Generated
import RTDB.Read.CounterSweep

namespace RTDB.Link.counter_sweep

open RTDB.Read

theorem link_serves_counter (owner home : Nat) :
    serves_counter owner home ↔ CounterSweep.serves owner home := by
  simp [serves_counter, CounterSweep.serves]

theorem link_closure_floor (cut : Int) (witness : Option Int) :
    closure_floor cut witness = CounterSweep.floor cut witness := by
  cases witness with
  | none => rfl
  | some lower =>
    simp only [closure_floor, CounterSweep.floor]
    by_cases h : cut < lower
    · simp [h, show ¬ lower ≤ cut by omega]
    · simp [h, show lower ≤ cut by omega]

theorem link_refresh_from (version : Nat) (pending : Option Int) :
    refresh_from version pending = CounterSweep.refresh version pending := by
  cases pending <;> rfl

#print axioms link_serves_counter
#print axioms link_closure_floor
#print axioms link_refresh_from

end RTDB.Link.counter_sweep
