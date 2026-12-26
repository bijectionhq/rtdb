import RTDB.Link.Generated
import RTDB.Read.CounterSweep

namespace RTDB.Link.counter_sweep

open RTDB.Read

theorem link_counter_key (stop : Int) (width cap : Nat) :
    counter_key stop width cap ↔ CounterSweep.counterKey stop width cap := by
  simp [counter_key, CounterSweep.counterKey, and_assoc]

theorem link_counter_add (amount : Nat) (stop : Int) (width cap : Nat) (close : Int) :
    counter_add amount stop width cap close ↔ CounterSweep.counterAdd amount stop width cap close := by
  simp [counter_add, CounterSweep.counterAdd, CounterSweep.counterKey, and_assoc]

def outcome : Terms → CounterSweep.Outcome
  | .Retire => .retire
  | .Retry delay attempt => .retry delay attempt
  | .Park width => .park width

theorem link_settlement (epoch : Nat) (key : Bool) (revision : Nat) (terms : Terms) (cap : Nat) :
    settlement epoch key revision terms cap ↔ CounterSweep.settlement epoch key revision (outcome terms) cap := by
  cases terms <;> simp [settlement, CounterSweep.settlement, outcome, and_assoc]

theorem link_wait_allowed (terms : Terms) (limit : Nat) :
    wait_allowed terms limit ↔ CounterSweep.waitAllowed (outcome terms) limit := by
  cases terms <;> simp [wait_allowed, CounterSweep.waitAllowed, outcome]

#print axioms link_counter_key
#print axioms link_counter_add
#print axioms link_settlement
#print axioms link_wait_allowed
#print axioms CounterSweep.a_due_add_is_past_its_window
#print axioms CounterSweep.new_retry_has_bounded_delay
#print axioms CounterSweep.earlier_retry_remains_replayable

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
