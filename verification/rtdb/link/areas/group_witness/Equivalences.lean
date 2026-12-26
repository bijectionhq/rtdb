import RTDB.Link.Generated
import RTDB.Writer.AppendWitness

namespace RTDB.Link.group_witness

open RTDB.Writer

def sourceOf {T : Type} : Challenge T → AppendWitness.Challenge T
  | .Prepared stamp => .prepared stamp
  | .Ordered round => .ordered round

theorem link_distribute_spec {T : Type} [Nonempty T] (challenge : Challenge T) :
    distribute_spec challenge = AppendWitness.deliver (sourceOf challenge) := by
  cases challenge <;> rfl

theorem link_may_consume (same raw effective : Bool) :
    may_consume same raw effective ↔ AppendWitness.MayConsume same raw effective := by
  cases same <;> cases raw <;> cases effective <;> simp [may_consume, AppendWitness.MayConsume]

theorem link_current_witness (coverage : Option Bool) :
    current_witness coverage ↔ AppendWitness.Current coverage := by
  simp [current_witness, AppendWitness.Current]

theorem link_append_floor_spec (proposed lower census : Int) :
    append_floor_spec proposed lower census = AppendWitness.appendFloor proposed lower census := by
  simp only [append_floor_spec, AppendWitness.appendFloor, Int.max_def]
  (repeat' split) <;> omega

#print axioms link_append_floor_spec
#print axioms AppendWitness.append_floor_is_least
#print axioms link_distribute_spec
#print axioms link_may_consume
#print axioms link_current_witness
#print axioms AppendWitness.only_ordered_rounds_are_shared
#print axioms AppendWitness.a_prepared_stamp_is_private

end RTDB.Link.group_witness
