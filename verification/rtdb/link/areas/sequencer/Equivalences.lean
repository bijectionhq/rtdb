import RTDB.Link.Generated
import RTDB.Writer.Sequencer

/-! `writer/src/pipeline/sequencer.rs` `launches`, the test of `Sequencer::batch` in Verus area `system_time`, is Lean
`RTDB.Writer.Sequencer.launches`, which `launches_iff` equates with the condition of `parallel_iff`. -/

namespace RTDB.Link.sequencer

open RTDB.Writer

theorem link_first_time (previous : Option Int) (floor : Int) :
    first_time previous floor = RTDB.Core.History.Time.stepPast previous floor := by
  cases previous with
  | none => rfl
  | some last =>
    simp only [first_time, RTDB.Core.History.Time.stepPast, Option.elim]
    split <;> omega

theorem link_launches (last first : Nat) (previous : Option Int) (floor : Int) (count : Nat) :
    launches last first previous floor count ↔ Sequencer.launches last first previous floor count := by
  unfold launches Sequencer.launches
  rw [link_first_time]
  simp only [RTDB.Core.tMax]
  omega

#print axioms link_first_time
#print axioms link_launches

end RTDB.Link.sequencer
