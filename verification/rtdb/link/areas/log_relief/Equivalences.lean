import RTDB.Link.Generated
import RTDB.Writer.LogRelief

/-! `writer/src/pipeline/log_pressure/relief_step.rs` `next_step`, the contract of `relief` in Verus area `log_relief`,
is Lean `RTDB.Writer.LogRelief.relief`. -/

namespace RTDB.Link.log_relief

open RTDB.Writer

def stepOf : LogRelief.Step → Relief
  | .publish => .Publish
  | .cut => .Cut
  | .roll => .Roll
  | .drop => .Drop
  | .probe => .Probe

def loadOf (l : LogRelief.Load) : LoadFacts :=
  ⟨l.work, l.below, l.cut, l.live, l.flushed, l.crowded, l.noted, l.full, l.share, l.heavy⟩

set_option maxHeartbeats 8000000 in
theorem link_next_step (l : LogRelief.Load) :
    next_step (loadOf l) = (LogRelief.relief l).map stepOf := by
  rcases l with ⟨work, below, cut, live, flushed, crowded, noted, full, share, heavy⟩
  cases cut <;> cases noted <;> cases crowded <;> cases work <;> cases full <;> cases share <;> cases below <;>
    cases live <;> cases flushed <;> cases heavy <;>
    simp [next_step, pressed, due, worth, loadOf, stepOf, LogRelief.relief, LogRelief.Load.pressed, LogRelief.Load.due,
      LogRelief.Load.worth]

#print axioms link_next_step

end RTDB.Link.log_relief
