import RTDB.Link.Generated
import RTDB.Writer.LogRelief

/-! `writer/src/pipeline/log_pressure/relief_step.rs` `next_step`, the contract of `relief` in Verus area `log_relief`,
is Lean `RTDB.Writer.LogRelief.relief`. -/

namespace RTDB.Link.log_relief

open RTDB.Writer

theorem link_cached_below (savedFloor savedEnd bytes floor end_ : Nat) :
    cached_below savedFloor savedEnd bytes floor end_ =
      LogRelief.cachedBelow savedFloor savedEnd bytes floor end_ := by
  simp [cached_below, LogRelief.cachedBelow]

theorem link_watches_uncovered (noted : Bool) (uncovered : Nat) (threshold : Option Nat) :
    watches_uncovered noted uncovered threshold ↔ LogRelief.watchesUncovered noted uncovered threshold = true := by
  cases threshold <;> simp [watches_uncovered, LogRelief.watchesUncovered, LogRelief.reachesDue]

#print axioms link_cached_below
#print axioms link_watches_uncovered

theorem link_retry_run {Run : Type} [Nonempty Run] (run : Run) (sameStep : Bool)
    (previous current : Nat × Option Nat) :
    retry_run run sameStep previous current = LogRelief.retryRun run sameStep previous current := by
  simp [retry_run, LogRelief.retryRun]

#print axioms link_retry_run

theorem link_has_share (uncovered : Nat) (quota : Option Nat) :
    has_share uncovered quota ↔ LogRelief.hasShare uncovered quota = true := by
  cases quota <;> simp [has_share, LogRelief.hasShare, Nat.max_le] <;> omega

theorem link_reaches_due (bytes : Nat) (threshold : Option Nat) :
    reaches_due bytes threshold ↔ LogRelief.reachesDue bytes threshold = true := by
  cases threshold <;> simp [reaches_due, LogRelief.reachesDue]

#print axioms link_has_share
#print axioms link_reaches_due

def stepOf : LogRelief.Step → Relief
  | .publish => .Publish
  | .cut => .Cut
  | .root => .Root
  | .trim => .Trim

def loadOf (l : LogRelief.Load) : LoadFacts :=
  ⟨l.work, l.trims, l.cut, l.live, l.noted, l.full, l.share, l.heavy⟩

theorem link_next_step (l : LogRelief.Load) :
    next_step (loadOf l) = (LogRelief.relief l).map stepOf := by
  rcases l with ⟨work, trims, cut, live, noted, full, share, heavy⟩
  cases cut <;> cases trims <;> cases noted <;> cases work <;> cases full <;> cases share <;>
    cases live <;> cases heavy <;>
    simp [next_step, due, worth, loadOf, stepOf, LogRelief.relief, LogRelief.Load.due,
      LogRelief.Load.worth]

#print axioms link_next_step

theorem projected_cut (l : LogRelief.Load) (noTrim : l.trims = false)
    (eligible : (l.due || (l.noted && l.worth)) = true) (live : l.live = true) :
    next_step (loadOf { l with cut := false }) = some .Cut := by
  rw [link_next_step, LogRelief.projected_cut l noTrim eligible live]
  rfl

#print axioms projected_cut

end RTDB.Link.log_relief
