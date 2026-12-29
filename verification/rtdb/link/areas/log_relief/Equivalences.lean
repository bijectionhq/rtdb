import RTDB.Link.Generated
import RTDB.Writer.LogRelief

/-! `writer/src/pipeline/log_pressure/relief_step.rs` `next_step`, the contract of `relief` in Verus area `log_relief`,
is Lean `RTDB.Writer.LogRelief.relief`. -/

namespace RTDB.Link.log_relief

open RTDB.Writer

theorem link_cached_below (savedFloor savedBase bytes floor base : Nat) :
    cached_below savedFloor savedBase bytes floor base =
      LogRelief.cachedBelow savedFloor savedBase bytes floor base := by
  simp [cached_below, LogRelief.cachedBelow]

theorem link_watches_uncovered (noted : Bool) (segment : Nat) (threshold : Option Nat) :
    watches_uncovered noted segment threshold ↔ LogRelief.watchesUncovered noted segment threshold = true := by
  cases threshold <;> simp [watches_uncovered, LogRelief.watchesUncovered, LogRelief.reachesDue]

#print axioms link_cached_below
#print axioms link_watches_uncovered

theorem link_retry_run {Run : Type} [Nonempty Run] (run : Run) (sameStep : Bool)
    (previous current : Nat × Nat × Option Nat) :
    retry_run run sameStep previous current = LogRelief.retryRun run sameStep previous current := by
  simp [retry_run, LogRelief.retryRun]

#print axioms link_retry_run

theorem link_has_share (segment : Nat) (quota : Option Nat) :
    has_share segment quota ↔ LogRelief.hasShare segment quota = true := by
  cases quota <;> simp [has_share, LogRelief.hasShare, Nat.max_le] <;> omega

theorem link_reaches_due (bytes : Nat) (threshold : Option Nat) :
    reaches_due bytes threshold ↔ LogRelief.reachesDue bytes threshold = true := by
  cases threshold <;> simp [reaches_due, LogRelief.reachesDue]

theorem link_pressure_flushed (noted published : Option Nat) :
    pressure_flushed noted published ↔ LogRelief.pressureFlushed noted published = true := by
  cases noted <;> cases published <;> simp [pressure_flushed, LogRelief.pressureFlushed]

#print axioms link_pressure_flushed
#print axioms link_has_share
#print axioms link_reaches_due

def stepOf : LogRelief.Step → Relief
  | .publish => .Publish
  | .cut => .Cut
  | .roll => .Roll
  | .drop => .Drop
  | .probe => .Probe

theorem link_roll_ready (step : Option LogRelief.Step) (elapsed : Bool) :
    roll_ready ((step.map stepOf).getD .Measure) elapsed ↔ LogRelief.rollReady step elapsed = true := by
  cases step with
  | none => simp [roll_ready, LogRelief.rollReady]
  | some step => cases step <;> simp [roll_ready, stepOf, LogRelief.rollReady]

#print axioms link_roll_ready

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

theorem projected_cut (l : LogRelief.Load) (pressure : l.pressed = true)
    (eligible : (l.due || l.worth) = true) (live : l.live = true) (pending : l.flushed = false) :
    next_step (loadOf { l with cut := false }) = some .Cut := by
  rw [link_next_step, LogRelief.projected_cut l pressure eligible live pending]
  rfl

#print axioms projected_cut

/-- Looking past a pending cut cannot skip newer live rows on an absent or stale root. -/
theorem skipped_live_cut_has_covering_root (l : LogRelief.Load) (head : Nat) (published : Option Nat)
    (measured : l.flushed = true ↔ pressure_flushed (some head) published)
    (pressure : l.pressed = true) (eligible : (l.due || l.worth) = true) (live : l.live = true)
    (skipped : next_step (loadOf { l with cut := false }) ≠ some .Cut) :
    ∃ through, published = some through ∧ head ≤ through := by
  have covered : l.flushed = LogRelief.pressureFlushed (some head) published :=
    Bool.eq_iff_iff.mpr (measured.trans (link_pressure_flushed _ _))
  apply LogRelief.skipped_cut_has_root l head published covered pressure eligible live
  intro cut
  apply skipped
  rw [link_next_step, cut]
  rfl

#print axioms skipped_live_cut_has_covering_root

end RTDB.Link.log_relief
