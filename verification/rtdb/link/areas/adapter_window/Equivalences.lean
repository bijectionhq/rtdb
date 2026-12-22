import RTDB.Link.Generated
import RTDB.Writer.AdapterWindow

/-! `typed/src/judge/judge_step.rs` `window_verdict` and `within_verdict`, the contracts of `judge_window` and
`judge_within` in Verus area `adapter_submit_judge`, are Lean `RTDB.Writer.AdapterWindow.judge` and `outside`. -/

namespace RTDB.Link.adapter_window

open RTDB.Writer

def boundsOf : AdapterWindow.Window → WindowBounds
  | .notBefore bound => .NotBefore bound
  | .before bound => .Before bound
  | .between lower upper => .Between lower upper

def sideOf : AdapterWindow.Side → WindowViolation
  | .early => .Early
  | .late => .Late

def verdictOf : Option AdapterWindow.Side → Except WindowViolation Unit
  | none => .ok ()
  | some side => .error (sideOf side)

def decisionOf : Option AdapterWindow.Side → WindowDecision
  | none => .Admitted
  | some side => .Outside (sideOf side)

theorem link_window_lower (window : AdapterWindow.Window) : window_lower (boundsOf window) = window.lower := by
  cases window <;> rfl

theorem link_window_upper (window : AdapterWindow.Window) : window_upper (boundsOf window) = window.upper := by
  cases window <;> rfl

theorem link_window_verdict (window : AdapterWindow.Window) (assigned : Int) :
    window_verdict (boundsOf window) assigned = verdictOf (AdapterWindow.judge window assigned) := by
  unfold window_verdict below_window past_window
  rw [link_window_lower, link_window_upper]
  cases window with
  | notBefore bound =>
    by_cases early : assigned < bound <;>
      simp [AdapterWindow.Window.lower, AdapterWindow.Window.upper, AdapterWindow.judge, verdictOf, sideOf, early]
  | before bound =>
    by_cases late : bound ≤ assigned <;>
      simp [AdapterWindow.Window.lower, AdapterWindow.Window.upper, AdapterWindow.judge, verdictOf, sideOf, late]
  | between lower upper =>
    by_cases early : assigned < lower <;> by_cases late : upper ≤ assigned <;>
      simp [AdapterWindow.Window.lower, AdapterWindow.Window.upper, AdapterWindow.judge, verdictOf, sideOf, early, late]

theorem link_within_verdict (within : Option AdapterWindow.Window) (assigned : Int) :
    within_verdict (within.map boundsOf) assigned = decisionOf (AdapterWindow.outside within assigned) := by
  cases within with
  | none => rfl
  | some window =>
    simp only [within_verdict, Option.map, AdapterWindow.outside, link_window_verdict]
    cases AdapterWindow.judge window assigned <;> rfl

#print axioms link_window_lower
#print axioms link_window_upper
#print axioms link_window_verdict
#print axioms link_within_verdict

end RTDB.Link.adapter_window
