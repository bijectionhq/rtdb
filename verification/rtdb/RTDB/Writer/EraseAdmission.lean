import Std

namespace RTDB.Writer.EraseAdmission

/-- A bounded leg needs evidence of a grant strictly before expiry. -/
def legLive (expiry grant : Option Int) : Prop :=
  ∀ limit, expiry = some limit → ∃ tick, grant = some tick ∧ tick < limit

theorem bounded_leg_needs_grant (limit : Int) :
    ¬ legLive (some limit) none := by
  simp [legLive]

theorem expired_leg_refused {limit tick : Int} (late : limit ≤ tick) :
    ¬ legLive (some limit) (some tick) := by
  simp [legLive] <;> omega

/-- A delayed commit cannot restart the legal erase clock. -/
def origin (request : Option Int) (commit : Int) : Int :=
  min (request.getD commit) commit

theorem deadline_bounded (request : Option Int) (commit duration : Int) :
    origin request commit + duration ≤ commit + duration ∧
    ∀ start, request = some start → origin request commit + duration ≤ start + duration := by
  cases request <;> simp [origin] <;> omega

/-- The decision and its stamp share the same bounded origin. -/
def witnessed (decision ceiling assigned witness : Int) : Prop :=
  assigned = decision ∧ decision = ceiling ∧ ceiling = witness

theorem cutoff_exact {decision ceiling assigned witness : Int}
    (valid : witnessed decision ceiling assigned witness) (duration : Int) :
    assigned + duration = ceiling + duration ∧ assigned + duration = witness + duration := by
  unfold witnessed at valid
  omega

/-- A resolution owes the earliest of its legal, family and first-part deadlines, immediately when late. -/
def resolutionDeadline (commit legal : Int) (family first : Option Int) : Int :=
  max commit (min legal (min (family.getD legal) (first.getD legal)))

theorem resolution_cannot_restart_the_clock {decision ceiling assigned witness duration : Int}
    (valid : witnessed decision ceiling assigned witness) (positive : 0 ≤ duration)
    (family first : Option Int) :
    let due := resolutionDeadline assigned (assigned + duration) family first
    assigned ≤ due ∧ due ≤ witness + duration ∧
      (∀ inherited, family = some inherited ∨ first = some inherited → due ≤ inherited ∨ due = assigned) := by
  have same := (cutoff_exact valid duration).2
  cases family <;> cases first <;> simp [resolutionDeadline, Int.min_def, Int.max_def] <;> grind

end RTDB.Writer.EraseAdmission
