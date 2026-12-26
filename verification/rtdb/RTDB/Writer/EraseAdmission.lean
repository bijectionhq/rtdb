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

end RTDB.Writer.EraseAdmission
