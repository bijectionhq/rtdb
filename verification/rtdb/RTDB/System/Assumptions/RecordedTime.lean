import RTDB.Core.History.Time
import RTDB.System.Assumptions

set_option autoImplicit false

namespace RTDB.System.Assumptions

open Core.History.Time

/-- An observed assignment is within the shared clock band exactly when the predecessor leaves room. -/
theorem observed_assignment_within_clock_band
    {params : Params} {env : Environment} {crashRestart storage objectStore deterministic : Prop}
    (shared : Assumptions params env crashRestart storage objectStore deterministic)
    (process : env.Process) (atTime : Nat) {lead : Option Nat} {previous : Option Int} {assigned : Int}
    (accepted : assign lead previous (.observed (env.wallReading process atTime)) = .ok assigned) :
    let skew := (params.uncertainty.microseconds : Int)
    ((atTime : Int) - skew ≤ assigned ∧ assigned ≤ (atTime : Int) + skew) ↔
      ∀ prior, previous = some prior → prior < (atTime : Int) + skew := by
  dsimp only
  have clock := shared.aClock process atTime
  cases previous with
  | none =>
    have exactTime := (finish_ok.mp accepted).2
    exact iff_of_true ⟨exactTime ▸ clock.1, exactTime ▸ clock.2⟩ (by simp)
  | some prior =>
    have exactTime := (finish_ok.mp accepted).2
    change max (env.wallReading process atTime) (prior + 1) = assigned at exactTime
    rw [← exactTime]
    constructor
    · intro bounded earlier equal
      cases equal
      have room := Int.le_trans (Int.le_max_right (env.wallReading process atTime) (prior + 1)) bounded.2
      omega
    · intro room
      have fits := room prior rfl
      exact ⟨Int.le_trans clock.1 (Int.le_max_left ..), Int.max_le.mpr ⟨clock.2, by omega⟩⟩

theorem a_predecessor_at_the_clock_ceiling_forces_the_next_time_above_it :
    assign none (some 102) (.observed 100) = .ok 103 ∧
      ¬ ((100 : Int) - 2 ≤ 103 ∧ (103 : Int) ≤ 100 + 2) := by
  constructor <;> cbv

end RTDB.System.Assumptions
