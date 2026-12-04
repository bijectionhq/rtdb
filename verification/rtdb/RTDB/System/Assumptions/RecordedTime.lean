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

/-- A keeper sample inside the call bounds the invocation and receipt after accounting for clock uncertainty. -/
theorem keeper_witness_bounds_call_time
    {params : Params} {env : Environment} {crashRestart storage objectStore deterministic : Prop}
    (shared : Assumptions params env crashRestart storage objectStore deterministic)
    (keeper : env.Process) {invoked sampled returned : Nat} {lo hi : Int}
    (insideCall : invoked ≤ sampled ∧ sampled ≤ returned)
    (included : lo ≤ env.wallReading keeper sampled ∧ env.wallReading keeper sampled ≤ hi) :
    let skew := (params.uncertainty.microseconds : Int)
    lo - skew ≤ (returned : Int) ∧ (invoked : Int) ≤ hi + skew := by
  have accurate := shared.aClock keeper sampled
  dsimp only
  constructor <;> omega

/-- A retained witness floor preserves the call bounds when it was qualified at an earlier time. -/
theorem keeper_witness_with_retained_floor_bounds_call_time
    {params : Params} {env : Environment} {crashRestart storage objectStore deterministic : Prop}
    (shared : Assumptions params env crashRestart storage objectStore deterministic)
    (keeper : env.Process) {prior invoked sampled returned : Nat} {remembered lo hi : Int}
    (insideCall : invoked ≤ sampled ∧ sampled ≤ returned) (earlier : prior ≤ sampled)
    (qualifiedFloor : remembered ≤ (prior : Int) + params.uncertainty.microseconds)
    (included : lo ≤ max (env.wallReading keeper sampled) remembered ∧
      max (env.wallReading keeper sampled) remembered ≤ hi) :
    let skew := (params.uncertainty.microseconds : Int)
    lo - skew ≤ (returned : Int) ∧ (invoked : Int) ≤ hi + skew := by
  have accurate := shared.aClock keeper sampled
  have floorUpper : remembered ≤ (sampled : Int) + params.uncertainty.microseconds := by omega
  have signedUpper := Int.max_le.mpr ⟨accurate.2, floorUpper⟩
  have signedLower := Int.le_trans accurate.1 (Int.le_max_left (env.wallReading keeper sampled) remembered)
  dsimp only
  constructor <;> omega

theorem fast_keeper_witnesses_can_reach_a_future_deadline :
    let returned : Int := 100
    let skew : Int := 2
    let first : Int := 102
    let second : Int := 101
    let expires : Int := 101
    returned - skew ≤ first ∧ first ≤ returned + skew ∧
      returned - skew ≤ second ∧ second ≤ returned + skew ∧
      expires ≤ min first second ∧ returned < expires ∧ min first second - skew < expires := by
  decide

theorem an_accurate_sample_does_not_correct_an_unqualified_witness_floor :
    let now : Int := 100
    let skew : Int := 2
    let remembered : Int := 105
    now + skew < max now remembered := by
  decide

end RTDB.System.Assumptions
