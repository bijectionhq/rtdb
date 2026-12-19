import RTDB.Core.History.Time
import RTDB.System.Assumptions

set_option autoImplicit false

namespace RTDB.System.Assumptions

open Core.History.Time

/-- `rtdb_tx::time::assign`: a decision's system time is the least addressable time at or after its keeper round's
witnessed upper bound and after its predecessor. It never precedes the true start of that round, and it stays within any
ceiling at or above the witnessed upper bound exactly when the predecessor leaves room. No host wall clock enters. -/
theorem witnessed_assignment_follows_round_start
    {params : Params} {env : Environment}
    (shared : Assumptions params env)
    {sample : KeeperRound} (verified : sample ∈ env.keeperRounds)
    {lead : Option Nat} {previous : Option Int} {assigned : Int}
    (accepted : assign lead previous (.observed sample.witnessed.latestBeginUs) = .ok assigned) :
    sample.origin ≤ assigned ∧
      ∀ ceiling, sample.witnessed.latestBeginUs ≤ ceiling →
        (assigned ≤ ceiling ↔ ∀ prior, previous = some prior → prior < ceiling) := by
  have upper := (shared.witnessed_round_sound verified).2
  have exactTime := (finish_ok.mp accepted).2
  cases previous with
  | none =>
    change sample.witnessed.latestBeginUs = assigned at exactTime
    refine ⟨by omega, fun ceiling within => iff_of_true (by omega) (by simp)⟩
  | some prior =>
    change max sample.witnessed.latestBeginUs (prior + 1) = assigned at exactTime
    rw [← exactTime]
    refine ⟨Int.le_trans upper (Int.le_max_left ..), fun ceiling within => ?_⟩
    constructor
    · intro bounded earlier equal
      cases equal
      have room := Int.le_trans (Int.le_max_right sample.witnessed.latestBeginUs (prior + 1)) bounded
      omega
    · intro room
      have fits := room prior rfl
      exact Int.max_le.mpr ⟨within, by omega⟩

theorem a_predecessor_at_the_clock_ceiling_forces_the_next_time_above_it :
    assign none (some 102) (.observed 100) = .ok 103 ∧
      ¬ ((100 : Int) - 2 ≤ 103 ∧ (103 : Int) ≤ 100 + 2) := by
  constructor <;> cbv

/-- A keeper round inside a call bounds the call: its witnessed lower bound is at or before the call returned and its
upper bound at or after the call was invoked, with no slack beyond the signed bounds the round already applied. -/
theorem keeper_witness_bounds_call_time
    {params : Params} {env : Environment}
    (shared : Assumptions params env)
    {sample : KeeperRound} (verified : sample ∈ env.keeperRounds) {invoked returned : Int}
    (insideCall : invoked ≤ sample.origin ∧ sample.finished ≤ returned) :
    sample.witnessed.earliestEndUs ≤ returned ∧ invoked ≤ sample.witnessed.latestBeginUs := by
  obtain ⟨lower, upper⟩ := shared.witnessed_round_sound verified
  constructor <;> omega

/-- `rtdb_log::KeeperTime` keeps a monotone retained lower bound: joining a floor that was qualified no later than the
round ended keeps the call bounds (`SafeLowerBound.maxFloor`). -/
theorem keeper_witness_with_retained_floor_bounds_call_time
    {params : Params} {env : Environment}
    (shared : Assumptions params env)
    {sample : KeeperRound} (verified : sample ∈ env.keeperRounds) {invoked returned remembered qualifiedAt : Int}
    (insideCall : invoked ≤ sample.origin ∧ sample.finished ≤ returned)
    (qualifiedFloor : remembered ≤ qualifiedAt) (earlier : qualifiedAt ≤ sample.finished) :
    max sample.witnessed.earliestEndUs remembered ≤ returned ∧ invoked ≤ sample.witnessed.latestBeginUs := by
  obtain ⟨lower, upper⟩ := shared.witnessed_round_sound verified
  exact ⟨Int.max_le.mpr ⟨by omega, by omega⟩, by omega⟩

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
