import RTDB.Core.History.Time
import RTDB.System.Assumptions
import RTDB.Log.Contract
import Logkeeper.WitnessedTime.Rounds

set_option autoImplicit false

namespace RTDB.System.Assumptions

open Core.History.Time

/-- `rtdb_tx::system_time::assign` observing the round's witnessed upper bound (the writer's witnessed grant): a decision's system time is the least addressable time at or after its keeper round's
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

open Logkeeper.WitnessedTime in
/-- X-7's carriers (`WitnessIsALowerBound`, `WitnessIsAnUpperBound`) for one verified round, as Logkeeper's
witnessed-time `Bounds` (`Discharge.online_bounds`). -/
theorem keeper_round_bounds
    {params : Params} {env : Environment}
    (shared : Assumptions params env)
    {sample : KeeperRound} (verified : sample ∈ env.keeperRounds) :
    canon.Bounds (Discharge.ofOnline sample.witnessed) sample.origin sample.finished :=
  Discharge.online_bounds sample.selected (shared.aKeeperTime sample verified) sample.derived

open Logkeeper.WitnessedTime in
/-- A schedule `rtdb_log::KeeperTime` can produce: every fresh witness is a verified round, consumed after it finished.
Rounds may overlap, finish out of order and share one retained floor across clones; host clock ticks carry any reading. -/
def KeeperSchedule (env : Environment) : Int → List (Int × Event Witness) → Prop
  | _, [] => True
  | t, (now, ev) :: rest =>
      t ≤ now ∧
      (match ev with
        | .fresh w b e => ∃ sample ∈ env.keeperRounds,
            w = Discharge.ofOnline sample.witnessed ∧ b = sample.origin ∧ e = sample.finished ∧
              sample.origin ≤ sample.finished ∧ sample.finished ≤ now
        | _ => True) ∧
      KeeperSchedule env now rest

open Logkeeper.WitnessedTime in
theorem keeperSchedule_honest
    {params : Params} {env : Environment} (shared : Assumptions params env) :
    ∀ (t : Int) (sched : List (Int × Event Witness)), KeeperSchedule env t sched → Honest canon t sched
  | _, [], _ => trivial
  | _, (_, ev) :: rest, ⟨hle, hev, hrest⟩ => by
    refine ⟨hle, ?_, keeperSchedule_honest shared _ rest hrest⟩
    cases ev with
    | fresh w b e =>
      obtain ⟨sample, verified, rfl, rfl, rfl, hspan, hnow⟩ := hev
      exact ⟨hspan, hnow, keeper_round_bounds shared verified⟩
    | drift => trivial
    | tick _ => trivial

open Logkeeper.WitnessedTime in
/-- **`KeeperTime` lapses soundly for every schedule.** Replaces the retained-floor mirror of `SafeLowerBound.maxFloor`:
after any interleaving of verified rounds, retained floors (`meet ∘ forget`, `refusingAdvance_eq_meet`) and host
clock ticks, a deadline judged past (`logkeeper_law::judge_witness`, Verus area `witnessed_time`) has been reached at
the decision instant. The only premise is X-7 per round (`aKeeperTime`); no host clock enters. -/
theorem keeper_time_lapse_sound
    {params : Params} {env : Environment} (shared : Assumptions params env)
    (sched : List (Int × Event Witness)) (t₀ deadline : Int) (schedule : KeeperSchedule env t₀ sched)
    (passed : canon.passed (run canon canon.none sched) deadline = true) :
    deadline ≤ lastTime t₀ sched :=
  passed_true_at_decision canon_laws sched t₀ deadline (keeperSchedule_honest shared t₀ sched schedule) passed

open Logkeeper.WitnessedTime in
/-- **An armed wait lapses no earlier than its length after its first round began.** `rtdb_log::seat`'s
`UNDECIDED_WAIT`: the deadline is armed on the first `Undecided` round's ceiling (`WitnessedDeadline::after`,
`arm_deadline`) and a fence waits for `judge_witness` to say `Past` on a later round. By `ArmSound` and
`judge_past_sound` over both rounds' X-7 `Bounds`, the later round ended at least `wait` after the first began, for
every value of `wait`: the constant decides when the fence comes (liveness), never whether it is sound. Countermodel:
Logkeeper `Independence.independent_armSound` (`earlyArm`, armed one microsecond early). -/
theorem armed_wait_lapses_after_its_length
    {params : Params} {env : Environment} (shared : Assumptions params env)
    {first later : KeeperRound} (firstVerified : first ∈ env.keeperRounds) (laterVerified : later ∈ env.keeperRounds)
    {wait : Nat} {deadline : Int}
    (armed : canon.arm (Discharge.ofOnline first.witnessed) wait = some deadline)
    (fenced : canon.judge (Discharge.ofOnline later.witnessed) deadline = .past) :
    first.origin + (wait : Int) ≤ later.finished := by
  have armedAfter := canon_laws.armSound _ _ _ _ _ (keeper_round_bounds shared firstVerified) armed
  have lapsed := judge_past_sound canon_laws (keeper_round_bounds shared laterVerified) fenced
  omega

/-- The refusing rule that `keeperAdvance` replaced: the retained floor is merged into the fresh round's interval, and
the round is refused when the merged floor passes its ceiling. -/
def refusingAdvance (retained : Option Int) (lo hi : Int) : Option (Int × Int) :=
  let merged := match retained with | some r => max r lo | none => lo
  if hi < merged then none else some (merged, hi)

open Logkeeper.WitnessedTime in
/-- Where it answers, it is `meet (forget retained) fresh`. -/
theorem refusingAdvance_eq_meet (retained : Option Int) (lo hi m h : Int)
    (hok : refusingAdvance retained lo hi = some (m, h)) :
    canon.meet (canon.forget ⟨retained, none⟩) ⟨some lo, some hi⟩ = ⟨some m, some h⟩ := by
  rw [canon_meet_forget]
  cases retained <;> simp only [refusingAdvance] at hok <;> split at hok <;> cases hok <;> rfl

open Logkeeper.WitnessedTime in
/-- Two honest, overlapping rounds: `A` spans `[0, 10]` and is witnessed `(9, 1)`; `B` spans `[1, 12]` and is witnessed
`(2, 2)`. `A` finishes first and is retained; `B` is then refused, although the meet of the two is true of their hull.
The refusal is a false clock-fault alarm (liveness), never needed for safety. -/
theorem refusingAdvance_refuses_honest_overlap :
    (⟨some 9, some 1⟩ : Witness).Bounds 0 10 ∧
    (⟨some 2, some 2⟩ : Witness).Bounds 1 12 ∧
    refusingAdvance (some 9) 2 2 = none ∧
    (Witness.meet (Witness.forget ⟨some 9, some 1⟩) ⟨some 2, some 2⟩).Bounds 0 12 := by
  refine ⟨?_, ?_, ?_, ?_⟩ <;> decide

open Logkeeper.WitnessedTime in
/-- `rtdb_log::time::advance_retained`, total (linked by `RTDB.Link.keeper_advance`): the retained floor survives drift and meets the fresh round's directional
interval `[lo, hi]`; when the merged floor passes `hi` the ceiling rises to it, keeping `Witnessed`'s `lower ≤ upper`
(which the writer's witnessed grant, `check_not_before`, fork birth times and the decision frame rely on). It replaces the
refusing rule, `refusingAdvance`. -/
def keeperAdvance (retained : Option Int) (lo hi : Int) : Int × Int :=
  let merged := match retained with | some r => max r lo | none => lo
  (merged, max hi merged)

open Logkeeper.WitnessedTime in
/-- Its floor is the rule's `meet (forget retained) fresh`, so `passed` judges exactly as `canon` does. -/
theorem keeperAdvance_floor (retained : Option Int) (lo hi : Int) :
    (canon.meet (canon.forget ⟨retained, none⟩) ⟨some lo, some hi⟩).floor = some (keeperAdvance retained lo hi).1 := by
  exact congrArg Witness.floor (canon_meet_forget retained none lo hi)

theorem keeperAdvance_ordered (retained : Option Int) (lo hi : Int) :
    (keeperAdvance retained lo hi).1 ≤ (keeperAdvance retained lo hi).2 :=
  Int.le_max_right _ _

open Logkeeper.WitnessedTime in
/-- Sound on the hull: a retained floor true of an earlier span and a fresh round true of its own span give an answer
true of both spans' hull, however the rounds overlap or order their finishes. Raising the ceiling only weakens it. -/
theorem keeperAdvance_bounds {retained : Option Int} {lo hi b₀ e₀ b e : Int}
    (hr : canon.Bounds ⟨retained, none⟩ b₀ e₀) (hf : canon.Bounds ⟨some lo, some hi⟩ b e) :
    canon.Bounds ⟨some (keeperAdvance retained lo hi).1, some (keeperAdvance retained lo hi).2⟩
      (min b₀ b) (max e₀ e) := by
  have meet := canon_meet_forget_bounds hr hf
  rw [canon_bounds, Witness.bounds_iff] at meet ⊢
  refine ⟨meet.1, ?_⟩
  intro upper hu
  obtain rfl := Option.some.inj hu
  exact Int.le_trans (meet.2 hi rfl) (Int.le_max_left _ _)

open Logkeeper.WitnessedTime in
/-- The origin handed to a relay or an empty Head starts after the request,
even when the winning retained floor came from an earlier opening. The hull
alone only bounds the earlier start. Delivery must follow both finishes. -/
theorem keeperAdvance_request_bounds {retained : Option Int} {lo hi b₀ e₀ b e request delivered : Int}
    (hr : canon.Bounds ⟨retained, none⟩ b₀ e₀) (hf : canon.Bounds ⟨some lo, some hi⟩ b e)
    (fresh : request ≤ b) (oldDone : e₀ ≤ delivered) (done : e ≤ delivered) :
    canon.Bounds ⟨some (keeperAdvance retained lo hi).1, some (keeperAdvance retained lo hi).2⟩
      request delivered := by
  have hull := keeperAdvance_bounds hr hf
  rw [canon_bounds, Witness.bounds_iff] at hull hf ⊢
  refine ⟨fun lower eq => Int.le_trans (hull.1 lower eq) (Int.max_le.mpr ⟨oldDone, done⟩), ?_⟩
  intro upper eq
  obtain rfl := Option.some.inj eq
  exact Int.le_trans fresh (Int.le_trans (hf.2 hi rfl) (Int.le_max_left _ _))

open Logkeeper.WitnessedTime in
/-- A retained ceiling would let a post-publication request arm from time 2
even though the request began at 9. Drift keeps only the old floor. -/
theorem retained_ceiling_cannot_arm_new_request :
    ¬ canon.Bounds ⟨some 1, some 2⟩ 9 10 ∧ keeperAdvance (some 1) 9 10 = (9, 10) := by
  rw [canon_bounds]
  decide

open Logkeeper.WitnessedTime in
/-- Where the refusing rule answered, the total rule answers the same. -/
theorem keeperAdvance_extends {retained : Option Int} {lo hi m h : Int}
    (hok : refusingAdvance retained lo hi = some (m, h)) : keeperAdvance retained lo hi = (m, h) := by
  have agreed := refusingAdvance_eq_meet retained lo hi m h hok
  rw [canon_meet_forget] at agreed
  have floor : (keeperAdvance retained lo hi).1 = m :=
    Option.some.inj (congrArg Witness.floor agreed)
  have ceiling : hi = h := Option.some.inj (congrArg Witness.ceiling agreed)
  have ordered : m ≤ h := by
    change (if hi < (keeperAdvance retained lo hi).1 then none
            else some ((keeperAdvance retained lo hi).1, hi)) = some (m, h) at hok
    rw [floor, ceiling] at hok
    by_cases crossed : h < m
    · rw [ite_eq_left crossed] at hok
      contradiction
    · omega
  apply Prod.ext
  · exact floor
  · change max hi (keeperAdvance retained lo hi).1 = h
    rw [floor, ceiling, Int.max_eq_left ordered]

open Logkeeper.WitnessedTime in
/-- The origin caps delivery at floor + remaining, while the hop carries
the ceiling forward. This characterizes the verdict, before rate rounding
and credential checks can further shorten delivery. -/
theorem relay_budget_after_uncertainty {lo hi deadline : Int} {elapsed remaining : Nat}
    (cap : Relay.cap ⟨some lo, some hi⟩ remaining = some deadline)
    (fit : hi + elapsed ≤ Logkeeper.i64Max) :
    Relay.judge ⟨some lo, some hi⟩ elapsed deadline = .notYet ↔
      0 < remaining ∧ hi + elapsed < lo + remaining := by
  have armed : Witness.arm ⟨none, some lo⟩ remaining = some deadline := cap
  obtain ⟨origin, same, _, eq⟩ := Witness.arm_eq_some armed
  have origin_eq : lo = origin := Option.some.inj same
  subst origin
  rw [Relay.judge, Relay.carry_some fit, canon_judge]
  by_cases past : deadline ≤ lo
  · rw [ite_eq_left past]
    exact iff_of_false (by decide) (by omega)
  · rw [ite_eq_right past]
    by_cases live : hi + elapsed < deadline
    · rw [ite_eq_left live]
      exact iff_of_true rfl (by omega)
    · rw [ite_eq_right live]
      exact iff_of_false (by decide) (by omega)

open Logkeeper.WitnessedTime in
theorem relay_width_consumes_the_entire_window :
    Relay.cap ⟨some 10, some 40⟩ 30 = some 40 ∧
    Relay.judge ⟨some 10, some 40⟩ 0 40 = .undetermined ∧
    Relay.judge ⟨some 10, some 38⟩ 0 40 = .notYet := by decide

open Logkeeper.WitnessedTime in
/-- **The false clock-fault alarm is gone.** `refusingAdvance_refuses_honest_overlap`'s rounds: `A` spans `[0, 10]`
witnessed `(9, 1)` and is retained; `B` spans `[1, 12]` witnessed `(2, 2)`. The refusing rule refused `B`; the total
rule answers `(9, 9)`, true of the hull `[0, 12]` (`rust/crates/log/src/time.rs`
`an_honest_overlapping_round_is_answered_on_the_retained_floor`). -/
theorem keeperAdvance_answers_honest_overlap :
    keeperAdvance none 9 1 = (9, 9) ∧
    (keeperAdvance none 1 9).1 < 8 ∧
    refusingAdvance (some 9) 2 2 = none ∧
    keeperAdvance (some 9) 2 2 = (9, 9) ∧
    (⟨some 9, some 9⟩ : Witness).Bounds 0 12 := by
  refine ⟨?_, ?_, ?_, ?_, ?_⟩ <;> decide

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
