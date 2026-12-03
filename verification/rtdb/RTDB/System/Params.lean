import RTDB.System.Scope
import RTDB.System.Units

set_option autoImplicit false

namespace RTDB.System

open Units

def StreamRole.faultBudget : StreamRole → Nat
  | .journal | .rootControl | .activationControl => 2
  | .application => 1

def StreamRole.ensembleSize (role : StreamRole) : Nat :=
  2 * role.faultBudget + 1

/-- Applies to each governing ensemble with zones resolved from its authenticated roster. -/
structure AdmittedEnsemble (role : StreamRole) {Keeper Zone : Type}
    [DecidableEq Zone] (members : List Keeper) (zoneOf : Keeper → Zone) : Prop where
  distinct : members.Nodup
  size : members.length = role.ensembleSize
  zoneLimit : ∀ zone, members.countP (fun keeper => decide (zoneOf keeper = zone)) ≤ role.faultBudget

private theorem countP_with_complement {Keeper : Type} (members : List Keeper) (included : Keeper → Bool) :
    members.length = members.countP included + members.countP (fun keeper => !included keeper) := by
  have total := List.length_eq_countP_add_countP included (l := members)
  have complement : (fun keeper => decide (¬ included keeper = true)) =
      (fun keeper => !included keeper) := by
    funext keeper
    cases included keeper <;> rfl
  simpa only [complement] using total

theorem AdmittedEnsemble.live_majority {role : StreamRole} {Keeper Zone : Type}
    [DecidableEq Zone] {members : List Keeper} {zoneOf : Keeper → Zone}
    (admitted : AdmittedEnsemble role members zoneOf) {unavailable : Keeper → Bool}
    (withinBudget : members.countP unavailable ≤ role.faultBudget) :
    role.faultBudget + 1 ≤ members.countP (fun keeper => !unavailable keeper) := by
  have size := admitted.size
  have total := countP_with_complement members unavailable
  unfold StreamRole.ensembleSize at size
  omega

theorem AdmittedEnsemble.majorities_overlap {role : StreamRole} {Keeper Zone : Type}
    [DecidableEq Zone] {members : List Keeper} {zoneOf : Keeper → Zone}
    (admitted : AdmittedEnsemble role members zoneOf) {first second : Keeper → Bool}
    (firstMajority : role.faultBudget < members.countP first)
    (secondMajority : role.faultBudget < members.countP second) :
    ∃ keeper ∈ members, first keeper = true ∧ second keeper = true := by
  apply Classical.byContradiction
  intro disjoint
  have remaining : members.countP second ≤ members.countP (fun keeper => !first keeper) := by
    apply List.countP_mono_left
    intro keeper member voted
    cases selected : first keeper
    · rfl
    · exact False.elim (disjoint ⟨keeper, member, selected, voted⟩)
  have size := admitted.size
  have total := countP_with_complement members first
  unfold StreamRole.ensembleSize at size
  omega

/-- U2 with a positive rate denominator, expressed in scaled microseconds. -/
def ErasureDeadlineMargin (rateErrorPpm : Nat)
    (servingLease uncertainty erasureDeadline : Duration) : Prop :=
  let minimumRate := partsPerMillion - rateErrorPpm
  servingLease.microseconds * partsPerMillion + 2 * uncertainty.microseconds * minimumRate <
    erasureDeadline.microseconds * minimumRate

/-- Shared clock bounds and role-indexed deployment constraints. -/
structure Params where
  rateErrorPpm : Nat
  uncertainty : Duration
  messageDelay : Duration
  servingLease : Duration
  erasureDeadline : Duration
  writerQuiet : Duration
  custodyQuietMs : Nat
  rate_lt_one : rateErrorPpm < partsPerMillion
  serving_lease_positive : 0 < servingLease.microseconds
  writer_quiet_positive : 0 < writerQuiet.microseconds
  custody_quiet_margin : 4 * ceilMillis writerQuiet ≤ custodyQuietMs
  erasure_deadline_margin : ErasureDeadlineMargin rateErrorPpm servingLease uncertainty erasureDeadline

namespace Params

def defaultRateErrorPpm : Nat := 1000
def defaultServingLease : Duration := ofMillis 30000
def defaultErasureDeadline : Duration := ofMillis 120000

def writerQuietMs (params : Params) : Nat :=
  ceilMillis params.writerQuiet

theorem writerQuiet_covered (params : Params) :
    params.writerQuiet.microseconds ≤ (ofMillis params.writerQuietMs).microseconds :=
  (ceilMillis_spec _ _).mp (Nat.le_refl _)

theorem custody_quiet_covers_writer (params : Params) :
    4 * params.writerQuiet.microseconds ≤ (ofMillis params.custodyQuietMs).microseconds := by
  have covered := Nat.mul_le_mul_left 4 params.writerQuiet_covered
  have margin := Nat.mul_le_mul_right 1000 params.custody_quiet_margin
  exact Nat.le_trans (by simpa [writerQuietMs, ofMillis, Nat.mul_assoc] using covered) margin

theorem custody_waits_through_writer_guard (params : Params) {idleMs : Nat}
    (active : idleMs < 4 * params.writerQuietMs) : idleMs < params.custodyQuietMs :=
  Nat.lt_of_lt_of_le active params.custody_quiet_margin

theorem writer_guard_survives_genesis_cap (params : Params) :
    min params.writerQuietMs params.custodyQuietMs = params.writerQuietMs := by
  apply Nat.min_eq_left
  have margin : 4 * params.writerQuietMs ≤ params.custodyQuietMs := params.custody_quiet_margin
  omega

def armBudgetScaled (params : Params) : Nat :=
  (params.erasureDeadline.microseconds - 2 * params.uncertainty.microseconds) *
    (partsPerMillion - params.rateErrorPpm) - params.servingLease.microseconds * partsPerMillion

theorem arm_budget_positive (params : Params) : 0 < params.armBudgetScaled := by
  have deadline := params.erasure_deadline_margin
  unfold ErasureDeadlineMargin at deadline
  unfold armBudgetScaled
  rw [Nat.sub_mul]
  omega

theorem stale_duration_before_deadline (params : Params) (elapsed : Duration)
    (stale : elapsed.microseconds * (partsPerMillion - params.rateErrorPpm) <
      params.servingLease.microseconds * partsPerMillion) :
    elapsed.microseconds + 2 * params.uncertainty.microseconds < params.erasureDeadline.microseconds := by
  have margin := params.erasure_deadline_margin
  unfold ErasureDeadlineMargin at margin
  have scaled := Nat.lt_trans (Nat.add_lt_add_right stale _) margin
  rw [← Nat.add_mul] at scaled
  exact Nat.lt_of_mul_lt_mul_right scaled

theorem serving_duration_before_deadline (params : Params) {elapsed localElapsed : Duration}
    (clock : RateBound params.rateErrorPpm elapsed.microseconds localElapsed.microseconds)
    (fresh : localElapsed.microseconds < params.servingLease.microseconds) :
    elapsed.microseconds + 2 * params.uncertainty.microseconds < params.erasureDeadline.microseconds :=
  params.stale_duration_before_deadline elapsed
    (Nat.lt_of_le_of_lt clock.1 (Nat.mul_lt_mul_of_pos_right fresh (by decide)))

/-- An activity gap plus rounded delivery strictly below twice the Writer window remains below Custody quiet. -/
theorem custody_quiet_covers_activity_gap (params : Params) (gapMs : Nat)
    (fastEnough : gapMs + ceilMillis params.messageDelay < 2 * params.writerQuietMs) :
    (gapMs + ceilMillis params.messageDelay) * (partsPerMillion + params.rateErrorPpm) +
      (partsPerMillion - 1) < params.custodyQuietMs * partsPerMillion := by
  let elapsed := gapMs + ceilMillis params.messageDelay
  have rate := params.rate_lt_one
  have scale : partsPerMillion + params.rateErrorPpm ≤ 2 * partsPerMillion := by omega
  calc
    elapsed * (partsPerMillion + params.rateErrorPpm) + (partsPerMillion - 1) ≤
        elapsed * (2 * partsPerMillion) + (partsPerMillion - 1) :=
      Nat.add_le_add_right (Nat.mul_le_mul_left elapsed scale) _
    _ < (elapsed + 1) * (2 * partsPerMillion) := by
      rw [Nat.add_mul elapsed 1, Nat.one_mul]
      exact Nat.add_lt_add_left (by decide : partsPerMillion - 1 < 2 * partsPerMillion) _
    _ ≤ (2 * params.writerQuietMs) * (2 * partsPerMillion) :=
      Nat.mul_le_mul_right _ (Nat.succ_le_of_lt fastEnough)
    _ = (4 * params.writerQuietMs) * partsPerMillion := by
      change (2 * params.writerQuietMs) * (2 * partsPerMillion) = (2 * 2 * params.writerQuietMs) * partsPerMillion
      ac_rfl
    _ ≤ params.custodyQuietMs * partsPerMillion := Nat.mul_le_mul_right _ params.custody_quiet_margin


theorem threefold_quiet_can_miss_the_rounded_drift_budget :
    let writerQuiet := ceilMillis ⟨1001⟩
    let elapsed := 2 + ceilMillis ⟨1⟩
    let drift := 999999
    drift < partsPerMillion ∧ elapsed < 2 * writerQuiet ∧
      (elapsed * (partsPerMillion + drift) + (partsPerMillion - 1) < 4 * writerQuiet * partsPerMillion) ∧
      ¬ (elapsed * (partsPerMillion + drift) + (partsPerMillion - 1) < 3 * writerQuiet * partsPerMillion) := by
  decide

end Params
end RTDB.System
