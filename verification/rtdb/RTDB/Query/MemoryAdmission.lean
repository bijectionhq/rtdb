import Std
import Logkeeper.Spending

namespace RTDB.Query.MemoryAdmission

structure Limits where
  child : Nat
  parent : Nat
  wordMaximum : Nat

structure Usage where
  child : Nat
  grant : Nat
  parent : Nat

def roundedUp (quantity quantum : Nat) : Nat :=
  let blocks := quantity / quantum
  if quantity % quantum = 0 then blocks * quantum else (blocks + 1) * quantum

theorem rounded_up_covers_request (quantity quantum : Nat) (positive : 0 < quantum) :
    quantity ≤ roundedUp quantity quantum := by
  have decomposed := Nat.mod_add_div quantity quantum
  have remainder := Nat.mod_lt quantity positive
  by_cases exactMultiple : quantity % quantum = 0
  · simp [roundedUp, exactMultiple]
    rw [Nat.mul_comm]
    omega
  · simp [roundedUp, exactMultiple, Nat.add_mul]
    rw [Nat.mul_comm (quantity / quantum) quantum]
    omega

theorem rounding_slack_is_below_one_quantum (quantity quantum : Nat) (positive : 0 < quantum) :
    roundedUp quantity quantum < quantity + quantum := by
  have decomposed := Nat.mod_add_div quantity quantum
  by_cases exactMultiple : quantity % quantum = 0
  · simp [roundedUp, exactMultiple]
    rw [Nat.mul_comm (quantity / quantum) quantum]
    omega
  · simp [roundedUp, exactMultiple, Nat.add_mul]
    rw [Nat.mul_comm (quantity / quantum) quantum]
    omega

def grantFor (used granted quantum : Nat) : Nat :=
  if used ≤ granted then granted else granted + roundedUp (used - granted) quantum

theorem grant_covers_usage (used granted quantum : Nat) (positive : 0 < quantum) :
    used ≤ grantFor used granted quantum := by
  by_cases covered : used ≤ granted
  · simp [grantFor, covered]
  · have additional := rounded_up_covers_request (used - granted) quantum positive
    simp only [grantFor, covered, ite_false]
    omega

theorem a_new_grant_never_shrinks (used granted quantum : Nat) :
    granted ≤ grantFor used granted quantum := by
  unfold grantFor
  split <;> omega

def rollBack (provisional : Usage) (request : Nat) : Usage :=
  { provisional with child := provisional.child - request }

def attempt (limits : Limits) (prior : Usage) (request quantum : Nat) : Bool × Usage :=
  if prior.child + request ≤ limits.child then
    let provisional := { prior with child := prior.child + request }
    let nextGrant := grantFor provisional.child prior.grant quantum
    let nextParent := prior.parent + (nextGrant - prior.grant)
    if nextGrant ≤ limits.wordMaximum ∧ nextParent ≤ limits.parent then
      (true, ⟨provisional.child, nextGrant, nextParent⟩)
    else (false, rollBack provisional request)
  else (false, prior)

theorem a_refused_admission_restores_both_counters (limits : Limits) (prior : Usage) (request quantum : Nat)
    (refused : (attempt limits prior request quantum).1 = false) :
    (attempt limits prior request quantum).2 = prior := by
  by_cases childFits : prior.child + request ≤ limits.child
  · by_cases grantFits :
      grantFor (prior.child + request) prior.grant quantum ≤ limits.wordMaximum ∧
      prior.parent + (grantFor (prior.child + request) prior.grant quantum - prior.grant) ≤ limits.parent
    · simp [attempt, childFits, grantFits] at refused
    · cases prior
      simp [attempt, childFits, grantFits, rollBack]
  · simp [attempt, childFits]

theorem admitted_charge_stays_within_its_limits (limits : Limits) (prior : Usage) (request quantum : Nat)
    (positive : 0 < quantum) (admitted : (attempt limits prior request quantum).1 = true) :
    let updated := (attempt limits prior request quantum).2
    updated.child = prior.child + request ∧
    updated.child ≤ updated.grant ∧ updated.child ≤ limits.child ∧
    updated.grant ≤ limits.wordMaximum ∧ updated.parent ≤ limits.parent ∧
    updated.parent = prior.parent + (updated.grant - prior.grant) := by
  by_cases childFits : prior.child + request ≤ limits.child
  · by_cases grantFits :
      grantFor (prior.child + request) prior.grant quantum ≤ limits.wordMaximum ∧
      prior.parent + (grantFor (prior.child + request) prior.grant quantum - prior.grant) ≤ limits.parent
    · simp [attempt, childFits, grantFits, grant_covers_usage _ _ _ positive]
    · simp [attempt, childFits, grantFits] at admitted
  · simp [attempt, childFits] at admitted

/-- The rates installed by LaneConcurrencyLimits::from_total, before small-host clamps. -/
theorem lane_percentages (n : Nat) :
    n / 100 * 60 + n % 100 * 60 / 100 = n * 60 / 100 ∧
    n / 100 * 30 + n % 100 * 30 / 100 = n * 30 / 100 ∧
    n / 100 * 15 + n % 100 * 15 / 100 = n * 15 / 100 := by
  omega

/-- Slices of a single measured CPU window. Each entry is charged AFTER its poll.
    No window reset, meter failure or competing charge in this slice. -/
def pollsFit (allowance used : Nat) : List Nat → Bool
  | [] => true
  | elapsed :: rest => decide (used < allowance) && pollsFit allowance (used + elapsed) rest

theorem cheaper_polls_fit (allowance used : Nat) (polls : List Nat)
    (room : used + polls.sum < allowance) : pollsFit allowance used polls = true := by
  induction polls generalizing used with
  | nil => rfl
  | cons elapsed rest ih =>
    rw [List.sum_cons] at room
    have start : used < allowance := by omega
    have tail := ih (used + elapsed) (by omega)
    simp [pollsFit, start, tail]

/-- In a shared window less charged CPU preserves future poll admission in one
    direction only. A meter observer can still distinguish the two executions. -/
theorem residual_polls (allowance low high : Nat) (future : List Nat)
    (le : low ≤ high) (fits : pollsFit allowance high future = true) :
    pollsFit allowance low future = true := by
  induction future generalizing low high with
  | nil => rfl
  | cons elapsed rest ih =>
    simp only [pollsFit, Bool.and_eq_true, decide_eq_true_eq] at fits ⊢
    exact ⟨Nat.lt_of_le_of_lt le fits.1, ih _ _ (Nat.add_le_add_right le elapsed) fits.2⟩

/-- Below the cap a shared future can distinguish even one nanosecond.
    Charge exactly the larger balance's remaining room and try one more poll. -/
theorem residual_gap (limit low high : Nat) (gap : low < high) (live : high < limit) :
    pollsFit limit low [limit - high, 0] = true ∧
    pollsFit limit high [limit - high, 0] = false := by
  have early : low < limit := by omega
  have left : low + (limit - high) < limit := by omega
  have right : ¬ high + (limit - high) < limit := by omega
  simp [pollsFit, early, left, live, right]

theorem final_poll_can_overshoot (n : Nat) :
    pollsFit 1 0 [n + 1] = true ∧ pollsFit 1 0 [n + 1, 0] = false := by
  simp [pollsFit]

/-- Ordinary two-level MemoryBudget::admit, without prepayment or fair-share hooks.
    Counts include every live backing once, including charges held by other readers.
    The second component is parent residency after return, excluding peak telemetry. -/
def reserveOrdinary (parentLimit childLimit parent child bytes : Nat) : Bool × Nat :=
  if parent + bytes ≤ parentLimit then
    if child + bytes ≤ childLimit then (true, parent + bytes)
    else (false, parent + bytes - bytes)
  else (false, parent)

theorem ordinary_charge (p c parent child bytes : Nat) :
    reserveOrdinary p c parent child bytes =
      if parent + bytes ≤ p ∧ child + bytes ≤ c then (true, parent + bytes)
      else (false, parent) := by
  unfold reserveOrdinary
  by_cases fits : parent + bytes ≤ p <;> simp [fits]

/-- **The two levels are two budgets of the catalog.** A reservation is admitted exactly
    when the parent and the child each admit it as `Logkeeper.Budget.slots` of their limit. -/
theorem ordinary_is_two_budgets (p c parent child bytes : Nat) :
    (reserveOrdinary p c parent child bytes).1 = true ↔
      (Logkeeper.Budget.slots p).admit parent bytes = true ∧
      (Logkeeper.Budget.slots c).admit child bytes = true := by
  rw [ordinary_charge, Logkeeper.Budget.slots_admit_iff, Logkeeper.Budget.slots_admit_iff]
  by_cases fits : parent + bytes ≤ p ∧ child + bytes ≤ c
  · rw [ite_eq_left fits]
    exact ⟨fun _ => fits, fun _ => rfl⟩
  · rw [ite_eq_right fits]
    exact ⟨fun admitted => Bool.noConfusion admitted, fun admitted => absurd admitted fits⟩

/-- **A prepaid region cannot overspend its payer** (`MemoryBudget::prepay`). The payer
    admitted `bytes` beside `rest`, and the region spends `used` of them. -/
theorem prepaid_spends_within_payer (limit rest bytes used : Nat)
    (paid : (Logkeeper.Budget.slots limit).admit rest bytes = true) (part : used ≤ bytes) :
    (Logkeeper.Budget.slots limit).admit rest used = true :=
  Logkeeper.Spending.carved_fits (Logkeeper.Budget.slots_laws limit) paid
    ((Logkeeper.Budget.slots_le_iff limit used bytes).mpr part)

/-- One measured nonempty scan opening, after the first CPU check and before any response.
    The deadline sample precedes the gate lock. An absent gate skips only capacity. -/
inductive Opening where
  | expired | saturated | proceed
  deriving DecidableEq

def openScan (now : Nat) (deadline free : Option Nat) : Opening :=
  if deadline.any (fun cutoff => decide (cutoff ≤ now)) then .expired
  else if free = some 0 then .saturated else .proceed

theorem single_sample (now : Nat) (deadline free : Option Nat) :
    (if deadline.any (fun cutoff => decide (cutoff ≤ now)) then Opening.expired
     else openScan now deadline free) = openScan now deadline free := by
  cases h : deadline.any (fun cutoff => decide (cutoff ≤ now)) <;> simp [openScan, h]

/-- At every retry a competitor takes the sole free slot and drops it after the refusal.
    Finite individual holds give no bound on the number of failed attempts. -/
theorem repeated_overtaking (attempts : Nat) :
    (∀ tick < attempts, openScan tick none (some (1 - 1)) = .saturated) ∧
    openScan attempts none (some 1) = .proceed :=
  ⟨fun _ _ => rfl, rfl⟩

#print axioms lane_percentages
#print axioms cheaper_polls_fit
#print axioms residual_polls
#print axioms residual_gap
#print axioms final_poll_can_overshoot
#print axioms ordinary_charge
#print axioms ordinary_is_two_budgets
#print axioms prepaid_spends_within_payer
#print axioms single_sample
#print axioms repeated_overtaking
#print axioms rounded_up_covers_request
#print axioms rounding_slack_is_below_one_quantum
#print axioms grant_covers_usage
#print axioms a_new_grant_never_shrinks
#print axioms a_refused_admission_restores_both_counters
#print axioms admitted_charge_stays_within_its_limits

end RTDB.Query.MemoryAdmission
