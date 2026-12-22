import Std

namespace RTDB.Serve.Lease

def scale : Nat := 1000000

def defaultWindow : Nat := 30000000

def defaultRateError : Nat := 1000

def defaultDeadline : Nat := 120000000

def valid (requestedAt now window : Nat) : Prop :=
  requestedAt ≤ now ∧ now - requestedAt < window

def drainElapsed (closureSeen now window rateError : Nat) : Prop :=
  rateError < scale ∧ closureSeen ≤ now ∧
    window * (scale + rateError) ≤ (now - closureSeen) * (scale - rateError)

/-- One process's clock and the instants at which the run read it. The rate is bounded between two of those readings.
A bound between every two instants would leave no room for drift (`bounded_everywhere_has_no_drift`). -/
structure Rate (error : Nat) where
  reading : Nat → Nat
  read : Nat → Prop
  lower (a b : Nat) : read a → read b → a ≤ b →
    (b - a) * (scale - error) ≤ (reading b - reading a) * scale
  upper (a b : Nat) : read a → read b → a ≤ b →
    (reading b - reading a) * scale ≤ (b - a) * (scale + error)

/-- A clock whose elapsed time stays within `error` parts per `scale` of real elapsed time between two instants at which
the run read it, stated over readings alone so that modules outside the clock fence can carry the bound. -/
def boundedReading (error : Nat) (read : Nat → Prop) (reading : Nat → Nat) : Prop :=
  ∀ start finish, read start → read finish → start ≤ finish →
    (finish - start) * (scale - error) ≤ (reading finish - reading start) * scale ∧
      (reading finish - reading start) * scale ≤ (finish - start) * (scale + error)

/-- Bounded between every two instants, a clock gains exactly one unit in each unit of real time. No clock that drifts
satisfies this form, whatever its rate error. -/
theorem bounded_everywhere_has_no_drift {error : Nat} {reading : Nat → Nat} (small : error < scale)
    (bounded : boundedReading error (fun _ => True) reading) (instant : Nat) :
    reading (instant + 1) = reading instant + 1 := by
  have unit := bounded instant (instant + 1) trivial trivial (Nat.le_succ instant)
  rw [show instant + 1 - instant = 1 by omega] at unit
  unfold scale at small unit
  omega

/-- A clock that loses one part in two thousand meets the default bound at two readings thirty seconds apart. -/
theorem a_drifting_clock_is_bounded_at_its_readings :
    boundedReading defaultRateError (fun instant => instant = 0 ∨ instant = 30_000_000)
      (fun instant => instant - instant / 2000) := by
  intro start finish first last ordered
  rcases first with rfl | rfl <;> rcases last with rfl | rfl
  · decide
  · decide
  · exact absurd ordered (by decide)
  · decide

def toServingRate (errorPpm : Nat) (read : Nat → Prop) (reading : Nat → Nat)
    (bounded : ∀ start finish, read start → read finish → start ≤ finish →
      (finish - start) * (scale - errorPpm) ≤ (reading finish - reading start) * scale ∧
        (reading finish - reading start) * scale ≤ (finish - start) * (scale + errorPpm)) :
    Rate errorPpm where
  reading := reading
  read := read
  lower start finish first last ordered := (bounded start finish first last ordered).1
  upper start finish first last ordered := (bounded start finish first last ordered).2

example : (toServingRate 0 (fun _ => True) (fun t => t + 7) (by
    intro start finish _ _ _
    simp [Nat.add_sub_add_right])).reading 3 = 10 := rfl

theorem stale_service_bounded {error requested now window : Nat} (clock : Rate error)
    (requestRead : clock.read requested) (useRead : clock.read now)
    (permitted : valid (clock.reading requested) (clock.reading now) window)
    (ordered : requested ≤ now) :
    (now - requested) * (scale - error) < window * scale :=
  Nat.lt_of_le_of_lt (clock.lower requested now requestRead useRead ordered)
    (Nat.mul_lt_mul_of_pos_right permitted.2 (by decide))

theorem declared_successor_closes_acks {error requested closure observed published now window : Nat}
    (holder declarer : Rate error)
    (requestRead : holder.read requested) (useRead : holder.read now)
    (observationRead : declarer.read observed) (publicationRead : declarer.read published)
    (requestBeforeClosure : requested ≤ closure)
    (closureObserved : closure ≤ observed)
    (observationBeforePublish : observed ≤ published)
    (requestBeforeUse : requested ≤ now)
    (leased : valid (holder.reading requested) (holder.reading now) window)
    (drained : drainElapsed (declarer.reading observed) (declarer.reading published) window error) :
    now < published := by
  have ratePlusPositive : 0 < scale + error := by unfold scale; omega
  have enoughRealTime : window * scale ≤ (published - observed) * (scale - error) := by
    have bound := Nat.mul_le_mul_right (scale - error)
      (declarer.upper observed published observationRead publicationRead observationBeforePublish)
    have composed := Nat.le_trans (Nat.mul_le_mul_right scale drained.2.2)
      (show ((declarer.reading published - declarer.reading observed) * (scale - error)) * scale ≤
        ((published - observed) * (scale + error)) * (scale - error) by
          simpa [Nat.mul_assoc, Nat.mul_left_comm, Nat.mul_comm] using bound)
    apply Nat.le_of_mul_le_mul_right _ ratePlusPositive
    simpa [Nat.mul_assoc, Nat.mul_left_comm, Nat.mul_comm] using composed
  apply Nat.lt_of_not_ge
  intro late
  have longer : published - observed ≤ now - requested := by omega
  exact (Nat.not_lt_of_ge (Nat.le_trans enoughRealTime (Nat.mul_le_mul_right _ longer)))
    (stale_service_bounded holder requestRead useRead leased requestBeforeUse)

def quietFloorCoversLease (window rateError quiet : Nat) : Prop :=
  rateError < scale ∧ window * (scale + rateError) ≤ quiet * (scale - rateError)

/-- A keeper measuring quiet can run fast while the displaced holder runs slow. -/
theorem quiet_claim_excludes_prior_service {error requested quietSince grant now window quiet : Nat}
    (holder keeper : Rate error)
    (requestRead : holder.read requested) (useRead : holder.read now)
    (quietRead : keeper.read quietSince) (grantRead : keeper.read grant)
    (requestBeforeQuiet : requested ≤ quietSince) (quietBeforeGrant : quietSince ≤ grant)
    (requestBeforeUse : requested ≤ now)
    (leased : valid (holder.reading requested) (holder.reading now) window)
    (keeperMonotonic : keeper.reading quietSince ≤ keeper.reading grant)
    (observed : quiet ≤ keeper.reading grant - keeper.reading quietSince)
    (floor : quietFloorCoversLease window error quiet) : now < grant :=
  declared_successor_closes_acks holder keeper requestRead useRead quietRead grantRead requestBeforeQuiet (Nat.le_refl quietSince)
    quietBeforeGrant requestBeforeUse leased
    ⟨floor.1, keeperMonotonic, Nat.le_trans floor.2 (Nat.mul_le_mul_right _ observed)⟩

example :
    defaultWindow * scale ≤ 30_031_000 * (scale - defaultRateError) ∧
    30_031_000 ≤ 30_040_010 ∧ valid 0 29_979_990 defaultWindow ∧
    30_010_000 * (scale + defaultRateError) = 30_040_010 * scale ∧
    30_010_000 * (scale - defaultRateError) = 29_979_990 * scale := by
  unfold valid
  decide

example : ¬ quietFloorCoversLease defaultWindow defaultRateError 30_060_000 ∧
    quietFloorCoversLease defaultWindow defaultRateError 30_061_000 := by
  unfold quietFloorCoversLease
  decide

structure ServingLease where
  requestedAt : Nat
  window : Nat

def restart : Option ServingLease := none

def permits : Option ServingLease → Nat → Prop
  | none, _ => False
  | some lease, now => valid lease.requestedAt now lease.window

/-- Complete an authorized renewal within its request-time window. -/
def completeRenewal (requestedAt completedAt window : Nat) (authorized : Bool) :
    Option ServingLease :=
  if authorized = true ∧ requestedAt ≤ completedAt ∧ completedAt - requestedAt < window then
    some ⟨requestedAt, window⟩
  else none

theorem completed_renewal_permits_iff {requestedAt completedAt now window : Nat} {authorized : Bool}
    (requestBeforeCompletion : requestedAt ≤ completedAt) (completionBeforeUse : completedAt ≤ now) :
    permits (completeRenewal requestedAt completedAt window authorized) now ↔
      authorized = true ∧ valid requestedAt now window := by
  unfold completeRenewal
  split
  next granted => exact ⟨fun permitted => ⟨granted.1, permitted⟩, And.right⟩
  next denied =>
    constructor
    · exact False.elim
    · intro permitted
      have elapsed : completedAt - requestedAt < window := by
        have useWithinWindow := permitted.2.2
        omega
      exact denied ⟨permitted.1, requestBeforeCompletion, elapsed⟩

example : completeRenewal 0 defaultWindow defaultWindow true = none := rfl

inductive ServingView where
  | held (epoch : Nat) (lease : Option ServingLease)
  | closed (epoch : Nat)

def ServingView.epoch : ServingView → Nat
  | .held epoch _ | .closed epoch => epoch

def ServingView.admits (view : ServingView) (epoch now : Nat) : Prop :=
  match view with
  | .held current lease => current = epoch ∧ permits lease now
  | .closed _ => False

/-- The transition label records the epoch of an outbound release. -/
inductive ViewStep : ServingView → Option Nat → ServingView → Prop where
  | renew {epoch lease renewed requested completed window authorized} :
      completeRenewal requested completed window authorized = some renewed →
      ViewStep (.held epoch lease) none (.held epoch (some renewed))
  | close {epoch lease} : ViewStep (.held epoch lease) none (.closed epoch)
  | send {epoch} : ViewStep (.closed epoch) (some epoch) (.closed epoch)
  | begin {old next} : old < next →
      ViewStep (.closed old) none (.held next none)

theorem ViewStep.epoch_nondecreasing {before sent after} (step : ViewStep before sent after) :
    before.epoch ≤ after.epoch := by
  cases step <;> simp [ServingView.epoch] <;> omega

inductive ViewTrace (start : ServingView) : ServingView → Prop where
  | initial : ViewTrace start start
  | step {before sent after} : ViewTrace start before → ViewStep before sent after →
      ViewTrace start after

theorem after_closure {epoch view} (trace : ViewTrace (.closed epoch) view) :
    view = .closed epoch ∨ epoch < view.epoch := by
  induction trace with
  | initial => exact Or.inl rfl
  | step _ transition previous =>
    rcases previous with same | advanced
    · subst_vars
      cases transition
      · exact Or.inl rfl
      · exact Or.inr (by assumption)
    · exact Or.inr (Nat.lt_of_lt_of_le advanced transition.epoch_nondecreasing)

theorem release_closes_view {before after view : ServingView} {released serving now : Nat}
    (sent : ViewStep before (some released) after) (later : ViewTrace after view)
    (admitted : view.admits serving now) : before = .closed released ∧ released < serving := by
  cases sent
  refine ⟨rfl, ?_⟩
  rcases after_closure later with closed | advanced
  · subst view
    exact False.elim admitted
  · cases view with
    | closed _ => exact False.elim admitted
    | held current _ =>
      change released < current at advanced
      exact admitted.1 ▸ advanced

example : ¬ ViewStep (.held 7 (some ⟨0, 30⟩)) (some 7) (.closed 7) := by
  intro sent
  cases sent

theorem restart_never_extends (now : Nat) : ¬ permits restart now := by
  simp [permits, restart]

theorem permit_unneeded_within_model (ended lossProved commit : Prop)
    (terminal : ended ∨ lossProved) (endSilent : ended → ¬ commit)
    (lossSilent : lossProved → ¬ commit) : ¬ commit :=
  terminal.elim endSilent lossSilent

theorem default_deadline_has_rate_margin :
    defaultWindow * scale < defaultDeadline * (scale - defaultRateError) := by decide

theorem drain_no_rate_margin : ¬ drainElapsed 0 defaultWindow defaultWindow defaultRateError := by
  unfold drainElapsed
  decide

end RTDB.Serve.Lease
