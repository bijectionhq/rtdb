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

structure Rate (error : Nat) where
  reading : Nat → Nat
  lower (a b : Nat) : a ≤ b →
    (b - a) * (scale - error) ≤ (reading b - reading a) * scale
  upper (a b : Nat) : a ≤ b →
    (reading b - reading a) * scale ≤ (b - a) * (scale + error)

def toServingRate (errorPpm : Nat) (reading : Nat → Nat)
    (bounded : ∀ start finish, start ≤ finish →
      (finish - start) * (scale - errorPpm) ≤ (reading finish - reading start) * scale ∧
        (reading finish - reading start) * scale ≤ (finish - start) * (scale + errorPpm)) :
    Rate errorPpm where
  reading := reading
  lower start finish ordered := (bounded start finish ordered).1
  upper start finish ordered := (bounded start finish ordered).2

example : (toServingRate 0 (fun t => t + 7) (by
    intro start finish _
    simp [Nat.add_sub_add_right])).reading 3 = 10 := rfl

theorem stale_service_bounded {error requested now window : Nat} (clock : Rate error)
    (permitted : valid (clock.reading requested) (clock.reading now) window)
    (ordered : requested ≤ now) :
    (now - requested) * (scale - error) < window * scale :=
  Nat.lt_of_le_of_lt (clock.lower requested now ordered)
    (Nat.mul_lt_mul_of_pos_right permitted.2 (by decide))

theorem declared_successor_closes_acks {error requested closure observed published now window : Nat}
    (holder declarer : Rate error)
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
      (declarer.upper observed published observationBeforePublish)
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
    (stale_service_bounded holder leased requestBeforeUse)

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
