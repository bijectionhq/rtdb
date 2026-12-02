import Std
import RTDB.Serve.Lease

namespace RTDB.Erase.Timed

structure ClockBound where
  leaseWindow : Int
  skew : Int
  delay : Int

def ClockBound.budget (p : ClockBound) : Int := p.delay - p.leaseWindow - 2 * p.skew

structure ArmAttempt where
  sampledAt : Int
  observedWall : Int
  committedAt : Int
  deadline : Int

def ArmAttempt.timely (x : ArmAttempt) (p : ClockBound) : Prop :=
  0 < p.budget ∧ x.sampledAt ≤ x.committedAt ∧ x.committedAt - x.sampledAt ≤ p.budget

def ArmAttempt.anchored (x : ArmAttempt) (p : ClockBound) : Prop :=
  x.sampledAt - p.skew ≤ x.observedWall ∧ x.observedWall + p.delay ≤ x.deadline

def leaseValid (p : ClockBound) (requestedAt now : Int) : Prop :=
  requestedAt ≤ now ∧ now - requestedAt < p.leaseWindow

def withheld_decision (cut applied eraseAt : Nat) (now due : Int) (inherited : Bool) : Prop :=
  due ≤ now ∧ (inherited = true ∨ cut < eraseAt ∨ applied < eraseAt)

def rearm_due (previous candidate : Int) : Int := max previous candidate

def arm_timely (elapsedNs budgetNsScaled : Nat) : Prop :=
  elapsedNs * RTDB.Serve.Lease.scale ≤ budgetNsScaled

theorem late_lease_requests_follow_arm {p : ClockBound} {x : ArmAttempt} {requestedAt now : Int}
    (timely : x.timely p) (anchored : x.anchored p) (skew : 0 ≤ p.skew)
    (late : x.deadline + p.skew ≤ now) (lease : leaseValid p requestedAt now) :
    x.committedAt < requestedAt := by
  rcases timely with ⟨_, _, latency⟩
  rcases anchored with ⟨clock, deadline⟩
  rcases lease with ⟨_, valid⟩
  unfold ClockBound.budget at latency
  omega

theorem no_late_disclosure {p : ClockBound} {x : ArmAttempt} {requestedAt now readerWall : Int}
    {disclosed : Prop}
    (timely : x.timely p) (anchored : x.anchored p) (skew : 0 ≤ p.skew)
    (late : x.deadline + p.skew ≤ now) (wall : now - p.skew ≤ readerWall)
    (lease : leaseValid p requestedAt now)
    (linearizable : x.committedAt < requestedAt → x.deadline ≤ readerWall → ¬ disclosed) :
    ¬ disclosed := by
  apply linearizable (late_lease_requests_follow_arm timely anchored skew late lease)
  omega

theorem late_rate_adjusted_lease_requests_follow_arm
    {error sampled committed requested now window delay skew : Nat}
    (writer reader : RTDB.Serve.Lease.Rate error)
    (sampleBeforeCommit : sampled ≤ committed) (requestBeforeUse : requested ≤ now)
    (late : sampled + delay ≤ now)
    (timely : (writer.reading committed - writer.reading sampled) * RTDB.Serve.Lease.scale +
        window * RTDB.Serve.Lease.scale ≤ (delay - 2 * skew) * (RTDB.Serve.Lease.scale - error))
    (permitted : RTDB.Serve.Lease.valid (reader.reading requested) (reader.reading now) window) :
    committed < requested := by
  have armLatency := writer.lower sampled committed sampleBeforeCommit
  have leaseLatency := RTDB.Serve.Lease.stale_service_bounded reader permitted requestBeforeUse
  apply Nat.lt_of_not_ge
  intro stale
  have duration : delay - 2 * skew ≤ (committed - sampled) + (now - requested) := by omega
  have total := Nat.mul_le_mul_right (RTDB.Serve.Lease.scale - error) duration
  rw [Nat.add_mul] at total
  omega

inductive Deadline where
  | proposed (attempt : Nat) (due : Int)
  | acknowledged (attempt : Nat) (due : Int)

def Deadline.due : Deadline → Int
  | .proposed _ due | .acknowledged _ due => due

def Deadline.rearm : Deadline → Int → Deadline
  | .proposed attempt due, candidate => .proposed (attempt + 1) (rearm_due due candidate)
  | done@(.acknowledged ..), _ => done

def Deadline.confirm (state : Deadline) (attempt : Nat) (timely : Bool) : Deadline :=
  match state with
  | .proposed openAttempt due =>
      if timely && attempt == openAttempt then .acknowledged attempt due else state
  | .acknowledged .. => state

theorem deadline_monotone_timely (state : Deadline) (candidate : Int) :
    state.due ≤ (state.rearm candidate).due := by
  cases state with
  | proposed n due => exact Int.le_max_left due candidate
  | acknowledged n due => exact Int.le_refl due

theorem deadline_confirmed_for_exact_attempt {openAttempt attempt : Nat} {due : Int} {timely : Bool}
    (success : (Deadline.proposed openAttempt due).confirm attempt timely = .acknowledged attempt due) :
    timely = true ∧ attempt = openAttempt := by
  simp only [Deadline.confirm] at success
  split at success
  · rename_i matching
    simpa using matching
  · contradiction

theorem confirmed_deadline_stable (attempt : Nat) (due candidate : Int) :
    (Deadline.acknowledged attempt due).rearm candidate = .acknowledged attempt due := rfl

theorem commit_deadline_bound_of_certificate
    {commit lowerBound delay slack deadline : Int}
    (coversCommit : lowerBound ≤ commit) (within : deadline ≤ lowerBound + delay + slack) :
    deadline ≤ commit + delay + slack := by
  omega

theorem bounded_readback_preserves_commit_bound_under_rearm
    {commit actualSample wallSample skew delay slack previous : Int}
    (wallUpper : wallSample ≤ actualSample + skew)
    (readbackUpper : actualSample ≤ commit + slack - skew)
    (previousBound : previous ≤ commit + delay + slack) :
    rearm_due previous (wallSample + delay) ≤ commit + delay + slack := by
  unfold rearm_due
  by_cases earlier : wallSample + delay ≤ previous
  · rwa [Int.max_eq_left earlier]
  · rw [Int.max_eq_right (by omega : previous ≤ wallSample + delay)]
    omega

theorem slow_arm_can_leave_stale_lease :
    ∃ (p : ClockBound) (x : ArmAttempt) (requestedAt now : Int),
      0 < p.budget ∧ x.anchored p ∧ x.deadline + p.skew ≤ now ∧
      leaseValid p requestedAt now ∧ requestedAt < x.committedAt ∧ x.committedAt ≤ now := by
  exact ⟨⟨3, 1, 6⟩, ⟨0, -1, 6, 5⟩, 5, 6, by decide,
    by simp [ArmAttempt.anchored], by decide, by simp [leaseValid], by decide, by decide⟩

end RTDB.Erase.Timed
