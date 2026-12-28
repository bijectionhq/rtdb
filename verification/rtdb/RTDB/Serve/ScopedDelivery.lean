import RTDB.Log.Contract
import Logkeeper.ProtocolBasis
import RTDB.Serve.Lease
import RTDB.Writer.Schedule
import RTDB.Writer.Suspension

namespace RTDB.Serve.ScopedDelivery

open RTDB.Serve.Lease
open RTDB.Writer.SeatRoll (Quorum keepers_quorums_intersect)

def nanosPerMillisecond : Nat := 1000000

open Logkeeper.ProtocolBasis (coarsestTickNs headLeaseHoldsNs headLeaseHoldsUs headLeaseHoldsUs_iff rate_composition)

set_option maxRecDepth 4096 in
/-- The production lease decision keeps one millisecond of the quiet window, in nanoseconds, after both clocks' rates and
one tick of rounding at each of their four readings. The keeper's own millisecond counter spends less than that
millisecond. `ClockBounds` admits at most 5000 parts per million on each side. -/
theorem held_lease_leaves_a_millisecond {elapsed quietUs holderRate keeperRate real silence : Nat}
    (room : holderRate + keeperRate ≤ 990_000)
    (holderClock : real * (scale - holderRate) ≤ (elapsed + 2) * scale)
    (keeperClock : silence * scale ≤ real * (scale + keeperRate) + 2 * scale)
    (held : headLeaseHoldsUs ((elapsed + 999) / 1000) quietUs holderRate keeperRate = true) :
    silence + nanosPerMillisecond ≤ quietUs * 1000 := by
  obtain ⟨_, _, before⟩ := (headLeaseHoldsUs_iff _ _ _ _).mp held
  unfold Logkeeper.ProtocolBasis.rateScale Logkeeper.ProtocolBasis.leasePrecisionUs at before
  unfold scale at holderClock keeperClock
  generalize denominator : 1000000 - (holderRate + keeperRate) = d at before
  generalize rounded : (elapsed + 999) / 1000 = m at before
  generalize ceiling : (m * 1000000 + d - 1) / d = c at before
  have positive : 0 < d := by omega
  have covered : m * 1000000 ≤ c * d := by
    have parts := Nat.div_add_mod (m * 1000000 + d - 1) d
    have small := Nat.mod_lt (m * 1000000 + d - 1) positive
    rw [ceiling, Nat.mul_comm d c] at parts
    generalize (m * 1000000 + d - 1) % d = r at parts small
    clear holderClock keeperClock before rounded ceiling denominator room held
    omega
  have shared : (silence - 2) * d ≤ (elapsed + 2) * 1000000 :=
    rate_composition (S := 1000000) (a := holderRate) (b := keeperRate) (t := real)
      (by omega) (by omega) holderClock
      (by rw [Nat.sub_mul]; exact Nat.sub_le_iff_le_add.mpr keeperClock)
  have spent : (silence - 2) * d ≤ (c * 1000 + 200) * d := by
    rw [Nat.add_mul, Nat.mul_right_comm c 1000 d]
    omega
  have bound := Nat.le_of_mul_le_mul_right spent positive
  unfold nanosPerMillisecond
  omega

/-- `headLeaseHoldsNs` adds the coarsest tick at each of the holder's two readings before it rounds, so its elapsed time is
longer than the counted one. -/
theorem held_ns_leaves_a_millisecond {elapsed quiet holderRate keeperRate real silence : Nat}
    (room : holderRate + keeperRate ≤ 990_000)
    (holderClock : real * (scale - holderRate) ≤ (elapsed + 2) * scale)
    (keeperClock : silence * scale ≤ real * (scale + keeperRate) + 2 * scale)
    (held : headLeaseHoldsNs elapsed quiet holderRate keeperRate = true) :
    silence + nanosPerMillisecond ≤ quiet :=
  Nat.le_trans (held_lease_leaves_a_millisecond (elapsed := elapsed + 2 * coarsestTickNs) (quietUs := quiet / 1000) room
    (Nat.le_trans holderClock (Nat.mul_le_mul_right scale (by omega))) keeperClock
    ((Bool.and_eq_true _ _).mp held).2)
    (Nat.div_mul_le_self quiet 1000)

/-- A silent interval as long as the real one, for the holder's side alone. -/
private theorem real_interval_is_bounded (real rate : Nat) :
    real * scale ≤ real * (scale + rate) + 2 * scale :=
  Nat.le_trans (Nat.mul_le_mul_left real (Nat.le_add_right scale rate)) (Nat.le_add_right _ _)

theorem keeper_counter_rounding_costs_less_than_one_millisecond {«from» to quietMs : Nat}
    (waited : quietMs ≤ to / nanosPerMillisecond - «from» / nanosPerMillisecond) :
    quietMs * nanosPerMillisecond < to - «from» + nanosPerMillisecond := by
  unfold nanosPerMillisecond at *
  omega

theorem a_final_local_check_precedes_a_successors_quiet_fence
    {holderRate keeperRate sent acknowledged snapshot checked fenced quietMs : Nat}
    (writer : Nat → Nat) (keeper : Nat → Nat → Nat)
    {writerRead : Nat → Prop} {keeperRead : Nat → Nat → Prop}
    (writerBounded : boundedReading holderRate writerRead writer)
    (keeperBounded : ∀ member, boundedReading keeperRate (keeperRead member) (keeper member))
    (sendRead : writerRead sent) (checkRead : writerRead checked)
    (acks fence : Quorum) (received signed : Nat → Nat)
    (room : holderRate + keeperRate ≤ 990_000) (ackSeen : acknowledged ≤ checked) (captured : snapshot ≤ checked)
    (receipts : ∀ member ∈ acks.members, sent ≤ received member ∧ received member ≤ acknowledged)
    (quietFence : ∀ member ∈ fence.members, member ∈ acks.members →
      (keeperRead member (received member) ∧ keeperRead member (signed member)) ∧
        received member ≤ signed member ∧
        quietMs ≤ keeper member (signed member) / nanosPerMillisecond -
          keeper member (received member) / nanosPerMillisecond)
    (assembled : ∀ member ∈ fence.members, signed member ≤ fenced)
    (leased : headLeaseHoldsNs (writer checked - writer sent) (quietMs * nanosPerMillisecond)
      holderRate keeperRate = true) :
    snapshot ≤ checked ∧ checked < fenced := by
  obtain ⟨member, acked, signing⟩ := keepers_quorums_intersect acks fence
  obtain ⟨sentBefore, heard⟩ := receipts member acked
  obtain ⟨⟨receiptRead, signingRead⟩, signedAfterReceipt, quiet⟩ := quietFence member signing acked
  have sentBeforeCheck := Nat.le_trans sentBefore (Nat.le_trans heard ackSeen)
  have waited := keeper_counter_rounding_costs_less_than_one_millisecond quiet
  have beforeSignature : checked < signed member := by
    apply Nat.lt_of_not_ge
    intro late
    have longer : signed member - received member ≤ checked - sent := by omega
    have covered := held_ns_leaves_a_millisecond room
      (writerBounded sent checked sendRead checkRead sentBeforeCheck).1
      (Nat.le_trans (keeperBounded member _ _ receiptRead signingRead signedAfterReceipt).2
        (Nat.add_le_add_right (Nat.mul_le_mul_right _ longer) _)) leased
    omega
  exact ⟨captured, Nat.lt_of_lt_of_le beforeSignature (assembled member signing)⟩

theorem delayed_acknowledgement_cannot_renew_the_send_time_window
    {sent acknowledged checked quiet holderRate keeperRate : Nat}
    (room : holderRate + keeperRate ≤ 990_000)
    (arrivesLate : quiet ≤ acknowledged - sent) (ackSeen : acknowledged ≤ checked) :
    ¬ headLeaseHoldsNs (checked - sent) quiet holderRate keeperRate = true := by
  intro held
  have covered := held_ns_leaves_a_millisecond (real := checked - sent) (silence := checked - sent) room
    (Nat.mul_le_mul (Nat.le_add_right _ 2) (Nat.sub_le scale holderRate))
    (real_interval_is_bounded _ keeperRate) held
  unfold nanosPerMillisecond at covered
  omega

structure Stand where
  segment : Nat
  epoch : Nat
  acknowledgedSend : Option Nat
  signedRate : Nat
  previous : Option Nat
  unknownSeen : Bool
  fenceSeen : Bool
  needsReseal : Bool
  capability : Bool

open Logkeeper.DurableTime (observeSuspend gap_persists)

/-- The seat serializes observations even across overlapping sends.
The acknowledgement selects a send, never a new counter origin. -/
def excludesFence (stand : Stand) (checked quietUs holderRate : Nat) : Prop :=
  stand.capability = true ∧ stand.fenceSeen = false ∧ stand.needsReseal = false ∧
    stand.unknownSeen = false ∧ observeSuspend stand.previous (some checked) = some checked ∧
    ∃ sent, stand.acknowledgedSend = some sent ∧ sent ≤ checked ∧
      headLeaseHoldsUs ((checked - sent + 2 * coarsestTickNs + 999) / 1000) quietUs holderRate stand.signedRate = true

inductive ScopeSource where
  | local (epoch : Nat)
  | readHead
  deriving DecidableEq

open Classical in
noncomputable def scopeSource (stand : Stand) (checked quietUs holderRate : Nat) : ScopeSource :=
  if excludesFence stand checked quietUs holderRate then .local stand.epoch else .readHead

theorem scope_checks_read_the_head_when_the_lease_cannot_exclude_a_fence
    (stand : Stand) (checked quietUs holderRate : Nat)
    (expired : ¬ excludesFence stand checked quietUs holderRate) :
    scopeSource stand checked quietUs holderRate = .readHead := by
  simp [scopeSource, expired]

theorem gap_forces_head_read (stand : Stand) (later : List (Option Nat))
    (checked quietUs holderRate : Nat) :
    scopeSource { stand with previous := later.foldl observeSuspend none }
      checked quietUs holderRate = .readHead := by
  apply scope_checks_read_the_head_when_the_lease_cannot_exclude_a_fence
  simp [excludesFence, gap_persists, observeSuspend]

/-- Compare the keeper's silence in the clocks' own nanoseconds. Only the local elapsed duration
gains the two reading ticks and is rounded up for the lease check. -/
theorem local_excludes_silence {stand : Stand}
    {checked quietUs holderRate real silence : Nat}
    (room : holderRate + stand.signedRate ≤ 990_000)
    (localUse : excludesFence stand checked quietUs holderRate)
    (holder : ∀ sent, stand.acknowledgedSend = some sent →
      real * (scale - holderRate) ≤ (checked - sent + 2) * scale)
    (keeper : silence * scale ≤ real * (scale + stand.signedRate) + 2 * scale) :
    silence + nanosPerMillisecond ≤ quietUs * 1000 := by
  obtain ⟨_, _, _, _, _, sent, ack, _, live⟩ := localUse
  exact held_lease_leaves_a_millisecond (elapsed := checked - sent + 2 * coarsestTickNs) room
    (Nat.le_trans (holder sent ack) (Nat.mul_le_mul_right scale (by omega))) keeper live

example : headLeaseHoldsUs ((1 + 999) / 1000) 1003 0 0 = false ∧
    headLeaseHoldsUs 0 1003 0 0 = true := by decide

theorem a_voluntary_fence_invalidates_the_local_check
    (stand : Stand) (checked quietUs holderRate : Nat) :
    scopeSource { stand with fenceSeen := true } checked quietUs holderRate = .readHead := by
  apply scope_checks_read_the_head_when_the_lease_cannot_exclude_a_fence
  simp [excludesFence]

def roll (stand : Stand) (segment : Nat) : Stand :=
  { stand with segment := segment, acknowledgedSend := none, fenceSeen := false, needsReseal := false }

theorem a_roll_keeps_the_epoch_and_needs_a_new_acknowledgement
    (stand : Stand) (segment checked quietUs holderRate : Nat) :
    (roll stand segment).epoch = stand.epoch ∧ scopeSource (roll stand segment) checked quietUs holderRate = .readHead := by
  refine ⟨rfl, ?_⟩
  apply scope_checks_read_the_head_when_the_lease_cannot_exclude_a_fence
  simp [excludesFence, roll]

open RTDB.Writer.Suspension in
def scopePermits (observed : Record) (asked selected : Nat) (ownsHead : Bool) : Prop :=
  ownsHead = true ∧ asked = selected ∧ selected ≠ 0 ∧ scopeDecision observed (some asked) = .allowed

open RTDB.Writer.Suspension in
theorem a_final_check_that_observes_suspending_refuses_even_during_a_lease
    (prior observed : Record) (asked : Nat) (admitted : scopePermits prior asked asked true)
    (suspending : observed.blocksCommits = true) :
    scopePermits prior asked asked true ∧ ¬ scopePermits observed asked asked true := by
  refine ⟨admitted, ?_⟩
  intro final
  exact an_epoch_call_is_rejected_under_suspension observed asked suspending final.2.2.2

open RTDB.Writer.Suspension in
theorem a_remote_observation_of_a_foreign_head_cannot_admit_the_seat
    (observed : Record) (asked recordedEpoch : Nat) :
    ¬ scopePermits observed asked recordedEpoch false := by
  simp [scopePermits]

open RTDB.Writer.Suspension

/-- In a scoped pool the remote observation must name the active segment,
including its genesis and writer (represented by its authenticated identity).
An unavailable or non-Hot observation supplies no such pair. -/
noncomputable def selectedEpoch (stand : Stand) (checked quiet rate : Nat)
    (remote : Option (Nat × Nat)) : Option Nat :=
  match scopeSource stand checked quiet rate with
  | .local epoch => some epoch
  | .readHead =>
    if remote = some (stand.segment, stand.epoch) then some stand.epoch else none

/-- The caller samples the published grant after the possible head wait.
A missing live publication of the requested generation refuses. -/
def admits (asked : Nat) (selection : Option Nat) (publication : Option Record) : Prop :=
  ∃ epoch grant, selection = some epoch ∧ publication = some grant ∧ scopePermits grant asked epoch true

theorem selected_epoch_is_the_seated_epoch (stand : Stand) (checked quiet rate asked : Nat)
    (remote : Option (Nat × Nat)) (publication : Option Record)
    (ok : admits asked (selectedEpoch stand checked quiet rate remote) publication) :
    asked = stand.epoch ∧ (excludesFence stand checked quiet rate ∨ remote = some (stand.segment, asked)) := by
  obtain ⟨epoch, _, hit, _, _, same, _⟩ := ok
  by_cases live : excludesFence stand checked quiet rate
  · simp [selectedEpoch, scopeSource, live] at hit
    exact ⟨same.trans hit.symm, Or.inl live⟩
  · by_cases matchesHead : remote = some (stand.segment, stand.epoch)
    · simp [selectedEpoch, scopeSource, live, matchesHead] at hit
      have eq := same.trans hit.symm
      exact ⟨eq, Or.inr (by rw [eq]; exact matchesHead)⟩
    · simp [selectedEpoch, scopeSource, live, matchesHead] at hit

theorem stale_lease_cannot_use_another_segment (stand : Stand) (checked quiet rate asked other : Nat)
    (expired : ¬ excludesFence stand checked quiet rate) (changed : other ≠ stand.segment)
    (grant : Option Record) :
    ¬ admits asked (selectedEpoch stand checked quiet rate (some (other, asked))) grant := by
  simp [admits, selectedEpoch, scopeSource, expired, changed]

theorem suspension_between_selection_and_release (asked : Nat) (first last : Option Nat)
    (prior : Option Record) (later : Record) (selected : admits asked first prior)
    (blocked : later.blocksCommits = true) :
    admits asked first prior ∧ ¬ admits asked last (some later) := by
  refine ⟨selected, ?_⟩
  rintro ⟨_, grant, _, same, _, _, _, allowed⟩
  cases Option.some.inj same
  exact an_epoch_call_is_rejected_under_suspension _ asked blocked allowed

example : headLeaseHoldsNs (98 * nanosPerMillisecond) (100 * nanosPerMillisecond) 1000 1000 = true ∧
    headLeaseHoldsNs (99 * nanosPerMillisecond) (100 * nanosPerMillisecond) 1000 1000 = false := by
  decide

set_option maxRecDepth 4096 in
/-- A host that waits the inflated length on its own clock has waited the length in true time, however fast that clock
runs within its bound and however its two readings round. Lengths and waits are in microseconds, readings in
nanoseconds. -/
theorem an_inflated_wait_outlasts_its_length {length rate waited real : Nat} (valid : rate < scale)
    (clock : waited * scale ≤ real * (scale + rate) + 2 * scale)
    (slept : inflatedWait length rate * 1000 ≤ waited) : length * 1000 ≤ real := by
  have covers := inflatedWait_covers (length := length) valid
  have counted : (waited - 2) * (scale - rate) ≤ real * scale :=
    rate_composition (S := scale) (a := 0) (b := rate) (t := real)
      (by omega) (by omega) (Nat.le_refl _)
      (by rw [Nat.sub_mul]; exact Nat.sub_le_iff_le_add.mpr clock)
  have reached := Nat.le_trans (Nat.mul_le_mul_right (scale - rate) (Nat.sub_le_sub_right slept 2)) counted
  rw [Nat.sub_mul, Nat.mul_right_comm (inflatedWait length rate) 1000 (scale - rate)] at reached
  refine Nat.le_of_mul_le_mul_right ?_ (by unfold scale; omega : 0 < scale)
  rw [Nat.mul_right_comm length 1000 scale]
  omega

/-- Logkeeper's seal of a loss sleeps the quiet window on the declarer's host, inflated by the largest rate that any policy
admits (`TenureWait`), which bounds that host's rate. The rate the
keepers signed bounds their clocks and says nothing of the declarer's. -/
theorem the_loss_deadline_outlasts_a_lease_started_before_termination
    {holderRate signedRate declarerRate sent terminated observed turn checked quietUs : Nat}
    (writer declarer : Nat → Nat)
    {writerRead declarerRead : Nat → Prop}
    (writerBounded : boundedReading holderRate writerRead writer)
    (declarerBounded : boundedReading declarerRate declarerRead declarer)
    (sendRead : writerRead sent) (checkRead : writerRead checked)
    (observationRead : declarerRead observed) (turnRead : declarerRead turn)
    (room : holderRate + signedRate ≤ 990_000) (valid : declarerRate < scale)
    (oldSend : sent ≤ terminated) (confirmed : terminated ≤ observed)
    (takeTurn : observed ≤ turn) (sentBeforeCheck : sent ≤ checked)
    (waited : declarer observed + inflatedWait quietUs declarerRate * 1000 ≤ declarer turn)
    (leased : headLeaseHoldsNs (writer checked - writer sent) (quietUs * 1000) holderRate signedRate = true) :
    checked < turn := by
  have covered := held_ns_leaves_a_millisecond (silence := checked - sent) room
    (writerBounded sent checked sendRead checkRead sentBeforeCheck).1
    (real_interval_is_bounded _ signedRate) leased
  have outlasted := an_inflated_wait_outlasts_its_length (length := quietUs) valid
    (declarerBounded observed turn observationRead turnRead takeTurn).2 (by omega)
  unfold nanosPerMillisecond at covered
  omega

/-- Negative control: a declarer that waits only the raw window. The keepers signed 500 parts per million and the
declarer's host is admitted at 5000. Its clock counts five seconds in 4.976 s of true time, while a holder 500 parts slow
still holds the lease at 4.992 s. -/
theorem a_raw_quiet_wait_can_end_inside_the_lease :
    headLeaseHoldsNs 4_990_000_000 5_000_000_000 500 500 = true ∧
      4_992_000_000 * (scale - 500) ≤ (4_990_000_000 + 2) * scale ∧
      5_000_000_000 * scale ≤ 4_976_000_000 * (scale + 5000) + 2 * scale ∧
      ¬ inflatedWait 5_000_000 5000 * 1000 ≤ 5_000_000_000 := by
  decide

end RTDB.Serve.ScopedDelivery
