import Logkeeper.ProtocolBasis
import RTDB.Serve.Lease
import RTDB.Writer.Schedule
import RTDB.Writer.Suspension

namespace RTDB.Serve.ScopedDelivery

open RTDB.Serve.Lease
open RTDB.Writer.SeatRoll (Quorum keepers_quorums_intersect)

def nanosPerMillisecond : Nat := 1000000

def driftMillis (quietMs error : Nat) : Nat :=
  (quietMs * 2 * error + 999999) / scale

def headLeaseWindow (quietMs error : Nat) : Nat :=
  quietMs * nanosPerMillisecond - (driftMillis quietMs error + 1) * nanosPerMillisecond

theorem drift_margin_rounds_up (quietMs error : Nat) :
    quietMs * 2 * error ≤ driftMillis quietMs error * scale := by
  simp only [driftMillis, scale]
  omega

private theorem quiet_covers_the_shortened_window {quiet margin precision error : Nat}
    (rate : error < scale) (enough : quiet * 2 * error ≤ margin * scale)
    (nonempty : 0 < quiet - (margin + precision)) :
    quietFloorCoversLease (quiet - (margin + precision)) error (quiet - precision) := by
  let window := quiet - (margin + precision)
  let effective := quiet - precision
  have splitQuiet : window + margin = effective := by
    dsimp [window, effective]
    omega
  have spent : window + effective ≤ quiet * 2 := by
    dsimp [window, effective]
    omega
  have coversDrift := Nat.le_trans (Nat.mul_le_mul_right error spent) enough
  have before : window * (scale + error) + effective * error ≤ effective * scale := calc
    _ = window * scale + (window + effective) * error := by
      rw [Nat.mul_add, Nat.add_mul, Nat.add_assoc]
    _ ≤ window * scale + margin * scale := Nat.add_le_add_left coversDrift _
    _ = effective * scale := by rw [← Nat.add_mul, splitQuiet]
  have sumRates : effective * (scale - error) + effective * error = effective * scale := by
    rw [← Nat.mul_add, Nat.sub_add_cancel (Nat.le_of_lt rate)]
  rw [← sumRates] at before
  have scaled : window * (scale + error) ≤ effective * (scale - error) := by omega
  exact ⟨rate, scaled⟩

theorem integer_margin_covers_clock_rate_and_timer_precision {quietMs error : Nat}
    (rate : error < scale) (nonempty : 0 < headLeaseWindow quietMs error) :
    quietFloorCoversLease (headLeaseWindow quietMs error) error
      (quietMs * nanosPerMillisecond - nanosPerMillisecond) := by
  have rounded := Nat.mul_le_mul_right nanosPerMillisecond (drift_margin_rounds_up quietMs error)
  have covers : (quietMs * nanosPerMillisecond) * 2 * error ≤
      (driftMillis quietMs error * nanosPerMillisecond) * scale := by
    simpa [Nat.mul_assoc, Nat.mul_left_comm, Nat.mul_comm] using rounded
  simpa only [headLeaseWindow, Nat.add_mul, Nat.one_mul] using
    (quiet_covers_the_shortened_window (precision := nanosPerMillisecond) rate covers
      (by simpa only [headLeaseWindow, Nat.add_mul, Nat.one_mul] using nonempty))

theorem keeper_counter_rounding_costs_at_most_one_millisecond {«from» to quietMs : Nat}
    (waited : quietMs ≤ to / nanosPerMillisecond - «from» / nanosPerMillisecond) :
    quietMs * nanosPerMillisecond - nanosPerMillisecond ≤ to - «from» := by
  unfold nanosPerMillisecond at *
  omega

theorem a_final_local_check_precedes_a_successors_quiet_fence
    {error sent acknowledged snapshot checked fenced quietMs : Nat}
    (writer : Nat → Nat) (keeper : Nat → Nat → Nat)
    {writerRead : Nat → Prop} {keeperRead : Nat → Nat → Prop}
    (writerBounded : boundedReading error writerRead writer)
    (keeperBounded : ∀ member, boundedReading error (keeperRead member) (keeper member))
    (sendRead : writerRead sent) (checkRead : writerRead checked)
    (acks fence : Quorum) (received signed : Nat → Nat)
    (rate : error < scale) (ackSeen : acknowledged ≤ checked) (captured : snapshot ≤ checked)
    (receipts : ∀ member ∈ acks.members, sent ≤ received member ∧ received member ≤ acknowledged)
    (quietFence : ∀ member ∈ fence.members, member ∈ acks.members →
      (keeperRead member (received member) ∧ keeperRead member (signed member)) ∧
        received member ≤ signed member ∧
        keeper member (received member) ≤ keeper member (signed member) ∧
        quietMs ≤ keeper member (signed member) / nanosPerMillisecond -
          keeper member (received member) / nanosPerMillisecond)
    (assembled : ∀ member ∈ fence.members, signed member ≤ fenced)
    (leased : valid (writer sent) (writer checked) (headLeaseWindow quietMs error)) :
    snapshot ≤ checked ∧ checked < fenced := by
  obtain ⟨member, acked, signing⟩ := keepers_quorums_intersect acks fence
  obtain ⟨sentBefore, heard⟩ := receipts member acked
  obtain ⟨⟨receiptRead, signingRead⟩, signedAfterReceipt, monotone, quiet⟩ := quietFence member signing acked
  have beforeSignature := quiet_claim_excludes_prior_service (toServingRate error writerRead writer writerBounded)
    (toServingRate error (keeperRead member) (keeper member) (keeperBounded member))
    sendRead checkRead receiptRead signingRead
    sentBefore signedAfterReceipt (Nat.le_trans sentBefore (Nat.le_trans heard ackSeen))
    leased monotone (keeper_counter_rounding_costs_at_most_one_millisecond quiet)
    (integer_margin_covers_clock_rate_and_timer_precision rate
      (Nat.lt_of_le_of_lt (Nat.zero_le _) leased.2))
  exact ⟨captured, Nat.lt_of_lt_of_le beforeSignature (assembled member signing)⟩

theorem delayed_acknowledgement_cannot_renew_the_send_time_window
    {sent acknowledged checked quietMs error : Nat}
    (arrivesLate : headLeaseWindow quietMs error ≤ acknowledged - sent)
    (ackSeen : acknowledged ≤ checked) :
    ¬ valid sent checked (headLeaseWindow quietMs error) := by
  intro validAtCheck
  have expires := validAtCheck.2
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
open Logkeeper.ProtocolBasis (headLeaseHoldsUs headLeaseHoldsUs_excludes_silent_fence)

/-- The seat serializes observations even across overlapping sends.
The acknowledgement selects a send, never a new counter origin. -/
def excludesFence (stand : Stand) (checked quietUs holderRate : Nat) : Prop :=
  stand.capability = true ∧ stand.fenceSeen = false ∧ stand.needsReseal = false ∧
    stand.unknownSeen = false ∧ observeSuspend stand.previous (some checked) = some checked ∧
    ∃ sent, stand.acknowledgedSend = some sent ∧ sent ≤ checked ∧
      headLeaseHoldsUs ((checked - sent + 999) / 1000) quietUs holderRate stand.signedRate = true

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

/-- Compare the keeper's silence in any positive number of ticks per
microsecond, including native nanoseconds. Only the local elapsed duration
is rounded up for the lease check. -/
theorem local_excludes_silence {stand : Stand}
    {checked quietUs holderRate trueTicks silentTicks ticks : Nat}
    (unitPos : 0 < ticks)
    (localUse : excludesFence stand checked quietUs holderRate)
    (holder : ∀ sent, stand.acknowledgedSend = some sent →
      trueTicks * (Logkeeper.ProtocolBasis.rateScale - holderRate) * 1000 ≤
        ticks * (checked - sent) * Logkeeper.ProtocolBasis.rateScale)
    (keeper : silentTicks * Logkeeper.ProtocolBasis.rateScale ≤
      trueTicks * (Logkeeper.ProtocolBasis.rateScale + stand.signedRate)) :
    silentTicks + ticks * Logkeeper.ProtocolBasis.leasePrecisionUs < ticks * quietUs := by
  obtain ⟨_, _, _, _, _, sent, ack, _, live⟩ := localUse
  refine headLeaseHoldsUs_excludes_silent_fence unitPos ?_ keeper live
  apply Nat.le_of_mul_le_mul_right _ (by decide : 0 < 1000)
  have rounded : checked - sent ≤ ((checked - sent + 999) / 1000) * 1000 := by omega
  refine Nat.le_trans (holder sent ack) ?_
  rw [Nat.mul_right_comm (ticks * _) Logkeeper.ProtocolBasis.rateScale 1000, Nat.mul_assoc ticks _ 1000]
  exact Nat.mul_le_mul_right _ (Nat.mul_le_mul_left ticks rounded)

example : headLeaseHoldsUs ((1 + 999) / 1000) 1001 0 0 = false ∧
    headLeaseHoldsUs 0 1001 0 0 = true := by decide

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

example : valid 0 (97 * nanosPerMillisecond) (headLeaseWindow 100 1000) ∧
    ¬ valid 0 (98 * nanosPerMillisecond) (headLeaseWindow 100 1000) := by
  unfold valid
  decide

example : valid 0 (98 * nanosPerMillisecond)
    ((100 - driftMillis 100 1000) * nanosPerMillisecond) := by
  unfold valid
  decide

def lossDeadline (receiptReading quietMs : Nat) : Nat :=
  receiptReading + quietMs * nanosPerMillisecond

theorem the_loss_deadline_outlasts_a_lease_started_before_termination
    {error sent terminated observed turn checked quietMs : Nat} (writer declarer : Nat → Nat)
    {writerRead declarerRead : Nat → Prop}
    (writerBounded : boundedReading error writerRead writer)
    (declarerBounded : boundedReading error declarerRead declarer)
    (sendRead : writerRead sent) (checkRead : writerRead checked)
    (observationRead : declarerRead observed) (turnRead : declarerRead turn)
    (rate : error < scale) (oldSend : sent ≤ terminated) (confirmed : terminated ≤ observed)
    (takeTurn : observed ≤ turn) (sentBeforeCheck : sent ≤ checked)
    (monotone : declarer observed ≤ declarer turn)
    (waited : lossDeadline (declarer observed) quietMs ≤ declarer turn)
    (leased : valid (writer sent) (writer checked) (headLeaseWindow quietMs error)) :
    checked < turn := by
  have elapsed : quietMs * nanosPerMillisecond - nanosPerMillisecond ≤
      declarer turn - declarer observed := by
    unfold lossDeadline at waited
    omega
  exact quiet_claim_excludes_prior_service (toServingRate error writerRead writer writerBounded)
    (toServingRate error declarerRead declarer declarerBounded) sendRead checkRead observationRead turnRead (Nat.le_trans oldSend confirmed)
    takeTurn sentBeforeCheck leased monotone elapsed
    (integer_margin_covers_clock_rate_and_timer_precision rate
      (Nat.lt_of_le_of_lt (Nat.zero_le _) leased.2))

end RTDB.Serve.ScopedDelivery
