import RTDB.Core.FoldMetaLaws
import RTDB.Core.Resolve
import RTDB.Read.Readiness
import RTDB.Read.Ack
import RTDB.Read.WatchOpening

namespace RTDB.Read.Fresh

open RTDB.Recovery.Readiness RTDB.Read.Ack

structure HeadObservation where
  invoked : Nat
  head : Nat

def CoversAcks (ackAt : Nat → Nat → Prop) (view : HeadObservation) : Prop :=
  ∀ ackTime position, ackTime < view.invoked → ackAt ackTime position → position ≤ view.head

theorem fresh_read_covers
    {ackAt : Nat → Nat → Prop} {view : HeadObservation}
    {admittedAt applied target : Nat} {sealedMine : Option Nat} {writer : Bool}
    (ordered : admittedAt ≤ view.invoked)
    (covers : CoversAcks ackAt view)
    (fresh : readiness applied view.head true sealedMine target writer = .fresh applied) :
    ∀ ackTime position, ackTime < admittedAt → ackAt ackTime position → position ≤ applied := by
  intro ackTime position before admitted
  have honest := (readiness_honest applied view.head target true writer sealedMine).2.1 applied fresh
  rw [honest.2.2]
  exact covers ackTime position (Nat.lt_of_lt_of_le before ordered) admitted

theorem token_above_head_detected
    (token head : Nat) (ahead : head < token) :
    readiness token head true none token false = .regressed :=
  (readiness_regressed_iff_linearizable_below token head token true false none).2
    ⟨rfl, ahead⟩

/-- A database subscription whose opening round is a fresh head observation reaches every acknowledged commit past
its starting cut, in strictly increasing reports. `CoversAcks` discharges the commits acknowledged before the round
was sent; `fedAfter` is the feed's premise for the rest: the round follows the feed sample, so a commit acknowledged
once the round was sent reaches a feed entry after the sample (`WatchOpening.Sampled`). Without the round the feed
alone misses a commit (`WatchOpening.feed_alone_misses_a_commit`). -/
theorem subscription_reaches_acknowledged
    {ackAt : Nat → Nat → Prop} {view : HeadObservation} {held : Nat} {entries : List Nat}
    (covers : CoversAcks ackAt view)
    (fedAfter : ∀ ackTime position, ackAt ackTime position → view.invoked ≤ ackTime →
      ∃ entry ∈ entries, position ≤ entry) :
    RTDB.Read.WatchOpening.Covers (fun position => ∃ ackTime, ackAt ackTime position) held
        (RTDB.Read.WatchOpening.reports held view.head entries) ∧
      (held :: RTDB.Read.WatchOpening.reports held view.head entries).Pairwise (· < ·) := by
  refine ⟨RTDB.Read.WatchOpening.reports_cover ?_, RTDB.Read.WatchOpening.reports_increase held view.head entries⟩
  intro position acknowledged
  obtain ⟨ackTime, acked⟩ := acknowledged
  by_cases before : ackTime < view.invoked
  · exact Or.inl (covers ackTime position before acked)
  · exact Or.inr (fedAfter ackTime position acked (Nat.le_of_not_lt before))

theorem ack_in_every_recovery
    {atPosition durable applied installed : Nat} {readback : Bool}
    (ack : mayAcknowledge atPosition durable applied readback = true)
    (cover : durable ≤ installed) :
    0 < atPosition ∧ atPosition ≤ installed := by
  rcases (ack_gate atPosition durable applied readback).1 ack with ⟨positive, known, _⟩
  exact ⟨positive, Nat.le_trans known cover⟩


theorem acknowledged_record_persists
    (earlier later : List Entry) (position durable applied installed : Nat)
    (readback : Bool) (acked : mayAcknowledge position durable applied readback = true)
    (grows : earlier <+: later) (durableBefore : durable ≤ earlier.length)
    (installedThrough : durable ≤ installed) :
    ∃ entry, earlier[position - 1]? = some entry ∧
      (later.take installed)[position - 1]? = some entry := by
  obtain ⟨suffix, rfl⟩ := grows
  obtain ⟨positive, bounded, _⟩ := (ack_gate position durable applied readback).1 acked
  have withinEarlier : position - 1 < earlier.length := by omega
  have withinInstalled : position - 1 < installed := by omega
  refine ⟨earlier[position - 1], List.getElem?_eq_getElem withinEarlier, ?_⟩
  simp only [List.getElem?_take, withinInstalled, ↓reduceIte]
  exact List.getElem?_append_left withinEarlier ▸ List.getElem?_eq_getElem withinEarlier

end RTDB.Read.Fresh

namespace RTDB.Read.Fresh.WireClock

structure Bounds where
  behind : Nat
  ahead : Nat
  rate : Nat
  deriving DecidableEq, Repr

def valid (b : Bounds) : Bool :=
  decide (b.behind ≤ b.ahead ∧ b.ahead ≤ 600000000 ∧ b.rate ≤ 5000)

structure Fleet where
  floor : Bounds
  observed : Option Bounds
  deriving DecidableEq, Repr

def fleetBounds (f : Fleet) : Bounds :=
  match f.observed with
  | none => f.floor
  | some b => ⟨max f.floor.behind b.behind, max f.floor.ahead b.ahead, max f.floor.rate b.rate⟩

structure Cut where
  database : Nat
  position : Nat
  time : Option Int
  deriving DecidableEq, Repr

inductive Authority where
  | capability | principal
  deriving DecidableEq, Repr

/-- RTDB checks fleet bounds internally. Only the data cut crosses this boundary. -/
def emit (a : Authority) (c : Cut) : Option Fleet → Option Cut
  | none => if a = .principal then some c else none
  | some f => if valid (fleetBounds f) then some c else none

theorem fleet_admission (a : Authority) (c : Cut) (f : Fleet) :
    emit a c (some f) = some c ↔ valid (fleetBounds f) = true := by
  simp [emit]

theorem missing_capability_bounds (c : Cut) : emit .capability c none = none := rfl

/-- Boot is the lifetime of the process-local RoundTimer.
Logkeeper checks the signed cell and challenge against the request in Clock::round. -/
structure Challenge where
  cell : Nat
  nonce : Nat
  boot : Nat
  startNs : Nat

inductive Evidence where
  | offline (cut : Cut)
  | measured (signedCell signedNonce boot endNs : Nat)

/-- Admission to quorum verification, before the pure signed cluster test. -/
def duration (q : Challenge) : Evidence → Option Nat
  | .offline _ => none
  | .measured cell nonce boot stop =>
    if q.cell = cell ∧ q.nonce = nonce ∧ nonce ≠ 0 ∧ q.boot = boot ∧ q.startNs ≤ stop ∧
       (stop - q.startNs + 999) / 1000 < 18446744073709551616 then
      some ((stop - q.startNs + 999) / 1000)
    else none

theorem online_origin (q : Challenge) (cell nonce boot stop us : Nat)
    (accepted : duration q (.measured cell nonce boot stop) = some us) :
    q.cell = cell ∧ q.nonce = nonce ∧ nonce ≠ 0 ∧ q.boot = boot ∧ q.startNs ≤ stop ∧
    stop - q.startNs ≤ us * 1000 ∧ us * 1000 < stop - q.startNs + 1000 := by
  simp only [duration] at accepted
  split at accepted
  · rename_i h
    cases accepted
    exact ⟨h.1, h.2.1, h.2.2.1, h.2.2.2.1, h.2.2.2.2.1, by omega, by omega⟩
  · contradiction

theorem duration_fits_wire (q : Challenge) (e : Evidence) (us : Nat)
    (accepted : duration q e = some us) : us < 18446744073709551616 := by
  cases e with
  | offline => simp [duration] at accepted
  | measured =>
    simp only [duration] at accepted
    split at accepted
    · rename_i h
      cases accepted
      exact h.2.2.2.2.2
    · contradiction

example : duration ⟨1, 3, 5, 0⟩ (.measured 1 3 5 18446744073709551615001) = none := by decide

theorem timed_reply_is_offline (q : Challenge) (c : Cut) :
    duration q (.offline c) = none := rfl

/-- Strengthening recomputes each input of the order statistic from its signed time.
The once-widened output is the input to DbHead.effective_retry_floor. -/
def lowerInput (atUs : Int) (signed policy : Bounds) : Int :=
  atUs - Int.ofNat (max signed.ahead policy.ahead)

theorem strengthen_input (atUs : Int) (signed old requested : Bounds) :
    lowerInput atUs signed (fleetBounds ⟨old, some requested⟩) =
      min (lowerInput atUs signed old) (lowerInput atUs signed requested) := by
  simp only [lowerInput, fleetBounds, Int.ofNat_eq_natCast]
  omega

example : duration ⟨1, 3, 5, 0⟩ (.measured 1 3 6 1000) = none := by decide
example : duration ⟨1, 3, 5, 0⟩ (.measured 1 2 5 1000) = none := by decide
example : duration ⟨1, 3, 5, 0⟩ (.measured 2 3 5 1000) = none := by decide

end RTDB.Read.Fresh.WireClock

namespace RTDB.Read.Fresh.WireClock

open RTDB.Core.Resolve.Retained

/-- DbHead.effective_retry_floor consumes the folded value directly.
The Control watermark is in milliseconds and never enters this transition. -/
def applyRetryFloor {A : Type} (head : RTDB.Core.FoldMetaLaws.State) (s : State A) : State A :=
  match head.witnessLower with
  | none => s
  | some t => step s (.floor t)

theorem silent_fold {A : Type} (head : RTDB.Core.FoldMetaLaws.State) (s : State A)
    (silent : head.witnessLower = none) : applyRetryFloor head s = s := by
  simp [applyRetryFloor, silent]

theorem folded_equality {A : Type} (head : RTDB.Core.FoldMetaLaws.State) (s : State A)
    (q : Query) (t : Int) (d : Nat) (available : Bool)
    (folded : head.witnessLower = some t) (horizon : q.slot.horizon = some t)
    (monotone : s.floor.getD t ≤ t) :
    observe (applyRetryFloor head s) q d available true = .expired := by
  refine (expired_without_row _ [] q d available ?_).1
  simp [folded, step, horizon, reached, Int.max_eq_left monotone]

end RTDB.Read.Fresh.WireClock
