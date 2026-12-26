import Logkeeper.DurableTime
import Logkeeper.FreshRounds
import RTDB.Writer.Window

namespace RTDB.Writer.AppendWitness

/-- The opening names a capability allocation. The retained tail is metadata.
Revocation reads the shared cells at consumption, even for an older snapshot. -/
structure Origin where
  database : Nat
  seat : Nat
  opening : Nat
  segment : Nat
  deriving DecidableEq

structure Live where
  owner : Origin
  tail : List Nat
  withdrawn : Bool
  fenced : Nat → Bool
  unknown : Nat → Bool
  rolledEnd : Nat → Option Nat

def usable (now : Live) (sent : Origin) : Bool :=
  !now.withdrawn && !now.fenced sent.opening && !now.unknown sent.opening &&
  !now.fenced now.owner.opening && !now.unknown now.owner.opening &&
  decide (sent.database = now.owner.database ∧ sent.seat = now.owner.seat)

def consume (now : Live) (sent : Origin) : Bool :=
  usable now sent && decide (sent = now.owner)

/-- A reservation belongs to its request.
Only the ordered challenge starts after all members have arrived. -/
inductive Challenge (T : Type) where
  | prepared (stamp : T)
  | ordered (round : T)

def deliver {T : Type} : Challenge T → T × Option T
  | .prepared stamp => (stamp, none)
  | .ordered round => (round, some round)

def MayConsume (same raw effective : Bool) : Prop :=
  same = true ∧ raw = false ∧ effective = false

def Current (coverage : Option Bool) : Prop := coverage = some true

/-- The earliest admissible time consistent with the append proposal and both writer floors. -/
def appendFloor (proposed lower census : Int) : Int := max proposed (max lower census)

theorem append_floor_is_least (proposed lower census limit : Int) :
    appendFloor proposed lower census ≤ limit ↔
      proposed ≤ limit ∧ lower ≤ limit ∧ census ≤ limit := by
  simp only [appendFloor, Int.max_def]
  (repeat' split) <;> omega

#print axioms append_floor_is_least

def mayProbe (ordinary publication fence rawStart rawEnd effectiveStart : Bool) : Prop :=
  ordinary = true ∧ publication = false ∧ fence = false ∧
    rawStart = false ∧ rawEnd = false ∧ effectiveStart = false

def receiptAbsent {T E : Type} (lookup : Except E (Option T)) : Prop :=
  lookup = .ok none

/-- Every prepared open time starts with a complete read of an absent receipt.
The effective upper bound remains for the interval check at append. -/
theorem open_time_requires_a_miss {T E : Type} {lookup : Except E (Option T)}
    {ordinary publication fence rawStart rawEnd effectiveStart same : Bool}
    (sameOpening : same = true)
    (eligible : mayProbe ordinary publication fence rawStart rawEnd effectiveStart)
    (miss : receiptAbsent lookup) :
    lookup = .ok none ∧ ordinary = true ∧ publication = false ∧ fence = false ∧
      MayConsume same rawStart effectiveStart ∧ rawEnd = false := by
  obtain ⟨order, plain, unfenced, lower, upper, effective⟩ := eligible
  exact ⟨miss, order, plain, unfenced, ⟨sameOpening, lower, effective⟩, upper⟩

/-- A cache hit at the live seat preserves the exact challenge and its opening.
The epoch check and the projection of opening identity are the caller's. -/
theorem only_ordered_rounds_are_shared {T : Type} {challenge : Challenge T} {value : T}
    {coverage : Option Bool} (live : Current coverage)
    (hit : (deliver challenge).2 = some value) :
    challenge = .ordered value ∧ (deliver challenge).1 = value ∧
      coverage = some true := by
  cases challenge with
  | prepared => simp [deliver] at hit
  | ordered round =>
    have same : round = value := Option.some.inj hit
    subst value
    exact ⟨rfl, rfl, live⟩

theorem a_prepared_stamp_is_private {T : Type} (stamp : T) {same raw effective : Bool}
    (eligible : MayConsume same raw effective) (now : Live) (sent : Origin)
    (accepted : consume now sent = true) :
    sent = now.owner ∧ same = true ∧ raw = false ∧ effective = false ∧
      deliver (.prepared stamp) = (stamp, none) := by
  exact ⟨of_decide_eq_true (Bool.and_eq_true_iff.mp accepted).2,
    eligible.1, eligible.2.1, eligible.2.2, rfl⟩

#print axioms only_ordered_rounds_are_shared
#print axioms a_prepared_stamp_is_private

inductive Authority where
  | current | rolled | historical
  deriving DecidableEq

def classify (now : Live) (sent : Origin) (last : Nat) : Authority :=
  if usable now sent then
    if sent = now.owner then .current
    else if sent.segment ≠ now.owner.segment ∧
        (now.rolledEnd sent.segment).any (fun cut => decide (last ≤ cut)) = true
      then .rolled else .historical
  else .historical

def settle (observed : Authority) (now : Live) (sent : Origin) (last : Nat) : Bool :=
  decide (observed ≠ .historical ∧ classify now sent last ≠ .historical)

theorem trim_preserves_current (now : Live) (drop last : Nat)
    (live : usable now now.owner = true) :
    let trimmed := { now with tail := now.tail.drop drop }
    classify trimmed now.owner last = .current ∧ consume trimmed now.owner = true := by
  change classify now now.owner last = .current ∧ consume now now.owner = true
  simp [classify, consume, live]

theorem withdrawal_withholds_reply (now : Live) (sent : Origin) (last : Nat) (prior : Authority) :
    settle prior { now with withdrawn := true } sent last = false ∧
    consume { now with withdrawn := true } sent = false := by
  simp [settle, classify, usable, consume]

theorem historical_stays_withheld (now : Live) (sent : Origin) (last : Nat) :
    settle .historical now sent last = false := by simp [settle]

theorem rolled_requires_coverage (now : Live) (sent : Origin) (last : Nat)
    (accepted : classify now sent last = .rolled) :
    sent.seat = now.owner.seat ∧ consume now sent = false ∧
    ∃ cut, now.rolledEnd sent.segment = some cut ∧ last ≤ cut := by
  unfold classify at accepted
  split at accepted
  · rename_i live
    split at accepted
    · contradiction
    · rename_i different
      split at accepted
      · rename_i covered
        have same : sent.seat = now.owner.seat := by
          exact (of_decide_eq_true (Bool.and_eq_true_iff.mp live).2).2
        refine ⟨same, by simp [consume, different], ?_⟩
        cases h : now.rolledEnd sent.segment with
        | none => simp [h] at covered
        | some cut =>
          refine ⟨cut, rfl, ?_⟩
          simpa [h] using covered.2
      · contradiction
  · contradiction

private def second : Live :=
  ⟨⟨1, 7, 12, 2⟩, [1], false, fun _ => false, fun _ => false,
   fun s => if s = 1 then some 6 else none⟩

example : classify second ⟨1, 7, 11, 1⟩ 6 = .rolled := by decide
example : classify second ⟨1, 7, 11, 1⟩ 7 = .historical := by decide
example : classify second ⟨1, 8, 12, 2⟩ 6 = .historical := by decide
example : classify second ⟨1, 7, 11, 2⟩ 6 = .historical := by decide
example : settle .current { second with unknown := fun _ => true } second.owner 6 = false := by decide

/-- Install the authenticated replay row without manufacturing any acknowledgement
or clock. The key includes the receipt namespace. -/
def replay (s : Window.State Nat Nat) (key : Nat) (row : Window.Receipt Nat) :
    Window.State Nat Nat :=
  { s with durable := Window.update s.durable key (some row), staged := fun _ => none }

theorem repaired_retry (s : Window.State Nat Nat) (req : Window.Request Nat Nat)
    (row : Window.Receipt Nat) (w : Window.Witness) :
    Window.step (replay s req.key row) req w =
      (if row.body = req.body then .answered row else .conflict, replay s req.key row) := by
  by_cases same : row.body = req.body <;>
    simp [Window.step, Window.decideRequest, replay, Window.update, same]

theorem repaired_interior_keeps_prefix (s : Window.State Nat Nat)
    (two five : Window.Receipt Nat) (w : Window.Witness) :
    let installed := replay (replay s 2 two) 5 five
    Window.decideRequest installed ⟨2, two.body, ⟨none, none⟩⟩ w = .answered two ∧
    Window.decideRequest installed ⟨5, five.body, ⟨none, none⟩⟩ w = .answered five := by
  simp [Window.decideRequest, replay, Window.update]

open _root_.Logkeeper.FreshRounds
open _root_.Logkeeper.DurableTime

/-- Only the earlier operation gets this bound. The selected clock members
may differ from the storage quorum. The invocation follows observation of
that quorum, and registration on the unsent round precedes its challenge. -/
theorem earlier_sync_before_cutoff
    {key taken sent finished call : Nat} {r : Logkeeper.FreshRounds.Round} {last : Option Logkeeper.FreshRounds.Round}
    (before : Run key 0 none taken (some r))
    (after : Run key (taken + 1) (step key taken (some r) key (.take r.id)) finished last)
    (send : taken ≤ sent) (complete : sent ≤ finished)
    (answered : call ∈ r.replies ++ late r.id last)
    (clock : Nat → Int) (ordered : ∀ i j, i ≤ j → clock i ≤ clock j)
    {storage members : List Nat} {synced : Nat → Option Int} {q : Nat}
    {acked bad : Nat → Bool} {known hi cutoff : Int}
    (ack : Acknowledged storage synced q acked known) (seen : known ≤ clock call)
    {answers : List Answer} {nonce f : Nat} {signedAt : Answer → Int} {policy : ClockBounds}
    (sel : SelectedAnswers members answers nonce f)
    (round : BoundedRound members answers nonce signedAt bad f (clock sent) (clock finished))
    (computed : roundLatestBegin? answers f policy = some hi)
    (prior : Option Int) (early : Window.assign prior hi < cutoff) :
    ∃ t, t < cutoff ∧ DurableAt storage synced q t := by
  rw [no_late_replies before after, List.append_nil] at answered
  have registration := (answer_after_call before after send complete answered).1
  have causal := ordered call sent (Nat.le_of_lt registration)
  have bound := (roundLatestBegin_sound sel round computed).2.1
  have grant := Window.assign_ge_hi prior hi
  exact ⟨known, by omega, ack.durable⟩

/-! ### Taking the append's witness interval as the commit time

`writer/src/pipeline/writer/witness_time.rs` `WitnessTime::of` (Verus area `retained_watch_ack`, link area
`cut_action`) decides whether a batched write without a prepared witness may commit at a time in the interval
`[lower, ceiling]` the seat can witness at append. `can_use_append_witness` takes its answer, asking the retry key's
admission at `lower` only for `keyedAtLower`. -/

/-- The decision on the append's witness interval. -/
inductive Time where
  | refused
  | open
  | keyedAtLower
  deriving DecidableEq, Repr

/-- The smallest signed 64-bit time: no witness was held. -/
def unwitnessed : Int := -9223372036854775808

/-- The decision for an interval that ends before the request's `before` bound, under its retry `horizon`. -/
def timeUnder (horizon : Option Int) (lower ceiling : Int) : Time :=
  match horizon with
  | none => .open
  | some h => if unwitnessed < lower ∧ ceiling < h then .keyedAtLower else .refused

/-- The decision for the interval `[lower, ceiling]` under the request's `before` bound and retry `horizon`. -/
def time (before horizon : Option Int) (lower ceiling : Int) : Time :=
  match before with
  | some b => if b ≤ ceiling then .refused else timeUnder horizon lower ceiling
  | none => timeUnder horizon lower ceiling

/-- Every time a write commits at lies in the interval. -/
def Within (lower ceiling t : Int) : Prop := lower ≤ t ∧ t ≤ ceiling

/-- The law: an admitted interval never reaches the request's `before` bound, and a keyed retry's interval lies above
a real witness and below its horizon. So any commit time the append is stamped with, anywhere in the interval, is
admissible for the request's window and for its retry key's horizon. -/
theorem admitted_within_bounds {before horizon : Option Int} {lower ceiling t : Int}
    (admitted : time before horizon lower ceiling ≠ .refused) (at_ : Within lower ceiling t) :
    (∀ b, before = some b → t < b) ∧ (∀ h, horizon = some h → unwitnessed < lower ∧ t < h) := by
  obtain ⟨low, high⟩ := at_
  have under : timeUnder horizon lower ceiling ≠ .refused → ∀ h, horizon = some h → unwitnessed < lower ∧ t < h := by
    intro ok h eq
    subst eq
    simp only [timeUnder] at ok
    split at ok
    · rename_i fits
      exact ⟨fits.1, by omega⟩
    · exact absurd rfl ok
  cases hb : before with
  | none =>
    rw [hb] at admitted
    exact ⟨by simp, under admitted⟩
  | some b =>
    rw [hb] at admitted
    simp only [time] at admitted
    split at admitted
    · exact absurd rfl admitted
    · rename_i below
      exact ⟨fun b' eq => by cases eq; omega, under admitted⟩

/-- Fault control: an interval whose ceiling reaches the `before` bound is refused, whatever the horizon. -/
theorem ceiling_at_before_refused (horizon : Option Int) (lower ceiling : Int) :
    time (some ceiling) horizon lower ceiling = .refused := by
  simp [time]

/-- Fault control: a keyed retry with no witness held is refused, however far its horizon. -/
theorem unwitnessed_keyed_refused (before : Option Int) (h ceiling : Int) :
    time before (some h) unwitnessed ceiling = .refused := by
  cases before with
  | none => simp [time, timeUnder]
  | some b =>
    simp only [time]
    split
    · rfl
    · simp [timeUnder]

end RTDB.Writer.AppendWitness
