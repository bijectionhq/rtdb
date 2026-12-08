import RTDB.Log.Port
import RTDB.Log.MessagePosition

set_option autoImplicit false
set_option warningAsError true

namespace RTDB.Log.Kafka

inductive Verdict where
  | apply | fenced | discarded | voided
  deriving DecidableEq, Repr

inductive SequenceDecision where
  | discard | apply | void
  deriving DecidableEq, Repr

def classifySequence (expected : Nat) (observed : Option Nat) : SequenceDecision :=
  match observed with
  | none => .discard
  | some sequence =>
    if sequence = expected then .apply else if expected < sequence then .void else .discard

inductive TermPosition where
  | expecting (sequence : Nat)
  | voided
  deriving DecidableEq, Repr

structure TermFence where
  highest : Nat
  position : TermPosition
  deriving DecidableEq, Repr

def TermFence.initial : TermFence := ⟨0, .voided⟩

inductive Record (Entry : Type) where
  | sequenced (term sequence : Nat) (entry : Entry)
  | barrier (seenTerm : Nat)
  deriving DecidableEq, Repr

def staleTerm (highest observed : Int) : Prop := observed < highest

instance (highest observed : Int) : Decidable (staleTerm highest observed) :=
  inferInstanceAs (Decidable (observed < highest))

def TermFence.admitRecord {Entry : Type} (fence : TermFence) (record : Record Entry) :
    TermFence × Verdict :=
  match record with
  | .barrier _ => (fence, .discarded)
  | .sequenced term sequence _ =>
    if staleTerm fence.highest term then (fence, .fenced)
    else if fence.highest < term then
      if sequence = 0 then (⟨term, .expecting 1⟩, .apply) else (⟨term, .voided⟩, .voided)
    else match fence.position with
      | .voided => (fence, .discarded)
      | .expecting expected =>
        match classifySequence expected (some sequence) with
        | .discard => (fence, .discarded)
        | .apply => ({ fence with position := .expecting (expected + 1) }, .apply)
        | .void => ({ fence with position := .voided }, .voided)

def Record.project {Entry : Type} (record : Record Entry) (verdict : Verdict) : Option Entry :=
  match record, verdict with
  | .sequenced _ _ entry, .apply => some entry
  | _, _ => none

/-- Every broker slot contributes one position, including inert raw records. -/
def committedFrom {Entry : Type} (fence : TermFence) : List (Record Entry) → List (Option Entry)
  | [] => []
  | record :: rest =>
    let (next, verdict) := fence.admitRecord record
    record.project verdict :: committedFrom next rest

def committed {Entry : Type} (raw : List (Record Entry)) : List (Option Entry) :=
  committedFrom TermFence.initial raw

theorem committedFrom_length {Entry : Type} (fence : TermFence) (raw : List (Record Entry)) :
    (committedFrom fence raw).length = raw.length := by
  induction raw generalizing fence with
  | nil => rfl
  | cons record rest ih =>
    cases admission : fence.admitRecord record
    simp [committedFrom, admission, ih]

theorem committedFrom_prefix_mono {Entry : Type} {first last : List (Record Entry)}
    (fence : TermFence) (extendsRaw : first <+: last) :
    committedFrom fence first <+: committedFrom fence last := by
  induction first generalizing last fence with
  | nil => simp [committedFrom]
  | cons record rest ih =>
    cases last with
    | nil => simp at extendsRaw
    | cons next tail =>
      obtain ⟨same, remaining⟩ := List.cons_prefix_cons.mp extendsRaw
      subst next
      cases admission : fence.admitRecord record
      simp only [committedFrom, admission, List.cons_prefix_cons]
      exact ⟨trivial, ih _ remaining⟩

theorem committed_prefix_mono {Entry : Type} {first last : List (Record Entry)}
    (extendsRaw : first <+: last) : committed first <+: committed last :=
  committedFrom_prefix_mono _ extendsRaw

theorem barrier_discarded {Entry : Type} (fence : TermFence) (seen : Nat) :
    fence.admitRecord (.barrier seen : Record Entry) = (fence, .discarded) := rfl

theorem stale_never_committed {Entry : Type} (fence : TermFence) {term sequence : Nat}
    (entry : Entry) (stale : term < fence.highest) :
    fence.admitRecord (.sequenced term sequence entry) = (fence, .fenced) ∧
    Record.project (.sequenced term sequence entry)
      (fence.admitRecord (.sequenced term sequence entry)).2 = none := by
  simp [TermFence.admitRecord, staleTerm, stale, Record.project]

theorem claim_opens_term {Entry : Type} (fence : TermFence) {term : Nat} (entry : Entry)
    (higher : fence.highest < term) :
    fence.admitRecord (.sequenced term 0 entry) = (⟨term, .expecting 1⟩, .apply) := by
  simp [TermFence.admitRecord, staleTerm, Nat.not_lt_of_ge (Nat.le_of_lt higher), higher]

theorem gap_voids_term {Entry : Type} {term expected observed : Nat} (entry : Entry)
    (gap : expected < observed) :
    (TermFence.mk term (.expecting expected)).admitRecord (.sequenced term observed entry) =
      (⟨term, .voided⟩, .voided) := by
  simp [TermFence.admitRecord, staleTerm, classifySequence, Nat.ne_of_gt gap, gap]

theorem void_after_gap {Entry : Type} (term : Nat) (records : List (Nat × Entry)) :
    committedFrom ⟨term, .voided⟩ (records.map fun (sequence, entry) =>
      .sequenced term sequence entry) = records.map (fun _ => none) := by
  induction records with
  | nil => rfl
  | cons record rest ih =>
    rcases record with ⟨sequence, entry⟩
    simp [committedFrom, TermFence.admitRecord, staleTerm, Record.project, ih]

theorem TermFence.highest_mono {Entry : Type} (fence : TermFence) (record : Record Entry) :
    fence.highest ≤ (fence.admitRecord record).1.highest := by
  cases record with
  | barrier => exact Nat.le_refl _
  | sequenced term sequence entry =>
    by_cases stale : staleTerm fence.highest term
    · simp [TermFence.admitRecord, stale]
    by_cases higher : fence.highest < term
    · by_cases zero : sequence = 0 <;>
        simp [TermFence.admitRecord, stale, higher, zero, Nat.le_of_lt higher]
    cases position : fence.position with
    | voided => simp [TermFence.admitRecord, stale, higher, position]
    | expecting expected =>
      cases decision : classifySequence expected (some sequence) <;>
        simp [TermFence.admitRecord, stale, higher, position, decision]

def foldFence {Entry : Type} (fence : TermFence) (records : List (Record Entry)) : TermFence :=
  records.foldl (fun state record => (state.admitRecord record).1) fence

theorem foldFence_highest_mono {Entry : Type} (fence : TermFence) (records : List (Record Entry)) :
    fence.highest ≤ (foldFence fence records).highest := by
  induction records generalizing fence with
  | nil => exact Nat.le_refl _
  | cons record rest ih =>
    exact Nat.le_trans (fence.highest_mono record) (ih (fence.admitRecord record).1)

theorem committedFrom_append {Entry : Type} (fence : TermFence)
    (before after : List (Record Entry)) :
    committedFrom fence (before ++ after) =
      committedFrom fence before ++ committedFrom (foldFence fence before) after := by
  induction before generalizing fence with
  | nil => rfl
  | cons record rest ih =>
    cases admission : fence.admitRecord record
    simp [committedFrom, foldFence, admission, ih]

theorem committed_slot {Entry : Type} (before : List (Record Entry))
    (record : Record Entry) (after : List (Record Entry)) :
    (committed (before ++ record :: after))[before.length]? =
      some (record.project ((foldFence TermFence.initial before).admitRecord record).2) := by
  unfold committed
  rw [committedFrom_append, List.getElem?_append_right]
  · rw [committedFrom_length, Nat.sub_self]
    cases admission : (foldFence TermFence.initial before).admitRecord record
    simp [committedFrom, admission]
  · simpa only [committedFrom_length] using Nat.le_refl before.length

theorem ack_survives_claim {Entry : Type} (fence : TermFence) {term oldTerm sequence : Nat}
    (claim late : Entry) (intervening : List (Record Entry))
    (higher : fence.highest < term) (stale : oldTerm < term) :
    let opened := (fence.admitRecord (.sequenced term 0 claim)).1
    let current := foldFence opened intervening
    (current.admitRecord (.sequenced oldTerm sequence late)).2 = .fenced := by
  dsimp only
  rw [claim_opens_term fence claim higher]
  have highest := foldFence_highest_mono ⟨term, .expecting 1⟩ intervening
  exact congrArg Prod.snd
    (stale_never_committed _ late (Nat.lt_of_lt_of_le stale highest)).1

theorem replay_from_boundary {Entry : Type} (before after : List (Record Entry)) :
    (committed (before ++ after)).drop before.length =
      committedFrom (foldFence TermFence.initial before) after := by
  unfold committed
  rw [committedFrom_append]
  exact List.drop_left' (committedFrom_length _ _)

theorem acknowledged_slot_survives_later_appends {Entry : Type}
    (before after : List (Record Entry)) {index : Nat} {entry : Entry}
    (acknowledged : (committed before)[index]? = some (some entry)) :
    (committed (before ++ after))[index]? = some (some entry) := by
  have within := (List.getElem?_eq_some_iff.mp acknowledged).choose
  unfold committed at *
  rw [committedFrom_append, List.getElem?_append_left within]
  exact acknowledged

theorem kafka_history_is_function {Entry : Type} {first last : List (Record Entry)}
    (same : first = last) : committed first = committed last ∧
      (committed first).length = first.length :=
  ⟨congrArg committed same, committedFrom_length _ _⟩

/-- The appender's read-back identifies its own barrier in an append-only broker history.
    At invocation the acknowledged positions already occur in the opening prefix. -/
structure BarrierReadBack {Entry : Type} (opening returned : List (Record Entry)) where
  intervening : List (Record Entry)
  seenTerm : Nat
  later : List (Record Entry)
  readBack : returned = opening ++ intervening ++ [.barrier seenTerm] ++ later

def BarrierReadBack.position {Entry : Type} {opening returned : List (Record Entry)}
    (barrier : BarrierReadBack opening returned) : Nat :=
  opening.length + barrier.intervening.length + 1

theorem kafka_head_covers_acks {Entry : Type} {opening returned : List (Record Entry)}
    (barrier : BarrierReadBack opening returned) {acknowledged : Nat}
    (priorAck : acknowledged ≤ opening.length) :
    acknowledged < barrier.position ∧ barrier.position ≤ (committed returned).length := by
  change _ ∧ barrier.position ≤ (committedFrom TermFence.initial returned).length
  rw [committedFrom_length]
  have length := congrArg List.length barrier.readBack
  simp only [List.length_append, List.length_cons, List.length_nil] at length
  simp only [BarrierReadBack.position]
  omega

theorem barrier_slot_is_inert {Entry : Type} {opening returned : List (Record Entry)}
    (barrier : BarrierReadBack opening returned) :
    (committed returned)[barrier.position - 1]? = some none := by
  have observed : committed returned =
      committed ((opening ++ barrier.intervening) ++ Record.barrier barrier.seenTerm :: barrier.later) := by
    exact (congrArg committed barrier.readBack).trans (by simp only [List.append_assoc, List.singleton_append])
  rw [observed]
  simpa [BarrierReadBack.position, TermFence.admitRecord, Record.project] using
    committed_slot (opening ++ barrier.intervening) (.barrier barrier.seenTerm) barrier.later

def barrierHead {Entry : Type} {opening returned : List (Record Entry)}
    (barrier : BarrierReadBack opening returned) (floor : Nat)
    (retained : floor ≤ barrier.position) :
    Head (Option Entry) (fun acknowledged => acknowledged ≤ opening.length) where
  view := ⟨(committed returned).take barrier.position, floor, by
    rw [List.length_take, Nat.min_eq_left (kafka_head_covers_acks barrier (Nat.zero_le _)).2]
    exact retained⟩
  covers acknowledged prior := by
    change acknowledged ≤ ((committed returned).take barrier.position).length
    have covers := kafka_head_covers_acks barrier prior
    rw [List.length_take, Nat.min_eq_left covers.2]
    exact Nat.le_of_lt covers.1

def port {Entry : Type} (raw : Port (Record Entry)) : Port (Option Entry) where
  view event :=
    let observed := raw.view event
    ⟨committed observed.history, observed.floor, by
      simpa only [committed, committedFrom_length] using observed.floor_le_head⟩
  grows ordered :=
    let growth := raw.grows ordered
    ⟨committed_prefix_mono growth.1, growth.2⟩

theorem delayed_stale_batch_is_inert :
    committed [Record.sequenced 1 0 (), .sequenced 2 0 (), .sequenced 1 1 ()] =
      [some (), some (), none] := rfl

theorem a_missing_sequence_voids_the_term_until_a_new_claim :
    committed [Record.sequenced 1 0 (), .sequenced 1 2 (), .sequenced 1 1 (),
      .sequenced 2 0 ()] = [some (), none, none, some ()] := rfl

theorem a_barrier_never_consumes_the_writer_sequence :
    committed [Record.sequenced 1 0 (), .barrier 9, .barrier 0, .sequenced 1 1 ()] =
      [some (), none, none, some ()] := rfl

end RTDB.Log.Kafka
