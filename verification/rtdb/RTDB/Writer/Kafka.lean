import RTDB.Log.Kafka

namespace RTDB.Writer.Kafka

open RTDB.Log.Kafka

structure Effective (α : Type) where
  term : Nat
  sequence : Nat
  value : α
  deriving Repr, DecidableEq

def tag {α : Type} : Record α → Record (Effective α)
  | .barrier seen => .barrier seen
  | .sequenced term sequence value => .sequenced term sequence ⟨term, sequence, value⟩

def effFrom {α : Type} (fence : TermFence) (raw : List (Record α)) : List (Effective α) :=
  (committedFrom fence (raw.map tag)).filterMap id

def eff {α : Type} (raw : List (Record α)) : List (Effective α) :=
  effFrom .initial raw

theorem eff_prefix_mono {α : Type} {first last : List (Record α)} (extendsRaw : first <+: last) :
    eff first <+: eff last :=
  (committedFrom_prefix_mono TermFence.initial (extendsRaw.map tag)).filterMap id

private theorem apply_keeps_term {α : Type} (fence : TermFence) {term sequence : Nat} (value : α)
    (admission : (fence.admitRecord (.sequenced term sequence value)).2 = .apply) :
    fence.highest ≤ term ∧ (fence.admitRecord (.sequenced term sequence value)).1.highest = term := by
  by_cases stale : staleTerm fence.highest term
  · simp [TermFence.admitRecord, stale] at admission
  have atLeast : fence.highest ≤ term := by
    unfold staleTerm at stale
    omega
  refine ⟨atLeast, ?_⟩
  by_cases higher : fence.highest < term
  · by_cases zero : sequence = 0 <;> simp_all [TermFence.admitRecord]
  have equal : fence.highest = term := by omega
  cases pos : fence.position with
  | voided => simp [TermFence.admitRecord, stale, higher, pos] at admission
  | expecting expected =>
    cases outcome : classifySequence expected (some sequence) <;>
      simp_all [TermFence.admitRecord]

private theorem effFrom_cons {α : Type} (fence next : TermFence)
    (record : Record α) (rest : List (Record α)) (verdict : Verdict)
    (admission : fence.admitRecord (tag record) = (next, verdict)) :
    effFrom fence (record :: rest) = ((tag record).project verdict).toList ++ effFrom next rest := by
  simp only [effFrom, List.map_cons, committedFrom, admission, List.filterMap_cons]
  cases (tag record).project verdict <;> rfl

private theorem eff_bounds_terms {α : Type} (fence : TermFence) (raw : List (Record α))
    (entry : Effective α) (member : entry ∈ effFrom fence raw) : fence.highest ≤ entry.term := by
  induction raw generalizing fence with
  | nil => simp [effFrom, committedFrom] at member
  | cons record rest ih =>
    cases result : fence.admitRecord (tag record) with
    | mk next verdict =>
      have monotone := fence.highest_mono (tag record)
      rw [result] at monotone
      change fence.highest ≤ next.highest at monotone
      rw [effFrom_cons fence next record rest verdict result] at member
      cases record with
      | barrier seen => exact Nat.le_trans monotone (ih next (by simpa [tag, Record.project] using member))
      | sequenced term sequence value =>
        cases verdict <;> simp only [tag, Record.project, Option.toList, List.singleton_append,
          List.nil_append, List.mem_cons] at member
        case apply =>
          rcases member with head | tail
          · subst entry
            exact (apply_keeps_term fence (Effective.mk term sequence value) (by simp [tag] at result; rw [result])).1
          · exact Nat.le_trans monotone (ih next tail)
        all_goals exact Nat.le_trans monotone (ih next member)

theorem eff_epochs_sorted_from {α : Type} (fence : TermFence) (raw : List (Record α)) :
    (effFrom fence raw).Pairwise (fun a b => a.term ≤ b.term) := by
  induction raw generalizing fence with
  | nil => simp [effFrom, committedFrom]
  | cons record rest ih =>
    cases result : fence.admitRecord (tag record) with
    | mk next verdict =>
      rw [effFrom_cons fence next record rest verdict result]
      cases record with
      | barrier seen => simpa [tag, Record.project] using ih next
      | sequenced term sequence value =>
        cases verdict <;> simp only [tag, Record.project, Option.toList, List.nil_append,
          List.singleton_append, List.pairwise_cons]
        case apply =>
          have law := (apply_keeps_term fence (Effective.mk term sequence value) (by simp [tag] at result; rw [result])).2
          change (fence.admitRecord (tag (.sequenced term sequence value))).1.highest = term at law
          rw [result] at law
          change next.highest = term at law
          refine ⟨?_, ih next⟩
          intro entry member
          simpa [law] using eff_bounds_terms next rest entry member
        all_goals exact ih next

theorem eff_epochs_sorted {α : Type} (raw : List (Record α)) :
    (eff raw).Pairwise (fun a b => a.term ≤ b.term) := eff_epochs_sorted_from _ _

theorem epoch_block {α : Type} (raw : List (Record α)) {i j k : Nat}
    (ik : i ≤ j) (jk : j ≤ k) (bound : k < (eff raw).length)
    (same : ((eff raw)[i]'(by omega)).term = ((eff raw)[k]'bound).term) :
    ((eff raw)[j]'(by omega)).term = ((eff raw)[i]'(by omega)).term := by
  have ordered := eff_epochs_sorted raw
  by_cases ij : i = j
  · subst j
    rfl
  by_cases jeq : j = k
  · subst k
    exact same.symm
  have left := List.Pairwise.rel_getElem_of_lt (i := i) (j := j) (by omega) (by omega) ordered (by omega)
  have right := List.Pairwise.rel_getElem_of_lt (i := j) (j := k) (by omega) bound ordered (by omega)
  exact Nat.le_antisymm (same ▸ right) left

def expectedFor (fence : TermFence) (term : Nat) : Option Nat :=
  if fence.highest < term then some 0
  else if term < fence.highest then none
  else match fence.position with
    | .expecting n => some n
    | .voided => none

private theorem expected_term_step {α : Type} (fence : TermFence) (record : Record α) (term : Nat) :
    let (next, verdict) := fence.admitRecord (tag record)
    match ((tag record).project verdict).filter (fun entry => entry.term == term) with
    | none => expectedFor next term = none ∨ expectedFor next term = expectedFor fence term
    | some row => expectedFor fence term = some row.sequence ∧
        expectedFor next term = some (row.sequence + 1) := by
  cases record with
  | barrier => simp [tag, TermFence.admitRecord, Record.project]
  | sequenced observed sequence value =>
    rcases fence with ⟨highest, position⟩
    rcases Nat.lt_trichotomy observed highest with stale | same | higher
    · simp [tag, TermFence.admitRecord, staleTerm, stale, Record.project]
    · subst highest
      cases position with
      | voided => simp [tag, TermFence.admitRecord, staleTerm, Record.project]
      | expecting expected =>
        by_cases hit : sequence = expected
        · subst sequence
          rcases Nat.lt_trichotomy term observed with lt | eq | gt
          · simp [tag, TermFence.admitRecord, staleTerm, classifySequence, Record.project, Option.filter,
              expectedFor, lt, Nat.not_lt_of_ge (Nat.le_of_lt lt), Ne.symm (Nat.ne_of_lt lt)]
          · subst term
            simp [tag, TermFence.admitRecord, staleTerm, classifySequence, Record.project, Option.filter, expectedFor]
          · simp [tag, TermFence.admitRecord, staleTerm, classifySequence, Record.project, Option.filter,
              expectedFor, gt, Nat.ne_of_lt gt]
        · by_cases gap : expected < sequence
          · by_cases later : observed < term
            · simp [tag, TermFence.admitRecord, staleTerm, classifySequence, hit, gap, Record.project, expectedFor, later]
            · simp [tag, TermFence.admitRecord, staleTerm, classifySequence, hit, gap, Record.project, expectedFor, later]
          · simp [tag, TermFence.admitRecord, staleTerm, classifySequence, hit, gap, Record.project]
    · have notStale : ¬ observed < highest := Nat.not_lt_of_ge (Nat.le_of_lt higher)
      by_cases zero : sequence = 0
      · subst sequence
        rcases Nat.lt_trichotomy term observed with lt | eq | gt
        · simp [tag, TermFence.admitRecord, staleTerm, notStale, higher, Record.project, Option.filter,
            expectedFor, lt, Nat.not_lt_of_ge (Nat.le_of_lt lt), Ne.symm (Nat.ne_of_lt lt)]
        · subst term
          simp [tag, TermFence.admitRecord, staleTerm, notStale, higher, Record.project, Option.filter, expectedFor]
        · simp [tag, TermFence.admitRecord, staleTerm, notStale, higher, Record.project, Option.filter,
            expectedFor, gt, Nat.ne_of_lt gt, Nat.lt_trans higher gt]
      · rcases Nat.lt_trichotomy term observed with lt | eq | gt
        · simp [tag, TermFence.admitRecord, staleTerm, notStale, higher, zero, Record.project, expectedFor,
            lt, Nat.not_lt_of_ge (Nat.le_of_lt lt)]
        · subst term
          simp [tag, TermFence.admitRecord, staleTerm, notStale, higher, zero, Record.project, expectedFor]
        · simp [tag, TermFence.admitRecord, staleTerm, notStale, higher, zero, Record.project, expectedFor,
            gt, Nat.lt_trans higher gt]

def sequences {α : Type} (term : Nat) (rows : List (Effective α)) : List Nat :=
  rows.filterMap fun row => if row.term = term then some row.sequence else none

private theorem term_sequence_range {α : Type} (fence : TermFence) (raw : List (Record α)) (term : Nat) :
    let seqs := sequences term (effFrom fence raw)
    match expectedFor fence term with
    | none => seqs = []
    | some start => seqs = List.range' start seqs.length := by
  induction raw generalizing fence with
  | nil => cases expectedFor fence term <;> simp [sequences, effFrom, committedFrom]
  | cons record tail ih =>
    cases admission : fence.admitRecord (tag record) with
    | mk next verdict =>
      have law := expected_term_step fence record term
      rw [admission] at law
      dsimp only at law
      rw [effFrom_cons fence next record tail verdict admission]
      have splitSequence : sequences term (((tag record).project verdict).toList ++ effFrom next tail) =
          sequences term ((tag record).project verdict).toList ++ sequences term (effFrom next tail) :=
        List.filterMap_append
      rw [splitSequence]
      cases item : ((tag record).project verdict).filter (fun row => row.term == term) with
      | none =>
        have empty : sequences term ((tag record).project verdict).toList = [] := by
          cases projected : (tag record).project verdict with
          | none => rfl
          | some row => simp_all [sequences, Option.filter]
        rw [empty, List.nil_append]
        rw [item] at law
        rcases law with closed | same
        · have rest := ih next
          rw [closed] at rest
          simp only [rest]
          cases expectedFor fence term <;> simp
        · have rest := ih next
          rw [same] at rest
          exact rest
      | some row =>
        have front : sequences term ((tag record).project verdict).toList = [row.sequence] := by
          cases projected : (tag record).project verdict with
          | none => simp [projected] at item
          | some r =>
            simp [projected, Option.filter] at item
            obtain ⟨sameTerm, sameRow⟩ := item
            subst r
            simp [sequences, sameTerm]
        rw [front]
        rw [item] at law
        rw [law.1]
        have remaining := ih next
        rw [law.2] at remaining
        simp only [List.singleton_append, List.length_cons, List.range'_succ]
        exact congrArg (List.cons row.sequence) remaining

theorem tenure_contiguous_gapfree {α : Type} (raw : List (Record α)) (term : Nat) :
    let seqs := sequences term (eff raw)
    seqs = List.range' 0 seqs.length := by
  by_cases positive : 0 < term
  · simpa [eff, expectedFor, TermFence.initial, positive] using
      term_sequence_range TermFence.initial raw term
  · have zero : term = 0 := by omega
    subst term
    have noSteps := term_sequence_range TermFence.initial raw 0
    change sequences 0 (eff raw) = [] at noSteps
    simp [noSteps]

theorem displaced_never_effective {α : Type} (fence : TermFence) {term sequence : Nat}
    (entry : α) (stale : term < fence.highest) :
    (fence.admitRecord (.sequenced term sequence entry)).2 = .fenced :=
  congrArg Prod.snd (stale_never_committed fence entry stale).1

theorem duplicate_sequence_is_inert {α : Type} {term expected observed : Nat}
    (entry : α) (duplicate : observed < expected) :
    (TermFence.mk term (.expecting expected)).admitRecord (.sequenced term observed entry) =
      (⟨term, .expecting expected⟩, .discarded) := by
  simp [TermFence.admitRecord, staleTerm, classifySequence,
    Nat.ne_of_lt duplicate, Nat.not_lt_of_ge (Nat.le_of_lt duplicate)]

theorem claim_confers_iff {α : Type} (fence : TermFence) (term : Nat) (entry : α) :
    ((fence.admitRecord (.sequenced term 0 entry)).2 = .apply ∧
      fence.highest < (fence.admitRecord (.sequenced term 0 entry)).1.highest) ↔ fence.highest < term := by
  constructor
  · intro h
    have same := (apply_keeps_term fence entry h.1).2
    exact same ▸ h.2
  · intro higher
    simp [claim_opens_term fence entry higher, higher]

theorem claim_covers_earlier_term {α : Type} (before intervening : List (Record α))
    {epoch earlier sequence : Nat} (opening late : α)
    (fresh : (foldFence .initial before).highest < epoch) (older : earlier < epoch) :
    ((foldFence ⟨epoch, .expecting 1⟩ intervening).admitRecord (.sequenced earlier sequence late)).2 = .fenced := by
  have covered := ack_survives_claim (sequence := sequence) (foldFence .initial before)
    opening late intervening fresh older
  simpa [claim_opens_term (foldFence .initial before) opening fresh] using covered

theorem definite_fence {α : Type} (fence : TermFence) (record : Record α)
    (fenced : (fence.admitRecord record).2 = .fenced) : record.project (fence.admitRecord record).2 = none := by
  rw [fenced]
  cases record <;> rfl

theorem same_epoch_cannot_open_twice {α : Type} (fence : TermFence)
    (between : List (Record α)) (first second : α) {epoch : Nat} (fresh : fence.highest < epoch) :
    let opened := (fence.admitRecord (.sequenced epoch 0 first)).1
    let beforeSecond := foldFence opened between
    ¬ ((beforeSecond.admitRecord (.sequenced epoch 0 second)).2 = .apply ∧
      beforeSecond.highest < (beforeSecond.admitRecord (.sequenced epoch 0 second)).1.highest) := by
  dsimp only
  rw [claim_opens_term fence first fresh]
  intro duplicate
  have lower := foldFence_highest_mono (⟨epoch, .expecting 1⟩ : TermFence) between
  exact Nat.not_lt_of_ge lower ((claim_confers_iff _ epoch second).mp duplicate)

theorem voided_term_cannot_claim_a_second_time :
    committed [Record.sequenced 4 1 (), .sequenced 4 0 ()] = [none, none] := rfl

end RTDB.Writer.Kafka
