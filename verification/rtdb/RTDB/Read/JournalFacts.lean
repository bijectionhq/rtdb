import RTDB.Read.LiveFold

set_option autoImplicit false

/-!
# RTDB.Read.JournalFacts

Two facts that a client's proof reads off the journal.

**System time does not go back.** `Grown` is a journal to which writers append one slot at a time. Each decision is at or
after the newest decision that the journal holds then. The rule names no writer, so a replacement and a recovery change
nothing: a new writer appends to the same journal. `Grown.holds` gives the order of any two decisions, and
`Grown.no_later_than` is the form of a reader: at a time at or after the newest decision, no earlier slot is later.

Verus `candidate_position` checks the rule for every decision before it is sealed, against the last decision in flight or
the head's own cut. Verus `RecordOrder::check` checks it again in each replay. Verus `appends_in_time`,
`applies_in_time` and `a_recovered_log_rises` in the area `decided_once` show that the head of a writer, also of a new
one, has the time of the newest decision of its log.

**A slot holds the rows of its commit, each at its key.** `written record k` is what a record writes at `k`: a value, its
removal, or nothing. `a_slot_holds_the_rows_of_its_commit` carries it over the encoding of the record, whose one premise
is that the sealed record opens as what was sealed. `a_read_shows_the_last_write` says that a read of a key shows the last
slot that wrote it, which is the fold that a client's proof uses.

What the program owes for the second part:

* `opens`: `ResolvedTransact::check_opens` asks it of every decision before it is sealed, and the area `record_nesting`
  covers the depth of its values.
* A key here is the address of a row, the table and the digest of its id. That two ids have two addresses is collision
  freedom of the lineage's keyed digest.
* `rows` is `stage_record`, which the author and every replay call with the same record. That it writes exactly one row for
  each row effect, besides the rows of RTDB's own tables, rests on reading `stage_over`.
-/

namespace RTDB.Read.JournalFacts

open RTDB.Read.KeyLog RTDB.Read.LiveFold RTDB.Read.VisibleWindow

/-! ## System time -/

section Clock

variable {A : Type}

/-- The time of the newest decision of a journal. `start` is the time that a birth brought from its source. -/
def newest (time : A → Option Int) (start : Option Int) (journal : List A) : Option Int :=
  journal.foldl (fun held slot => (time slot).or held) start

theorem newest_snoc (time : A → Option Int) (start : Option Int) (journal : List A) (slot : A) :
    newest time start (journal ++ [slot]) = (time slot).or (newest time start journal) := by
  simp [newest, List.foldl_append]

/-- A journal that any number of writers appended to. A control frame has no time. -/
inductive Grown (time : A → Option Int) (start : Option Int) : List A → Prop
  | birth : Grown time start []
  | append {journal : List A} {slot : A} (grown : Grown time start journal)
      (follows : ∀ now, time slot = some now → ∀ last, newest time start journal = some last → last ≤ now) :
      Grown time start (journal ++ [slot])

theorem Grown.holds {time : A → Option Int} {start : Option Int} {journal : List A}
    (grown : Grown time start journal) :
    (∀ slot, slot ∈ journal → ∀ at_, time slot = some at_ →
      ∃ last, newest time start journal = some last ∧ at_ ≤ last) ∧
    journal.Pairwise fun a b => ∀ s t, time a = some s → time b = some t → s ≤ t := by
  induction grown with
  | birth => exact ⟨fun _ member => absurd member List.not_mem_nil, List.Pairwise.nil⟩
  | @append journal slot _ follows ih =>
    obtain ⟨below, rises⟩ := ih
    have step : ∀ s, s ∈ journal → ∀ a, time s = some a → ∀ t, time slot = some t → a ≤ t := by
      intro s member a dated t now
      obtain ⟨last, held, le⟩ := below s member a dated
      exact Int.le_trans le (follows t now last held)
    constructor
    · intro s member a dated
      rw [newest_snoc]
      rcases List.mem_append.mp member with older | own
      · cases now : time slot with
        | none =>
          obtain ⟨last, held, le⟩ := below s older a dated
          exact ⟨last, by simpa using held, le⟩
        | some t => exact ⟨t, rfl, step s older a dated t now⟩
      · have same : s = slot := List.mem_singleton.mp own
        rw [same] at dated
        exact ⟨a, by simp [dated], Int.le_refl a⟩
    · refine List.pairwise_append.mpr ⟨rises, List.pairwise_singleton _ _, ?_⟩
      intro a older b own s t first second
      rw [List.mem_singleton.mp own] at second
      exact step a older s first t second

/-- **No slot is later than a time at or after the newest decision.** -/
theorem Grown.no_later_than {time : A → Option Int} {start : Option Int} {journal : List A}
    (grown : Grown time start journal) {now : Int}
    (seen : ∀ last, newest time start journal = some last → last ≤ now) :
    ∀ slot, slot ∈ journal → ∀ at_, time slot = some at_ → at_ ≤ now := by
  intro slot member at_ dated
  obtain ⟨last, held, le⟩ := grown.holds.1 slot member at_ dated
  exact Int.le_trans le (seen last held)

/-- Control: a writer that skips the check makes a journal whose time goes back. -/
theorem an_unchecked_append_goes_back : ¬ Grown (fun at_ : Int => some at_) none [5, 3] := by
  intro grown
  have backwards : (5 : Int) ≤ 3 :=
    (List.pairwise_cons.mp grown.holds.2).1 3 List.mem_cons_self 5 3 rfl rfl
  exact absurd backwards (by decide)

end Clock

/-! ## The rows of a slot -/

section Rows

variable {K V : Type}

/-- What a version shows: its value, or that the row is gone. -/
def image (version : Version V) : Option V := if version.erases then none else some version.value

/-- What a record writes at `k`. Of two writes of one key the later one counts. -/
def written [DecidableEq K] (record : List (Write K V)) (k : K) : Option (Option V) :=
  ((record.filter fun write => decide (write.key = k)).getLast?).map
    fun write => if write.erases then none else some write.value

/-- A record writes nothing at a key that none of its rows has. -/
theorem written_nothing [DecidableEq K] (record : List (Write K V)) (k : K) :
    written record k = none ↔ ∀ write, write ∈ record → write.key ≠ k := by
  simp [written, List.getLast?_eq_none_iff, List.filter_eq_nil_iff]

theorem recorded [DecidableEq K] (record : List (Write K V)) (n : Nat) (k : K) :
    ((recordLog n record k).head?).map image = written record k := by
  unfold recordLog written
  rw [List.head?_reverse, List.getLast?_map, Option.map_map]
  rfl

/-- The last record that wrote `k` decides what `k` shows. -/
def latest [DecidableEq K] : List (List (Write K V)) → K → Option (Option V)
  | [], _ => none
  | record :: rest, k => (latest rest k).or (written record k)

/-- `latest` is the fold over the journal that a client writes. -/
theorem latest_is_the_fold [DecidableEq K] (k : K) : ∀ (journal : List (List (Write K V))) (start : Option (Option V)),
    journal.foldl (fun held record => (written record k).or held) start = (latest journal k).or start
  | [], _ => rfl
  | record :: rest, start => by
    show rest.foldl (fun held record => (written record k).or held) ((written record k).or start) = _
    rw [latest_is_the_fold k rest, latest, Option.or_assoc]

theorem newest_row_is_the_last_write [DecidableEq K] (k : K) : ∀ (journal : List (List (Write K V))) (n : Nat),
    ((keyLog n journal k).head?).map image = latest journal k
  | [], _ => rfl
  | record :: rest, n => by
    rw [keyLog_cons, List.head?_append, latest, ← newest_row_is_the_last_write k rest (n + 1),
      ← recorded record (n + 1) k]
    cases (keyLog (n + 1) rest k).head? <;> rfl

/-- **A read of a key shows the last slot that wrote it.** -/
theorem a_read_shows_the_last_write [DecidableEq K] (k : K) (segments : List (List (List (Write K V)))) (n : Nat) :
    ((live k n segments).head?).map image = latest segments.flatten k := by
  rw [segments_are_the_log, newest_row_is_the_last_write]

/-- What a slot writes at `k`, by opening it. A slot that does not open writes nothing. -/
def slotWrites [DecidableEq K] {Slot Commit : Type} (opened : Slot → Option Commit)
    (rows : Commit → List (Write K V)) (slot : Slot) (k : K) : Option (Option V) :=
  (opened slot).bind fun commit => written (rows commit) k

/-- **A slot holds exactly the rows of its commit, each at its key.** -/
theorem a_slot_holds_the_rows_of_its_commit [DecidableEq K] {Slot Commit : Type} {opened : Slot → Option Commit}
    {rows : Commit → List (Write K V)} {slot : Slot} {commit : Commit} (opens : opened slot = some commit) (k : K) :
    slotWrites opened rows slot k = written (rows commit) k := by
  simp [slotWrites, opens]

/-- Control: a delete after a put of the same key leaves the row gone. -/
theorem the_last_write_of_a_record_counts :
    written [(⟨(), 0, 1, false, 7⟩ : Write Unit Nat), ⟨(), 0, 1, true, 0⟩] () = some none := by decide

end Rows

#print axioms Grown.holds
#print axioms Grown.no_later_than
#print axioms written_nothing
#print axioms latest_is_the_fold
#print axioms a_read_shows_the_last_write
#print axioms a_slot_holds_the_rows_of_its_commit

end RTDB.Read.JournalFacts
