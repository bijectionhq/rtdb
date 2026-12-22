import RTDB.Transaction.UnchangedAnswer

set_option autoImplicit false

/-!
# RTDB.Transaction.GuardAnswers

What each guard of an admitted commit says. A commit is admitted only when no guard finds a conflict (Verus
`an_admitted_batch_left_no_guard_in_conflict`), and then:

* `unchanged`: the predicate selects at the commit what it selected at the read
  (`an_admitted_unchanged_guard_keeps_its_answer`).
* `absent`: the predicate selects no row at the commit (`an_absent_guard_finds_none`). It names no read.
* `witnessed`: the answer of the read stands, as it was asked (`a_witnessed_guard_keeps_its_answer`). A read at an
  instant `t` keeps its answer at `t`. If the caller needs the present of the commit, it adds an `unchanged` guard over a
  present selection, as Bijection does for each read that moves with time (`ReadFootprint::moves`).
* `answer`: the recorded answer is the answer at the commit, whether or not a row under it changed
  (`an_answer_guard_keeps_its_answer`).
* `global`: the record has the value it had at the read, and no version between the two wrote it
  (`a_global_guard_keeps_its_value`, `a_global_guard_saw_no_change`).

A place set that a registry selects is resolved once, at the guard's basis, over a fixed valid window. A registry with
valid time can select other places at the commit without a write, and no guard judges that. The definition of such a
registry has no row expiry (`membership_columns`), and Bijection's registries have no valid time.

Rust: `rtdb_typed::judge::guard_conflict`, `rtdb_tx` `adapter_resolve::{witness, predecessor}` and
`DbHead::global_generation_at`. Positions are versions.
-/

namespace RTDB.Transaction.GuardAnswers

open UnchangedAnswer

/-! ## `unchanged` -/

section Rows

variable {R : Type}

/-- What each input of the judge says when it reports nothing (Verus
`an_unchanged_guard_without_conflict_saw_no_change`). A change of the whole table or an erase after the basis would
leave images out, so the images are whole only without one. -/
structure Asked (before after changed : R → Prop) (holds dead : Int → R → Prop) (read commit : Int) (since : Nat)
    (wholesale redacted image : Option Nat) (expired moved : Bool) : Prop where
  whole : NoneAfter wholesale since → NoneAfter redacted since → OnlyImagesMoved before after changed
  images : image = none → ∀ row, changed row → ¬ holds read row ∧ ¬ holds commit row
  expiry : expired = false → ∀ row, before row → holds read row → ¬ dead read row → ¬ dead commit row
  moves : moved = false → ∀ row, after row → ¬ dead commit row → (holds read row ↔ holds commit row)

theorem an_admitted_unchanged_guard_keeps_its_answer {before after changed : R → Prop} {holds dead : Int → R → Prop}
    {read commit : Int} {since : Nat} {registry wholesale redacted image : Option Nat} {expired moved : Bool}
    (asked : Asked before after changed holds dead read commit since wholesale redacted image expired moved)
    (nothing : SawNothing registry wholesale redacted image expired moved since)
    (expiry : ∀ row, dead read row → dead commit row) (row : R) :
    answer before holds dead read row ↔ answer after holds dead commit row := by
  obtain ⟨_, noImage, noWhole, noErase, noExpiry, noMove⟩ := nothing
  have only := asked.whole noWhole noErase
  exact an_unchanged_guard_keeps_its_answer
    ⟨only.1, only.2, asked.images noImage, asked.expiry noExpiry, asked.moves noMove⟩ expiry row

/-! ## `absent` -/

/-- `candidates` are the versions the predecessor sought for the predicate (`Predecessor::visible`). It must hold every
stored version the predicate can select (Verus `change_reach` and `primary_walk` for the ranges it seeks). -/
theorem an_absent_guard_finds_none {stored : R → Prop} {holds dead : Int → R → Prop} {commit : Int}
    {candidates : List R} (sought : ∀ row, stored row → holds commit row → row ∈ candidates)
    (none_ : ∀ row, row ∈ candidates → ¬ (¬ dead commit row ∧ holds commit row)) (row : R) :
    ¬ answer stored holds dead commit row := fun ⟨shown, selected, live⟩ =>
  none_ row (sought row shown selected) ⟨live, selected⟩

/-- Control: a seek that misses a row admits a guard on its absence. -/
theorem a_missed_row_passes_as_absent :
    (∀ row, row ∈ ([] : List Nat) → ¬ (¬ False ∧ row = 1)) ∧
      answer (fun row : Nat => row = 1) (fun _ row => row = 1) (fun _ _ => False) 0 1 :=
  ⟨fun _ member => absurd member List.not_mem_nil, rfl, rfl, id⟩

end Rows

/-! ## `witnessed` -/

section Witnessed

variable {E A : Type}

/-- One commit over the index entries: those it ends and those it adds. -/
structure Commit (E : Type) where
  ends : E → Prop
  adds : E → Prop

def Commit.step (commit : Commit E) (held : E → Prop) : E → Prop := fun e => (held e ∧ ¬ commit.ends e) ∨ commit.adds e

def replay : List (Commit E) → (E → Prop) → E → Prop
  | [], held => held
  | commit :: rest, held => replay rest (commit.step held)

/-- A commit that the matcher passes leaves each entry of the footprint as it was. It may end one and add it again. -/
def Passed (inside : E → Prop) (commit : Commit E) : Prop := ∀ held e, inside e → (commit.step held e ↔ held e)

theorem passed_commits_leave_the_footprint {inside : E → Prop} : ∀ (commits : List (Commit E)) (held : E → Prop),
    (∀ commit, commit ∈ commits → Passed inside commit) → ∀ e, inside e → (replay commits held e ↔ held e)
  | [], _, _, _, _ => Iff.rfl
  | commit :: rest, held, passed, e, within =>
    (passed_commits_leave_the_footprint rest (commit.step held)
      (fun other member => passed other (List.mem_cons_of_mem _ member)) e within).trans
      (passed commit List.mem_cons_self held e within)

/-- The answer of the read stands. `read` answers from the live entries of the footprint alone (`determined`), which
`RTDB.Query.RangeObservation` states for an ordered page. `lasting` is the expiry the witness carries: no entry it
answered from has expired by the commit. -/
theorem a_witnessed_guard_keeps_its_answer {inside dead : E → Prop} {deadThen : E → Prop} {read : (E → Prop) → A}
    {commits : List (Commit E)} {held : E → Prop}
    (determined : ∀ s s' : E → Prop, (∀ e, inside e → (s e ↔ s' e)) → read s = read s')
    (passed : ∀ commit, commit ∈ commits → Passed inside commit)
    (lasting : ∀ e, inside e → held e → ¬ dead e → ¬ deadThen e) (expiry : ∀ e, dead e → deadThen e) :
    read (fun e => replay commits held e ∧ ¬ deadThen e) = read (fun e => held e ∧ ¬ dead e) := by
  refine determined _ _ fun e within => ?_
  have same := passed_commits_leave_the_footprint commits held passed e within
  constructor
  · intro ⟨stands, live⟩
    exact ⟨same.mp stands, fun gone => live (expiry e gone)⟩
  · intro ⟨stood, live⟩
    exact ⟨same.mpr stood, lasting e within stood live⟩

end Witnessed

/-! ## `answer` -/

/-- The guard passes when its witness stands, or when the query answers the recorded digest again at the commit. -/
theorem an_answer_guard_keeps_its_answer {A D : Type} {digest : A → D} {recorded now : A}
    (distinct : digest now = digest recorded → now = recorded)
    (passed : now = recorded ∨ digest now = digest recorded) : now = recorded :=
  passed.elim id distinct

/-! ## `global` -/

/-- The version that wrote a record last, at a cut. `history` holds the versions that wrote it. -/
def generation (history : List Nat) (cut : Nat) : Option Nat := (history.filter fun v => decide (v ≤ cut)).getLast?

theorem last_is_greatest : ∀ (l : List Nat) (g : Nat), l.Pairwise (· < ·) → l.getLast? = some g → ∀ v, v ∈ l → v ≤ g
  | [], _, _, found, _, _ => by simp at found
  | [a], g, _, found, v, member => by
    have last : a = g := by simpa using found
    have own : v = a := by simpa using member
    omega
  | a :: b :: rest, g, rising, found, v, member => by
    obtain ⟨first, later⟩ := List.pairwise_cons.mp rising
    have tail : (b :: rest).getLast? = some g := by simpa [List.getLast?_cons_cons] using found
    rcases List.mem_cons.mp member with own | inside
    · have next := first b List.mem_cons_self
      have bound := last_is_greatest (b :: rest) g later tail b List.mem_cons_self
      omega
    · exact last_is_greatest (b :: rest) g later tail v inside

/-- No version after the read and through the predecessor wrote the record. -/
theorem a_global_guard_saw_no_change {history : List Nat} {read predecessor g : Nat} (rising : history.Pairwise (· < ·))
    (seen : g ≤ read) (same : generation history predecessor = some g) (v : Nat) (wrote : v ∈ history)
    (later : read < v) : ¬ v ≤ predecessor := by
  intro through
  have bound := last_is_greatest _ g (rising.filter _) same v (List.mem_filter.mpr ⟨wrote, decide_eq_true through⟩)
  omega

/-- The value is that of the read. A restore between the two may have undone a write and brought the generation back.
Versions are never used twice, so the value came back with it: `value` is one function for both histories. -/
theorem a_global_guard_keeps_its_value {V : Type} {before after : List Nat} {read predecessor g : Nat} (value : Nat → V)
    (saw : generation before read = some g) (same : generation after predecessor = some g) :
    (generation after predecessor).map value = (generation before read).map value := by rw [saw, same]

#print axioms an_admitted_unchanged_guard_keeps_its_answer
#print axioms an_absent_guard_finds_none
#print axioms a_witnessed_guard_keeps_its_answer
#print axioms a_global_guard_saw_no_change

end RTDB.Transaction.GuardAnswers
