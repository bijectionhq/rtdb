import Std

set_option autoImplicit false

/-!
# RTDB.Erase.DroppedRows

A drop of a table deletes no row. It raises the generation of the table to its own version, and every read hides the rows
below the generation of the definition that it resolves to. A rewrite leaves such rows out for good once no read resolves
to a definition before the drop.

`DbHead::dead_below` gives the bound: the generation of the newest definition set strictly before the compaction horizon,
or no limit where that definition is a drop and the newest of all. `a_dead_row_is_never_shown` and
`a_dropped_table_shows_nothing` say that no read at or after the horizon shows a row that the bound takes, and
`the_bound_rises_with_the_horizon` that a later horizon never makes a bound wrong. A rewrite takes the erases below the
bound too. An erase covers older rows only, so no row that stays loses an erase (`no_kept_row_loses_an_erase`).

`a_bound_of_a_drop_in_the_window_loses_a_readable_row` is why the bound waits: the newest drop alone is not enough.

Premises: the definitions of a table are ordered newest first with generations that never fall, and the horizon is at or
below every read that is still admitted (`RTDB.Repr.Floor`; pins, holds and the writer's restore points are in it, and a
fork or an image names its own files). Verus area `definition_line`
proves the same bound over the function that production calls, for reads by time and by version.
-/

namespace RTDB.Erase.DroppedRows

structure Definition where
  time : Int
  generation : Nat
  dropped : Bool

/-- The first definition of a newest-first history that `p` takes. -/
def newest (p : Definition → Bool) : List Definition → Option Definition
  | [] => none
  | first :: rest => if p first = true then some first else newest p rest

/-- What a read at `t` resolves to. -/
def inForce (history : List Definition) (t : Int) : Option Definition :=
  newest (fun d => decide (d.time ≤ t)) history

/-- What was already in force when the readable history starts. -/
def atHorizon (history : List Definition) (horizon : Int) : Option Definition :=
  newest (fun d => decide (d.time < horizon)) history

/-- A read at `t` may show a row written at `version`. -/
def Shows (history : List Definition) (t : Int) (version : Nat) : Prop :=
  ∃ d, inForce history t = some d ∧ d.dropped = false ∧ d.generation ≤ version

/-- Newest first, and no later definition has a lower generation. -/
def Ordered (history : List Definition) : Prop :=
  history.Pairwise (fun newer older => older.generation ≤ newer.generation)

theorem newest_mem {p : Definition → Bool} {history : List Definition} {d : Definition}
    (found : newest p history = some d) : d ∈ history := by
  induction history with
  | nil => cases found
  | cons first rest ih =>
    simp only [newest] at found
    by_cases taken : p first = true
    · rw [ite_eq_left taken] at found
      cases found
      exact List.mem_cons.mpr (Or.inl rfl)
    · rw [ite_eq_right taken] at found
      exact List.mem_cons_of_mem _ (ih found)

/-- A read at or after the horizon resolves to the definition in force there, or to a newer one. -/
theorem no_read_resolves_below {history : List Definition} (ordered : Ordered history) {horizon t : Int}
    (late : horizon ≤ t) {held seen : Definition} (before : atHorizon history horizon = some held)
    (read : inForce history t = some seen) : held.generation ≤ seen.generation := by
  induction history with
  | nil => cases before
  | cons first rest ih =>
    have parts := List.pairwise_cons.mp ordered
    simp only [atHorizon, newest] at before
    simp only [inForce, newest] at read
    by_cases old : first.time < horizon
    · rw [ite_eq_left (decide_eq_true old)] at before
      rw [ite_eq_left (decide_eq_true (show first.time ≤ t by omega))] at read
      cases before
      cases read
      exact Nat.le_refl _
    · rw [ite_eq_right (by simpa using old)] at before
      by_cases shown : first.time ≤ t
      · rw [ite_eq_left (decide_eq_true shown)] at read
        cases read
        exact parts.1 held (newest_mem before)
      · rw [ite_eq_right (by simpa using shown)] at read
        exact ih parts.2 before read

/-- **A dead row is never shown.** A row below the generation in force at the horizon is in no answer from there on. -/
theorem a_dead_row_is_never_shown {history : List Definition} (ordered : Ordered history) {horizon t : Int}
    (late : horizon ≤ t) {held : Definition} (before : atHorizon history horizon = some held) {version : Nat}
    (dead : version < held.generation) : ¬ Shows history t version := by
  rintro ⟨seen, read, _, live⟩
  have rises := no_read_resolves_below ordered late before read
  omega

/-- **A dropped table shows nothing.** Where the newest definition is a drop before the horizon, no row is in any answer. -/
theorem a_dropped_table_shows_nothing {last : Definition} {rest : List Definition} {horizon t : Int}
    (late : horizon ≤ t) (over : last.time < horizon) (gone : last.dropped = true) (version : Nat) :
    ¬ Shows (last :: rest) t version := by
  rintro ⟨seen, read, live, _⟩
  simp only [inForce, newest] at read
  rw [ite_eq_left (decide_eq_true (show last.time ≤ t by omega))] at read
  cases read
  rw [gone] at live
  cases live

/-- **A later horizon only raises the bound**, so a rewrite that a writer admitted is admitted by each replay of it. -/
theorem the_bound_rises_with_the_horizon {history : List Definition} (ordered : Ordered history) {early later : Int}
    (order : early ≤ later) {first second : Definition} (one : atHorizon history early = some first)
    (other : atHorizon history later = some second) : first.generation ≤ second.generation := by
  induction history with
  | nil => cases one
  | cons top rest ih =>
    have parts := List.pairwise_cons.mp ordered
    simp only [atHorizon, newest] at one other
    by_cases old : top.time < early
    · rw [ite_eq_left (decide_eq_true old)] at one
      rw [ite_eq_left (decide_eq_true (show top.time < later by omega))] at other
      cases one
      cases other
      exact Nat.le_refl _
    · rw [ite_eq_right (by simpa using old)] at one
      by_cases past : top.time < later
      · rw [ite_eq_left (decide_eq_true past)] at other
        cases other
        exact parts.1 first (newest_mem one)
      · rw [ite_eq_right (by simpa using past)] at other
        exact ih parts.2 one other

/-- An erase written at `erase` covers only rows of lower versions, so one below the bound covers no row that stays. -/
theorem no_kept_row_loses_an_erase {bound erase version : Nat} (gone : erase < bound) (stays : bound ≤ version) :
    ¬ version < erase := by omega

/-- A drop at 9 with a horizon of 5: a read at 6 still shows the row of version 3, below the generation of the drop. -/
theorem a_bound_of_a_drop_in_the_window_loses_a_readable_row :
    Shows [⟨9, 7, true⟩, ⟨1, 0, false⟩] 6 3 ∧ 3 < 7 ∧ (5 : Int) ≤ 6 :=
  ⟨⟨⟨1, 0, false⟩, rfl, rfl, Nat.zero_le _⟩, by decide, by decide⟩

#print axioms a_dead_row_is_never_shown
#print axioms a_dropped_table_shows_nothing
#print axioms the_bound_rises_with_the_horizon

end RTDB.Erase.DroppedRows
