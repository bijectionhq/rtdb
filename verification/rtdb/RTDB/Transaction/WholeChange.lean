/-!
# RTDB.Transaction.WholeChange

What changes a table as a whole (`tx/src/transact/adapter_resolve/whole_change.rs`; the embedded engine marks the same records
in `TableChanges::wholesale`). A definition or a drop reshapes the table that it names. A restore in place can reshape every
table, so it counts for each of them.

* `a_definition_is_no_change_of_another_table` and `a_restore_changes_every_table` are the rule.
* `a_table_without_a_whole_change_keeps_its_shape`: where no record after the basis is a whole change of a table, its shape at
  the end is its shape at the basis.

Premise: the records reshape as `moves` says. In the persisted fold, `Definitions::define` writes the entry of the table that
it is given and `IndexHead::restore_in_place` rewinds them all.
-/

namespace RTDB.Transaction.WholeChange

/-- A change at `at` is one that a guard with the basis `since` has not seen. -/
def counts (at_ since : Nat) : Bool := decide (since < at_)

variable {T D : Type} [DecidableEq T]

inductive Record (T D : Type) where
  | define (table : T) (shape : D)
  | restore
  /-- Rows, counts, bindings and closures. -/
  | other

/-- Whether the record is a change of the whole of `t`. -/
def whole (t : T) : Record T D → Bool
  | .define table _ => decide (table = t)
  | .restore => true
  | .other => false

/-- How a record may change the shapes of the tables. -/
def moves (r : Record T D) (s m : T → D) : Prop :=
  match r with
  | .define t d => m t = d ∧ ∀ u, u ≠ t → m u = s u
  | .restore => True
  | .other => m = s

inductive Runs : List (Nat × Record T D) → (T → D) → (T → D) → Prop
  | nil {s : T → D} : Runs [] s s
  | cons {at_ : Nat} {r : Record T D} {rest : List (Nat × Record T D)} {s m e : T → D}
      (first : moves r s m) (tail : Runs rest m e) : Runs ((at_, r) :: rest) s e

theorem a_definition_is_no_change_of_another_table {t u : T} (other : u ≠ t) (shape : D) :
    whole t (.define u shape) = false := by simp [whole, other]

theorem a_restore_changes_every_table (t : T) : whole t (.restore : Record T D) = true := rfl

theorem moves_other {t : T} {r : Record T D} {s m : T → D} (step : moves r s m) (quiet : whole t r = false) : m t = s t := by
  cases r with
  | define u d =>
    obtain ⟨_, others⟩ := step
    have different : u ≠ t := by simpa [whole] using quiet
    exact others t (fun same => different same.symm)
  | restore => simp [whole] at quiet
  | other => exact congrFun step t

theorem runs_other {t : T} {log : List (Nat × Record T D)} {s e : T → D} (run : Runs log s e) :
    (∀ entry ∈ log, whole t entry.2 = false) → e t = s t := by
  induction run with
  | nil => intro _; rfl
  | cons first tail ih =>
    intro quiet
    exact (ih (fun entry mem => quiet entry (List.mem_cons.mpr (Or.inr mem)))).trans
      (moves_other first (quiet (_, _) (List.mem_cons.mpr (Or.inl rfl))))

/-- **A table keeps its shape** over the records after `since` of which none is a whole change of it. -/
theorem a_table_without_a_whole_change_keeps_its_shape (t : T) (since : Nat) (log : List (Nat × Record T D)) (s e : T → D)
    (run : Runs log s e) (later : ∀ entry ∈ log, counts entry.1 since = true)
    (quiet : ∀ entry ∈ log, ¬ (counts entry.1 since = true ∧ whole t entry.2 = true)) : e t = s t :=
  runs_other run fun entry mem => by
    cases h : whole t entry.2 with
    | false => rfl
    | true => exact absurd ⟨later entry mem, h⟩ (quiet entry mem)

/-- Without the restore, the rule would keep a shape that a restore changed. -/
theorem a_restore_can_reshape_an_unnamed_table :
    Runs [(6, (.restore : Record Nat Nat))] (fun _ => 1) (fun _ => 0) ∧ (fun _ : Nat => 1) 3 ≠ (fun _ : Nat => 0) 3 :=
  ⟨.cons True.intro .nil, by decide⟩

#print axioms a_table_without_a_whole_change_keeps_its_shape

end RTDB.Transaction.WholeChange
