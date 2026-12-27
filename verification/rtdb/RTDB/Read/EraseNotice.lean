import Std

set_option autoImplicit false

/-!
# RTDB.Read.EraseNotice

What a change feed owes a reader when an erase removes a row.

A reader who could have received the row must stop holding it: the feed shows
the erase, or ends as it does for an expired history (`a_holder_is_told`). A
reader who never could read it must not learn that it existed: the feed goes on
(`a_stranger_learns_nothing`).

The erase leaves no image to judge the row by. What is left is the set of labels
the batch names. The first half needs that set to cover the label of every slice
the erase removed. `rtdb_tx::transact::ended_labels` discharges it for the hosted
store and `ErasedAddresses::labels` for the embedded one. The set covers the
whole batch, so a reader of another row's label in the same batch is ended too:
the second half is about a reader of none of the named labels.

The same cover makes one projected position name one snapshot
(`one_position_one_snapshot`). A label-scoped reader counts only the batches that
name a label it reads. If a batch named only the labels it wrote, a delete would
take a row away without a new position (`a_delete_that_names_no_label_splits_a_position`).

`mayReach` is for an erase that hides rows before a record names them. The feed tells the table alone at the version that
hides them, and passes a table only where no row of it can be among them (`a_passed_table_lost_no_row`).

`shows`, `mayHold` and `mayReach` are those of `rtdb_typed_model::changes::erase_notice`, linked by
the area `erase_notice`; the Rust contract states `notice` over them.
-/

namespace RTDB.Read.EraseNotice

inductive Notice where
  /-- The feed delivers the erase. -/
  | shown
  /-- The feed goes on and says nothing. -/
  | passed
  /-- The feed ends with the answer of an expired history. -/
  | ended
  deriving DecidableEq

/-- The feed can show the reader the erase. -/
def shows (reads named : Bool) : Bool := reads && named

/-- The reader may hold a slice that the erase removed. -/
def mayHold (reads mayRead startsEmpty : Bool) : Bool := (reads || mayRead) && !startsEmpty

/-- An erase that left its rows to later records can have taken a row of the table: they have not `resolved` it, or one of them
`names` a row of the table. -/
def mayReach (resolved names : Bool) : Bool := !resolved || names

def notice (reads mayRead startsEmpty named : Bool) : Notice :=
  if shows reads named then .shown
  else if mayHold reads mayRead startsEmpty then .ended
  else .passed

variable {L V Row : Type}

/-- **A table that is not told of such an erase lost no row to it**, where a resolved erase has named each row that it took. -/
theorem a_passed_table_lost_no_row {resolved names : Bool} {took : Prop} (whole : resolved = true → took → names = true)
    (passed : mayReach resolved names = false) : ¬ took := by
  intro lost
  cases resolved with
  | false => exact absurd passed (by simp [mayReach])
  | true =>
    have named := whole rfl lost
    rw [named] at passed
    exact absurd passed (by decide)

/-- **First half.** A reader of the label of a removed slice is shown the erase or
ended. `covers` is what the batch owes, and `answer` what a store owes when it
says that the reader reads no named label. -/
theorem a_holder_is_told (scope : L → Bool) (removed names : L → Prop) (mayRead reads named : Bool)
    (covers : ∀ l, removed l → names l) (answer : mayRead = false → ∀ l, names l → scope l = false)
    (holds : ∃ l, removed l ∧ scope l = true) : notice reads mayRead false named ≠ .passed := by
  obtain ⟨l, gone, read⟩ := holds
  cases mayRead with
  | false =>
    have := answer rfl l (covers l gone)
    rw [read] at this
    exact absurd this (by decide)
  | true => cases reads <;> cases named <;> decide

/-- **Second half.** A reader of no named label is told nothing. -/
theorem a_stranger_learns_nothing (scope : L → Bool) (names : L → Prop) (mayRead startsEmpty named : Bool)
    (answer : mayRead = true → ∃ l, names l ∧ scope l = true) (stranger : ∀ l, names l → scope l = false) :
    notice false mayRead startsEmpty named = .passed := by
  cases mayRead with
  | false => cases startsEmpty <;> cases named <;> decide
  | true =>
    obtain ⟨l, named', read⟩ := answer rfl
    rw [stranger l named'] at read
    exact absurd read (by decide)

/-- What a scope reads of one row: its value, where its label is in the scope. -/
def seen (scope : L → Bool) : Option (L × V) → Option V
  | none => none
  | some row => if scope row.1 then some row.2 else none

/-- The batch names the label of each row it takes away and of each row it writes. -/
def Covers (names : L → Prop) (before after : Row → Option (L × V)) : Prop :=
  ∀ r, before r ≠ after r →
    (∀ row, before r = some row → names row.1) ∧ (∀ row, after r = some row → names row.1)

/-- A history as one scope counts it: a batch that names no label of the scope keeps the position. -/
inductive Counted (scope : L → Bool) (first : Row → Option (L × V)) (start : Nat) :
    (Row → Option (L × V)) → Nat → Prop
  | opened : Counted scope first start first start
  | skipped {before after : Row → Option (L × V)} {at_ : Nat} (names : L → Prop) :
      Counted scope first start before at_ → Covers names before after →
      (∀ l, names l → scope l = false) → Counted scope first start after at_
  | counted {before after : Row → Option (L × V)} {at_ : Nat} :
      Counted scope first start before at_ → Counted scope first start after (at_ + 1)

theorem position_ascends {scope : L → Bool} {first last : Row → Option (L × V)} {start stop : Nat}
    (run : Counted scope first start last stop) : start ≤ stop := by
  induction run with
  | opened => exact Nat.le_refl _
  | skipped _ _ _ _ ih => exact ih
  | counted _ ih => exact Nat.le_succ_of_le ih

theorem unnamed_row_unseen (scope : L → Bool) (names : L → Prop) (unread : ∀ l, names l → scope l = false)
    (row : Option (L × V)) (named : ∀ held, row = some held → names held.1) : seen scope row = none := by
  cases row with
  | none => rfl
  | some held => simp [seen, unread held.1 (named held rfl)]

/-- **One position, one snapshot.** Two cuts with one projected position show the scope the same rows. -/
theorem one_position_one_snapshot {scope : L → Bool} {first last : Row → Option (L × V)} {start stop : Nat}
    (run : Counted scope first start last stop) (same : stop = start) :
    ∀ r, seen scope (last r) = seen scope (first r) := by
  induction run with
  | opened => intro r; rfl
  | @skipped before after _ names _ covers unread ih =>
    intro r
    rw [← ih same r]
    by_cases kept : before r = after r
    · rw [kept]
    · obtain ⟨taken, written⟩ := covers r kept
      rw [unnamed_row_unseen scope names unread _ taken, unnamed_row_unseen scope names unread _ written]
  | counted run _ =>
    have := position_ascends run
    omega

/-- The labels of written rows alone do not cover a delete: it writes none, so every scope skips it, and the row it
took away was seen. -/
theorem a_delete_that_names_no_label_splits_a_position :
    seen (fun _ : Unit => true) (some ((), 0)) ≠ seen (fun _ : Unit => true) (none : Option (Unit × Nat)) := by
  decide

#print axioms a_passed_table_lost_no_row
#print axioms a_holder_is_told
#print axioms a_stranger_learns_nothing
#print axioms one_position_one_snapshot

end RTDB.Read.EraseNotice
