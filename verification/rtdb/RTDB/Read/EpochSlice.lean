import RTDB.Read.EpochView

set_option autoImplicit false

/-!
# RTDB.Read.EpochSlice

What a reader may conclude from the versions of a table and of erasure that stood still between two cuts
(`spec/writer.allium` "Table versions"). An epoch here is such a version.
`value/src/table_versions/advance_step.rs` decides what one entry of a record advances, for the persisted fold and for the
embedded engine, and the link area `epoch_step` binds it to `advancesCatalog`, `advancesErasure`, `advancesTable` and `raise`
here.

* `whole_unchanged`: where neither the table's version nor the erasure version advanced, the table is the same at both cuts, so
  every read of it has the same answer at every time (`whole_answers`).

A table is what each key shows at each time, so valid time and expiry are the argument `t` and no entry. Nothing here compares
two times: a row that expires between them changes the answer and no version (`expiry_is_not_covered`).

Premises. `Steps` is that the entries of the records are the only changes and land as `lands` says. `RTDB.Read.EpochFold`
proves the statement from the fold's own step instead. `covers` is that a record advances at least what its entries advance,
which `VersionMask::record` gives. The versions are below their limit, since a checked version at the limit is refused. A
database with ancestors answers no erasure version, so these statements say nothing there.
-/

namespace RTDB.Read.EpochSlice

/-- What one entry of a committed record does to its table. -/
inductive Entry where
  | defines | places | row | unnamed | erases | closes | keeps
  deriving DecidableEq, Repr

def advancesCatalog : Entry → Bool
  | .defines | .places => true
  | .row | .unnamed | .erases | .closes | .keeps => false

/-- `gates`: the rows of the table decide what an erase reaches. -/
def advancesErasure (gates : Bool) : Entry → Bool
  | .erases | .closes => true
  | .row | .unnamed => gates
  | .defines | .places | .keeps => false

/-- All edits to holds and removals of bindings change the scope of erasure.
A new live binding leaves the existing scope intact. -/
def gatesErasure (hold : Bool) (binding : Option Bool) : Bool :=
  hold || (binding == some false)

theorem row_erasure_quiet (hold : Bool) (binding : Option Bool) :
    advancesErasure (gatesErasure hold binding) .row = false ↔
      hold = false ∧ binding ≠ some false := by
  cases binding with
  | none => simp [advancesErasure, gatesErasure]
  | some live => cases live <;> simp [advancesErasure, gatesErasure]

/-- A row version affects the version of its table and the local refund only once. -/
def excludedFromPurge (owned touched closed : Bool) : Prop :=
  ¬ (owned = true ∧ touched = true ∧ closed = false)

/-- The owner check can suppress both lookups, and a miss can suppress the
second lookup, without losing a transition from unmasked to masked. -/
theorem purge_iff_new_local_mask (owned touched closed : Bool) :
    ¬ excludedFromPurge owned (owned && touched) (owned && touched && closed) ↔
      owned = true ∧ closed = false ∧ (closed || touched) = true := by
  cases owned <;> cases touched <;> cases closed <;> simp [excludedFromPurge]

/-- Whether the entry advances the version of the table that it names. -/
def advancesTable : Entry → Bool
  | .defines | .row | .unnamed | .erases => true
  | .places | .closes | .keeps => false

/-- An epoch saturates here, and a checked epoch at this value is refused. -/
def limit : Nat := 18446744073709551615

def raise (epoch : Nat) (moved : Bool) : Nat :=
  if moved = true ∧ epoch < limit then epoch + 1 else epoch

/-! ## An epoch that stood still -/

section Epochs

variable {R : Type}

/-- The epoch after the records of `log`, of which `moved` says whether each advances it. -/
def after (moved : R → Bool) : Nat → List R → Nat
  | epoch, [] => epoch
  | epoch, r :: rest => after moved (raise epoch (moved r)) rest

theorem raise_le (epoch : Nat) (moved : Bool) : epoch ≤ raise epoch moved := by
  unfold raise
  split
  · exact Nat.le_succ epoch
  · exact Nat.le_refl epoch

theorem after_le (moved : R → Bool) (log : List R) : ∀ epoch, epoch ≤ after moved epoch log := by
  induction log with
  | nil => intro epoch; exact Nat.le_refl epoch
  | cons r rest ih => intro epoch; exact Nat.le_trans (raise_le epoch (moved r)) (ih _)

/-- An epoch below its limit that is the same after `log` was advanced by no record of it. -/
theorem unmoved (moved : R → Bool) (log : List R) :
    ∀ epoch, epoch < limit → after moved epoch log = epoch → ∀ r ∈ log, moved r = false := by
  induction log with
  | nil => intro _ _ _ r mem; cases mem
  | cons r rest ih =>
    intro epoch below same
    have first : moved r = false := by
      cases h : moved r with
      | false => rfl
      | true =>
        have up : raise epoch (moved r) = epoch + 1 := by simp [raise, h, below]
        have grows := after_le moved rest (raise epoch (moved r))
        have kept : after moved (raise epoch (moved r)) rest = epoch := same
        rw [kept, up] at grows
        exact absurd grows (Nat.not_succ_le_self epoch)
    have still : raise epoch (moved r) = epoch := by simp [raise, first]
    have tail : after moved epoch rest = epoch := by
      have kept : after moved (raise epoch (moved r)) rest = epoch := same
      rw [still] at kept
      exact kept
    intro q mem
    cases List.mem_cons.mp mem with
    | inl here => rw [here]; exact first
    | inr later => exact ih epoch below tail q later

/-- No entry of a record touches a coordinate whose epoch stood still. -/
theorem quiet {C : Type} (touches : C → Bool) (moved : List C → Bool) (log : List (List C))
    (covers : ∀ r ∈ log, ∀ c ∈ r, touches c = true → moved r = true)
    (epoch : Nat) (below : epoch < limit) (same : after moved epoch log = epoch) :
    ∀ c ∈ log.flatten, touches c = false := by
  intro c mem
  obtain ⟨r, inLog, inRecord⟩ := List.mem_flatten.mp mem
  cases h : touches c with
  | false => rfl
  | true =>
    have up := covers r inLog c inRecord h
    rw [unmoved moved log epoch below same r inLog] at up
    exact Bool.noConfusion up

end Epochs

/-! ## What the entries of a record do to one table -/

variable {K P T : Type}

/-- An entry as one table sees it. An entry of another table, a count, a binding and expired events folded into a kept total
are `keeps`. A restore in place defines every table at once. -/
inductive Change (K P : Type) where
  | defines
  | unnamed
  | put (key : K) (image : P)
  | remove (key : K)
  | erase (key : K)
  | closes
  | places
  | keeps

/-- What each key shows at each time. -/
abbrev Table (K P T : Type) := K → T → Option P

/-- How an entry may change its table. A put shows its own image where it reaches, and nothing where the image's lifetime is
over. An erase leaves a tombstone, never an older image. A closed unit hides the rows that carried it, named or not. -/
def lands (c : Change K P) (s m : Table K P T) : Prop :=
  match c with
  | .defines => True
  | .unnamed => True
  | .put k p => (∀ j, j ≠ k → m j = s j) ∧ ∀ t, m k t = s k t ∨ m k t = none ∨ m k t = some p
  | .remove k => (∀ j, j ≠ k → m j = s j) ∧ ∀ t, m k t = s k t ∨ m k t = none
  | .erase k => (∀ j, j ≠ k → m j = s j) ∧ ∀ t, m k t = s k t ∨ m k t = none
  | .closes => ∀ j t, m j t = s j t ∨ m j t = none
  | .places => m = s
  | .keeps => m = s

inductive Steps : List (Change K P) → Table K P T → Table K P T → Prop
  | nil (s : Table K P T) : Steps [] s s
  | cons (c : Change K P) (rest : List (Change K P)) (s m e : Table K P T)
      (first : lands c s m) (tail : Steps rest m e) : Steps (c :: rest) s e

def entryOf : Change K P → Entry
  | .defines => .defines
  | .unnamed => .unnamed
  | .put _ _ => .row
  | .remove _ => .row
  | .erase _ => .erases
  | .closes => .closes
  | .places => .places
  | .keeps => .keeps

/-- Erasure, of a table whose own rows gate no erase. -/
def touchesErasure (c : Change K P) : Bool := advancesErasure false (entryOf c)

/-- The version of the table. -/
def touchesWhole (c : Change K P) : Bool := advancesTable (entryOf c)

/-! ## A table whose version stood still -/

theorem lands_whole (c : Change K P) (s m : Table K P T) (step : lands c s m)
    (table : touchesWhole c = false) (erasure : touchesErasure c = false) : m = s := by
  cases c with
  | defines => simp [touchesWhole, entryOf, advancesTable] at table
  | unnamed => simp [touchesWhole, entryOf, advancesTable] at table
  | put k p => simp [touchesWhole, entryOf, advancesTable] at table
  | remove k => simp [touchesWhole, entryOf, advancesTable] at table
  | erase k => simp [touchesWhole, entryOf, advancesTable] at table
  | closes => simp [touchesErasure, entryOf, advancesErasure] at erasure
  | places => exact step
  | keeps => exact step

theorem steps_whole {changes : List (Change K P)} {s e : Table K P T} (run : Steps changes s e) :
    (∀ c ∈ changes, touchesWhole c = false) → (∀ c ∈ changes, touchesErasure c = false) → e = s := by
  induction run with
  | nil s => intro _ _; rfl
  | cons c rest s m e first tail ih =>
    intro table erasure
    have later := ih (fun q mem => table q (List.mem_cons.mpr (Or.inr mem)))
      (fun q mem => erasure q (List.mem_cons.mpr (Or.inr mem)))
    have here := lands_whole c s m first (table c (List.mem_cons.mpr (Or.inl rfl)))
      (erasure c (List.mem_cons.mpr (Or.inl rfl)))
    rw [later, here]

/-- **A table whose version stood still.** If neither the version of a table nor the erasure version advanced between two cuts, no
record between them changed the table: every key shows the same at every time. -/
theorem whole_unchanged (log : List (List (Change K P))) (s e : Table K P T) (run : Steps log.flatten s e)
    (tableMoved erasureMoved : List (Change K P) → Bool)
    (tableCovers : ∀ r ∈ log, ∀ c ∈ r, touchesWhole c = true → tableMoved r = true)
    (erasureCovers : ∀ r ∈ log, ∀ c ∈ r, touchesErasure c = true → erasureMoved r = true)
    (tableEpoch erasureEpoch : Nat) (tableBelow : tableEpoch < limit) (erasureBelow : erasureEpoch < limit)
    (tableStill : after tableMoved tableEpoch log = tableEpoch)
    (erasureStill : after erasureMoved erasureEpoch log = erasureEpoch) : e = s :=
  steps_whole run (quiet touchesWhole tableMoved log tableCovers tableEpoch tableBelow tableStill)
    (quiet touchesErasure erasureMoved log erasureCovers erasureEpoch erasureBelow erasureStill)

/-- Any read of the table, a filter, an order, a join side or a total, then answers at a time what it answered at that time
before. Two times may differ, and that difference is the passage of time. -/
theorem whole_answers {A : Type} (read : Table K P T → T → A) (log : List (List (Change K P))) (s e : Table K P T)
    (run : Steps log.flatten s e) (tableMoved erasureMoved : List (Change K P) → Bool)
    (tableCovers : ∀ r ∈ log, ∀ c ∈ r, touchesWhole c = true → tableMoved r = true)
    (erasureCovers : ∀ r ∈ log, ∀ c ∈ r, touchesErasure c = true → erasureMoved r = true)
    (tableEpoch erasureEpoch : Nat) (tableBelow : tableEpoch < limit) (erasureBelow : erasureEpoch < limit)
    (tableStill : after tableMoved tableEpoch log = tableEpoch)
    (erasureStill : after erasureMoved erasureEpoch log = erasureEpoch) (t : T) : read e t = read s t := by
  rw [whole_unchanged log s e run tableMoved erasureMoved tableCovers erasureCovers tableEpoch erasureEpoch
    tableBelow erasureBelow tableStill erasureStill]

/-! ## What the statements leave out -/

namespace Controls

/-- One row, key 1, which shows the value 7 from time 5 on. -/
def held : Table Nat Nat Nat := fun k t => if k = 1 ∧ 5 ≤ t then some 7 else none

def empty : Table Nat Nat Nat := fun _ _ => none

/-- Without the erasure version that of the table does not suffice: a closed unit hides rows that its record does not name. -/
theorem closure_needs_erasure :
    touchesWhole (Change.closes : Change Nat Nat) = false ∧ lands (Change.closes : Change Nat Nat) held empty ∧
      held 1 5 ≠ empty 1 5 := by
  refine ⟨by decide, ?_, by decide⟩
  show ∀ j t, empty j t = held j t ∨ empty j t = none
  exact fun _ _ => Or.inr rfl

/-- One row, key 1, whose lifetime ends at time 9. -/
def expiring : Table Nat Nat Nat := fun k t => if k = 1 ∧ t < 9 then some 7 else none

/-- Equal versions say nothing of the passage of time. No record at all leaves every version and the table as they are, and the
answer at the time of a later commit still differs from the one that was read. -/
theorem expiry_is_not_covered :
    Steps ([] : List (Change Nat Nat)) expiring expiring ∧
      expiring 1 5 = some 7 ∧ expiring 1 9 = none := by
  refine ⟨Steps.nil expiring, by decide, by decide⟩

end Controls

#print axioms whole_unchanged

end RTDB.Read.EpochSlice
