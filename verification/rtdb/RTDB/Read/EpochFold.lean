import RTDB.Read.EpochSlice

set_option autoImplicit false

/-!
# RTDB.Read.EpochFold

The fold's own step under the structural epochs (`spec/writer.allium` "Structural epochs"). `stored_unchanged`: if a table
declares a whole domain, and the catalog epoch, the erasure epoch and that domain's epoch are below their limit and the same
at two cuts `c < h`, every stored row of the table, every version erased of it, every closed unit and its definition are the
same at both. `answers_unchanged`: so is any read of it at one instant. `equal_epochs_saw_no_change`: if the epoch of one domain
is below its limit and the same at both cuts, no item between them is a restore (`Still.no_restore`) and no record between
them changed a row of a table of that domain, but for a marker of a closed unit, which moves the erasure epoch
(`a_row_change_is_told`). A row that expires in between is no change: it moves no epoch until a record sweeps it
(`EpochSlice.Controls.expiry_is_not_covered`).

`Kind`, `changeOf`, `unnamed`, `stagesRow`, `ledgerPart` and `entryOf` are the rules of `tx/src/record_effect/kind.rs`, bound by the link area
`epoch_step`. Each is a total match there, so a new effect does not compile without an answer to each, and `told` fails if
its answers disagree. `movesCatalog`, `movesErasure` and `movesDomain` are `record_effect.rs` `structural_change` over a
record's definitions and effects. The rules of `EpochSlice` say what one entry advances and `raise` how an epoch rises.

A record defines tables first, then stages its effects in order, then writes tables of the engine's own.

What stays assumed:

* `stage_over` in `transact/db_writer.rs` changes the closed units, the versions erased of a table and its placement only by
  what `Effect::ledger_change` hands it (by reading). That hands out no part but the effect's `ledgerPart`, so `Ledgers` says
  of each effect what its part says. What an effect does to the rows is no assumption about its kind. `RowStep`
  (Verus area `decided_once`) refuses a record unless each effect staged the events that `stagesRow` allows it, in the table
  that it names or, for a group count, in that of the counts (`Appends`). That a table's rows change only by its own events is
  how the buffer keeps them.
* A table of the engine's own declares no domain: group counts, constraints, deadlines, receipts, held copies and the
  index tables of a typed table. A record writes some of them without an effect that names them.
* A control entry changes no stored row. A publication removes only versions that no read at or above the history floor shows,
  and a cut below the floor is refused.
* What a read shows is a function of the four parts of `Stored`, the instant and the reader. The rows that expire are a
  difference of the instant.
* The database has no ancestors. An ancestor's erase reaches rows without a record here, so the erasure epoch is not answered.
* The epochs are present at both cuts. The history of changes is bounded, and a cut before it is refused.
* The entries of one version advance an epoch once between them, and here once each. No cut lies within a version, so an epoch
  stands still in both or in neither.
* A partitioned domain is `EpochSlice.slice_unchanged`, whose premise `Steps` is not derived here.
-/

namespace RTDB.Read.EpochFold

open RTDB.Read.EpochSlice (Entry advancesCatalog advancesErasure advancesDomain limit raise raise_le)

inductive Kind where
  | put | delete | deletePlaced | erase | eraseIid | eraseVersions | familyErase | rowsOwed | countGroup | censusIndex
  | foldExpired | place | heldCopies | bindingPremise | lineageAttach
  deriving DecidableEq, Repr

/-- How an effect changes the one row that it names. -/
inductive RowChange where
  | slice | row | versions
  deriving DecidableEq, Repr

def changeOf : Kind → Option RowChange
  | .put | .delete | .deletePlaced => some .slice
  | .erase | .eraseIid => some .row
  | .eraseVersions => some .versions
  | .familyErase | .rowsOwed | .countGroup | .censusIndex | .foldExpired | .place | .heldCopies | .bindingPremise
  | .lineageAttach => none

/-- The erases that leave the rows they end to other records. -/
def unnamed : Kind → Bool
  | .familyErase | .rowsOwed => true
  | .put | .delete | .deletePlaced | .erase | .eraseIid | .eraseVersions | .countGroup | .censusIndex | .foldExpired
  | .place | .heldCopies | .bindingPremise | .lineageAttach => false

/-- The effects that stage one event each. -/
def stagesRow : Kind → Bool
  | .put | .delete | .deletePlaced | .erase | .eraseIid | .countGroup => true
  | .eraseVersions | .familyErase | .rowsOwed | .censusIndex | .foldExpired | .place | .heldCopies | .bindingPremise
  | .lineageAttach => false

/-- The one thing that staging an effect may change beside rows. -/
inductive LedgerPart where
  | keeps | closes | versions | places
  deriving DecidableEq, Repr

/-- `marks`: a put writes the marker of a closed unit. -/
def ledgerPart (marks : Bool) : Kind → LedgerPart
  | .put => if marks = true then .closes else .keeps
  | .eraseVersions => .versions
  | .familyErase | .rowsOwed => .closes
  | .place => .places
  | .delete | .deletePlaced | .erase | .eraseIid | .countGroup | .censusIndex | .foldExpired | .heldCopies | .bindingPremise
  | .lineageAttach => .keeps

/-- What the epochs hear. `marks`: a put writes the marker of a closed unit. `keyed`: a key of its row can be read. -/
def entryOf (marks keyed : Bool) : Kind → Entry
  | .put => if marks = true then .closes else if keyed = true then .row else .unnamed
  | .delete | .deletePlaced => .row
  | .erase | .eraseIid | .eraseVersions => .erases
  | .familyErase | .rowsOwed => .closes
  | .countGroup | .censusIndex | .foldExpired | .heldCopies | .bindingPremise | .lineageAttach => .keeps
  | .place => .places

section Fold

variable {T U R V D N : Type}

/-- What a read of the database is answered from: of each table its events, the versions erased of it and its definition, and
the units that an erase closed. -/
structure Stored (T U R V D : Type) where
  rows : T → R
  erased : T → V
  definition : T → D
  closed : U

/-- Table `t` shows the same in both. -/
def SameAt (t : T) (s m : Stored T U R V D) : Prop :=
  m.rows t = s.rows t ∧ m.erased t = s.erased t ∧ m.definition t = s.definition t ∧ m.closed = s.closed

theorem SameAt.refl (t : T) (s : Stored T U R V D) : SameAt t s s := ⟨rfl, rfl, rfl, rfl⟩

theorem SameAt.trans {t : T} {s m e : Stored T U R V D} (first : SameAt t s m) (then_ : SameAt t m e) : SameAt t s e :=
  ⟨then_.1.trans first.1, then_.2.1.trans first.2.1, then_.2.2.1.trans first.2.2.1, then_.2.2.2.trans first.2.2.2⟩

structure Effect (T : Type) where
  kind : Kind
  table : Option T
  marks : Bool
  keyed : Bool
  gates : Bool

def Effect.entry (e : Effect T) : Entry := entryOf e.marks e.keyed e.kind

def Effect.part (e : Effect T) : LedgerPart := ledgerPart e.marks e.kind

/-- A closed unit hides rows of any table, and a placement moves the keys of its own, so both may do anything. -/
def Reaches (e : Effect T) : Prop := e.part = .closes ∨ e.part = .places

/-- `t` is where the event of an accepted effect lies. The table of the group counts declares no domain. -/
def Appends (declares : D → Option N) (e : Effect T) (s : Stored T U R V D) (t : T) : Prop :=
  stagesRow e.kind = true ∧ (if e.kind = .countGroup then declares (s.definition t) = none else e.table = some t)

/-- What an effect that does not reach further leaves of the parts beside the rows. -/
def Ledgers (e : Effect T) (s m : Stored T U R V D) : Prop :=
  m.closed = s.closed ∧ ∀ t, m.definition t = s.definition t ∧
    ((e.part = .versions ∧ e.table = some t) ∨ m.erased t = s.erased t)

/-- What staging one effect may do. -/
def Stages (declares : D → Option N) (e : Effect T) (s m : Stored T U R V D) : Prop :=
  Reaches e ∨ ((∀ t, ¬ Appends declares e s t → m.rows t = s.rows t) ∧ Ledgers e s m)

/-- **Every effect is told.** If the entry of an effect advances neither the catalog, nor erasure, nor the whole domain of
the table that it names, staging it leaves a table that declares a domain as it was. -/
theorem told (declares : D → Option N) (e : Effect T) (s m : Stored T U R V D) (t : T) (n : N)
    (step : Stages declares e s m) (declared : declares (s.definition t) = some n)
    (catalog : advancesCatalog e.entry = false) (erasure : advancesErasure e.gates e.entry = false)
    (domain : e.table = some t → advancesDomain false false false e.entry = false) : SameAt t s m := by
  unfold Effect.entry at catalog erasure domain
  rcases step with (closes | places) | ⟨rows, closed, ledgers⟩
  · unfold Effect.part at closes
    cases kind : e.kind <;> cases marks : e.marks <;>
      simp [kind, marks, ledgerPart, entryOf, advancesErasure] at closes erasure
  · unfold Effect.part at places
    cases kind : e.kind <;> cases marks : e.marks <;>
      simp [kind, marks, ledgerPart, entryOf, advancesCatalog] at places catalog
  · have elsewhere (change : RowChange) (changes : changeOf e.kind = some change) : e.table ≠ some t := by
      intro named
      have still := domain named
      cases kind : e.kind <;> cases marks : e.marks <;> cases keyed : e.keyed <;>
        simp [kind, marks, keyed, changeOf, entryOf, advancesDomain, advancesErasure] at changes still erasure
    have quiet : ¬ Appends declares e s t := by
      rintro ⟨stages, own⟩
      by_cases counts : e.kind = .countGroup
      · rw [ite_eq_left counts, declared] at own
        exact absurd own (by simp)
      · rw [ite_eq_right counts] at own
        cases kind : e.kind with
        | put => exact elsewhere .slice (by rw [kind]; rfl) own
        | delete => exact elsewhere .slice (by rw [kind]; rfl) own
        | deletePlaced => exact elsewhere .slice (by rw [kind]; rfl) own
        | erase => exact elsewhere .row (by rw [kind]; rfl) own
        | eraseIid => exact elsewhere .row (by rw [kind]; rfl) own
        | countGroup => exact counts kind
        | eraseVersions | familyErase | rowsOwed | censusIndex | foldExpired | place | heldCopies | bindingPremise
        | lineageAttach => simp [kind, stagesRow] at stages
    obtain ⟨definition, erased⟩ := ledgers t
    refine ⟨rows t quiet, ?_, definition, closed⟩
    rcases erased with ⟨versions, own⟩ | same
    · have kind : e.kind = .eraseVersions := by
        unfold Effect.part at versions
        cases kind : e.kind <;> cases marks : e.marks <;> simp [kind, marks, ledgerPart] at versions ⊢
      exact absurd own (elsewhere .versions (by rw [kind]; rfl))
    · exact same

inductive StagesAll (declares : D → Option N) : List (Effect T) → Stored T U R V D → Stored T U R V D → Prop
  | nil (s : Stored T U R V D) : StagesAll declares [] s s
  | cons (e : Effect T) (rest : List (Effect T)) (s m f : Stored T U R V D)
      (first : Stages declares e s m) (tail : StagesAll declares rest m f) : StagesAll declares (e :: rest) s f

theorem stages_same (declares : D → Option N) {effects : List (Effect T)} {s f : Stored T U R V D}
    (run : StagesAll declares effects s f) (t : T) (n : N) :
    declares (s.definition t) = some n → (∀ e ∈ effects, advancesCatalog e.entry = false) →
      (∀ e ∈ effects, advancesErasure e.gates e.entry = false) →
      (∀ e ∈ effects, e.table = some t → advancesDomain false false false e.entry = false) → SameAt t s f := by
  induction run with
  | nil s => intro _ _ _ _; exact SameAt.refl t s
  | cons e rest s m f first tail ih =>
    intro declared catalog erasure domain
    have here := told declares e s m t n first declared (catalog e (List.mem_cons.mpr (Or.inl rfl)))
      (erasure e (List.mem_cons.mpr (Or.inl rfl))) (domain e (List.mem_cons.mpr (Or.inl rfl)))
    have declaredNext : declares (m.definition t) = some n := by rw [here.2.2.1]; exact declared
    exact here.trans (ih declaredNext (fun q mem => catalog q (List.mem_cons.mpr (Or.inr mem)))
      (fun q mem => erasure q (List.mem_cons.mpr (Or.inr mem))) (fun q mem => domain q (List.mem_cons.mpr (Or.inr mem))))

/-! ## A record and its epochs -/

structure Record (T D : Type) where
  defines : List (T × D)
  effects : List (Effect T)

structure Epochs (N : Type) where
  catalog : Nat
  erasure : Nat
  domains : N → Nat

structure State (T U R V D N : Type) where
  stored : Stored T U R V D
  epochs : Epochs N

def movesCatalog (r : Record T D) : Bool := !r.defines.isEmpty || r.effects.any fun e => advancesCatalog e.entry

def movesErasure (r : Record T D) : Bool := r.effects.any fun e => advancesErasure e.gates e.entry

/-- `definition` is that of the head which already folds the record's definitions. A definition advances the domain that it
declares, which need not be the one that the table declared before. -/
def movesDomain [DecidableEq N] (declares : D → Option N) (definition : T → D) (r : Record T D) (n : N) : Bool :=
  (r.defines.any fun d => decide (declares d.2 = some n)) ||
    r.effects.any fun e => decide (e.table.bind (fun t => declares (definition t)) = some n) &&
      advancesDomain false false false e.entry

def advance (catalog erasure : Bool) (domains : N → Bool) (e : Epochs N) : Epochs N :=
  ⟨raise e.catalog catalog, raise e.erasure erasure, fun n => raise (e.domains n) (domains n)⟩

/-- What replay takes after a cut. -/
inductive Item (T D : Type) where
  | record (r : Record T D)
  | restore
  | control

/-- One step of the fold. A restore in place may change everything and advances every epoch. -/
def Step [DecidableEq N] (declares : D → Option N) : Item T D → State T U R V D N → State T U R V D N → Prop
  | .record r, s, e => ∃ defined staged : Stored T U R V D,
      (∀ t, (∀ d ∈ r.defines, d.1 ≠ t) → SameAt t s.stored defined) ∧
      StagesAll declares r.effects defined staged ∧
      (∀ t n, declares (defined.definition t) = some n → SameAt t staged e.stored) ∧
      e.epochs = advance (movesCatalog r) (movesErasure r) (movesDomain declares defined.definition r) s.epochs
  | .restore, s, e => e.epochs = advance true true (fun _ => true) s.epochs
  | .control, s, e => e = s

theorem raise_still (epoch : Nat) (moved : Bool) (below : epoch < limit) (same : raise epoch moved = epoch) :
    moved = false := by
  cases moved with
  | false => rfl
  | true =>
    have up : raise epoch true = epoch + 1 := by simp [raise, below]
    rw [up] at same
    exact absurd same (Nat.succ_ne_self epoch)

variable [DecidableEq N]

theorem step_same (declares : D → Option N) (i : Item T D) (s e : State T U R V D N) (t : T) (n : N)
    (step : Step declares i s e) (declared : declares (s.stored.definition t) = some n)
    (catalogBelow : s.epochs.catalog < limit) (catalogStill : e.epochs.catalog = s.epochs.catalog)
    (erasureBelow : s.epochs.erasure < limit) (erasureStill : e.epochs.erasure = s.epochs.erasure)
    (domainBelow : s.epochs.domains n < limit) (domainStill : e.epochs.domains n = s.epochs.domains n) :
    SameAt t s.stored e.stored := by
  cases i with
  | control =>
    have same : e = s := step
    rw [same]
    exact SameAt.refl t s.stored
  | restore =>
    have epochs : e.epochs = advance true true (fun _ => true) s.epochs := step
    rw [epochs] at catalogStill
    exact Bool.noConfusion (raise_still s.epochs.catalog true catalogBelow catalogStill)
  | record r =>
    obtain ⟨defined, staged, defines, stages, own, epochs⟩ := step
    rw [epochs] at catalogStill erasureStill domainStill
    have catalogQuiet : movesCatalog r = false := raise_still _ _ catalogBelow catalogStill
    have erasureQuiet : movesErasure r = false := raise_still _ _ erasureBelow erasureStill
    have domainQuiet : movesDomain declares defined.definition r n = false := raise_still _ _ domainBelow domainStill
    have definesNone : r.defines = [] := by
      cases held : r.defines with
      | nil => rfl
      | cons d rest => simp [movesCatalog, held] at catalogQuiet
    have first : SameAt t s.stored defined := defines t (by rw [definesNone]; intro d mem; cases mem)
    have declaredHere : declares (defined.definition t) = some n := by rw [first.2.2.1]; exact declared
    have catalogEach : ∀ x ∈ r.effects, advancesCatalog x.entry = false := by
      intro x mem
      cases told : advancesCatalog x.entry with
      | false => rfl
      | true =>
        have moved : movesCatalog r = true := by
          unfold movesCatalog
          rw [Bool.or_eq_true]
          exact Or.inr (List.any_eq_true.mpr ⟨x, mem, told⟩)
        rw [moved] at catalogQuiet
        exact Bool.noConfusion catalogQuiet
    have erasureEach : ∀ x ∈ r.effects, advancesErasure x.gates x.entry = false := by
      intro x mem
      cases told : advancesErasure x.gates x.entry with
      | false => rfl
      | true =>
        have moved : movesErasure r = true := List.any_eq_true.mpr ⟨x, mem, told⟩
        rw [moved] at erasureQuiet
        exact Bool.noConfusion erasureQuiet
    have domainEach : ∀ x ∈ r.effects, x.table = some t → advancesDomain false false false x.entry = false := by
      intro x mem named
      cases told : advancesDomain false false false x.entry with
      | false => rfl
      | true =>
        have moved : movesDomain declares defined.definition r n = true := by
          unfold movesDomain
          rw [Bool.or_eq_true]
          exact Or.inr (List.any_eq_true.mpr ⟨x, mem, by simp [named, declaredHere, told]⟩)
        rw [moved] at domainQuiet
        exact Bool.noConfusion domainQuiet
    exact first.trans ((stages_same declares stages t n declaredHere catalogEach erasureEach domainEach).trans
      (own t n declaredHere))

/-! ## The records between two cuts -/

/-- `e` follows `s` by the items of a log in order. -/
inductive Folds (declares : D → Option N) : List (Item T D) → State T U R V D N → State T U R V D N → Prop
  | nil (s : State T U R V D N) : Folds declares [] s s
  | cons (i : Item T D) (rest : List (Item T D)) (s m e : State T U R V D N)
      (first : Step declares i s m) (tail : Folds declares rest m e) : Folds declares (i :: rest) s e

def Rises (s e : State T U R V D N) : Prop :=
  s.epochs.catalog ≤ e.epochs.catalog ∧ s.epochs.erasure ≤ e.epochs.erasure ∧
    ∀ n, s.epochs.domains n ≤ e.epochs.domains n

theorem step_rises (declares : D → Option N) (i : Item T D) (s e : State T U R V D N) (step : Step declares i s e) :
    Rises s e := by
  have advanced (catalog erasure : Bool) (domains : N → Bool)
      (epochs : e.epochs = advance catalog erasure domains s.epochs) : Rises s e := by
    unfold Rises
    rw [epochs]
    exact ⟨raise_le _ _, raise_le _ _, fun _ => raise_le _ _⟩
  cases i with
  | control =>
    have same : e = s := step
    rw [same]
    exact ⟨Nat.le_refl _, Nat.le_refl _, fun _ => Nat.le_refl _⟩
  | restore => exact advanced true true (fun _ => true) step
  | record r =>
    obtain ⟨_, _, _, _, _, epochs⟩ := step
    exact advanced _ _ _ epochs

theorem folds_rise (declares : D → Option N) {log : List (Item T D)} {s e : State T U R V D N}
    (run : Folds declares log s e) : Rises s e := by
  induction run with
  | nil s => exact ⟨Nat.le_refl _, Nat.le_refl _, fun _ => Nat.le_refl _⟩
  | cons i rest s m e first tail ih =>
    have up := step_rises declares i s m first
    exact ⟨Nat.le_trans up.1 ih.1, Nat.le_trans up.2.1 ih.2.1, fun n => Nat.le_trans (up.2.2 n) (ih.2.2 n)⟩

/-- **A table whose epochs stood still.** `log` holds what replay takes in `(c, h]`. -/
theorem stored_unchanged (declares : D → Option N) {log : List (Item T D)} {c h : State T U R V D N}
    (run : Folds declares log c h) (t : T) (n : N) :
    declares (c.stored.definition t) = some n →
      c.epochs.catalog < limit → h.epochs.catalog = c.epochs.catalog →
      c.epochs.erasure < limit → h.epochs.erasure = c.epochs.erasure →
      c.epochs.domains n < limit → h.epochs.domains n = c.epochs.domains n → SameAt t c.stored h.stored := by
  induction run with
  | nil s => intro _ _ _ _ _ _ _; exact SameAt.refl t s.stored
  | cons i rest s m e first tail ih =>
    intro declared catalogBelow catalogStill erasureBelow erasureStill domainBelow domainStill
    have up := step_rises declares i s m first
    have on := folds_rise declares tail
    have catalogHere : m.epochs.catalog = s.epochs.catalog :=
      Nat.le_antisymm (Nat.le_trans on.1 (Nat.le_of_eq catalogStill)) up.1
    have erasureHere : m.epochs.erasure = s.epochs.erasure :=
      Nat.le_antisymm (Nat.le_trans on.2.1 (Nat.le_of_eq erasureStill)) up.2.1
    have domainHere : m.epochs.domains n = s.epochs.domains n :=
      Nat.le_antisymm (Nat.le_trans (on.2.2 n) (Nat.le_of_eq domainStill)) (up.2.2 n)
    have here := step_same declares i s m t n first declared catalogBelow catalogHere erasureBelow erasureHere
      domainBelow domainHere
    exact here.trans (ih (by rw [here.2.2.1]; exact declared)
      (by rw [catalogHere]; exact catalogBelow) (catalogStill.trans catalogHere.symm)
      (by rw [erasureHere]; exact erasureBelow) (erasureStill.trans erasureHere.symm)
      (by rw [domainHere]; exact domainBelow) (domainStill.trans domainHere.symm))

/-- Any read of the table at one instant then has one answer at both cuts. `I` is the instant and who reads. -/
theorem answers_unchanged {A I : Type} (read : R → V → D → U → I → A) (declares : D → Option N)
    {log : List (Item T D)} {c h : State T U R V D N} (run : Folds declares log c h) (t : T) (n : N)
    (declared : declares (c.stored.definition t) = some n)
    (catalogBelow : c.epochs.catalog < limit) (catalogStill : h.epochs.catalog = c.epochs.catalog)
    (erasureBelow : c.epochs.erasure < limit) (erasureStill : h.epochs.erasure = c.epochs.erasure)
    (domainBelow : c.epochs.domains n < limit) (domainStill : h.epochs.domains n = c.epochs.domains n) (now : I) :
    read (h.stored.rows t) (h.stored.erased t) (h.stored.definition t) h.stored.closed now =
      read (c.stored.rows t) (c.stored.erased t) (c.stored.definition t) c.stored.closed now := by
  obtain ⟨rows, erased, definition, closed⟩ := stored_unchanged declares run t n declared catalogBelow catalogStill
    erasureBelow erasureStill domainBelow domainStill
  rw [rows, erased, definition, closed]

/-! What equal epochs say of the log itself: the changes that did not happen, not only the state that came out the same. -/

/-- No item of the run is a restore, and no record of it moved domain `n`. `definition` is that of the head which already folds
the record's definitions. -/
inductive Still (declares : D → Option N) (n : N) : List (Item T D) → State T U R V D N → State T U R V D N → Prop
  | nil (s : State T U R V D N) : Still declares n [] s s
  | control (rest : List (Item T D)) (s e : State T U R V D N) (tail : Still declares n rest s e) :
      Still declares n (.control :: rest) s e
  | record (r : Record T D) (rest : List (Item T D)) (s m e : State T U R V D N) (definition : T → D)
      (kept : ∀ t, (∀ d ∈ r.defines, d.1 ≠ t) → definition t = s.stored.definition t)
      (quiet : movesDomain declares definition r n = false) (tail : Still declares n rest m e) :
      Still declares n (.record r :: rest) s e

/-- **A domain whose epoch stood still.** Since `c` there was no restore, and no record that moved the domain. -/
theorem equal_epochs_saw_no_change (declares : D → Option N) {log : List (Item T D)} {c h : State T U R V D N}
    (run : Folds declares log c h) (n : N) :
    c.epochs.domains n < limit → h.epochs.domains n = c.epochs.domains n → Still declares n log c h := by
  induction run with
  | nil s => intro _ _; exact Still.nil s
  | cons i rest s m e first tail ih =>
    intro below still
    have low : s.epochs.domains n ≤ m.epochs.domains n := (step_rises declares i s m first).2.2 n
    have high : m.epochs.domains n ≤ e.epochs.domains n := (folds_rise declares tail).2.2 n
    have here : m.epochs.domains n = s.epochs.domains n := Nat.le_antisymm (by rw [still] at high; exact high) low
    have later : Still declares n rest m e := ih (by rw [here]; exact below) (still.trans here.symm)
    cases i with
    | control =>
      have same : m = s := first
      rw [same] at later
      exact Still.control rest s e later
    | restore =>
      have epochs : m.epochs = advance true true (fun _ => true) s.epochs := first
      rw [epochs] at here
      have moved : true = false := raise_still (s.epochs.domains n) true below here
      exact absurd moved (by decide)
    | record r =>
      obtain ⟨defined, staged, same, _, _, epochs⟩ := first
      rw [epochs] at here
      have quiet : movesDomain declares defined.definition r n = false :=
        raise_still (s.epochs.domains n) (movesDomain declares defined.definition r n) below here
      exact Still.record r rest s m e defined.definition (fun t untouched => (same t untouched).2.2.1) quiet later

theorem Still.no_restore {declares : D → Option N} {n : N} {log : List (Item T D)} {c h : State T U R V D N}
    (still : Still declares n log c h) : ∀ i ∈ log, i ≠ Item.restore := by
  induction still with
  | nil s => intro i mem; cases mem
  | control rest s e tail ih =>
    intro i mem
    rcases List.mem_cons.mp mem with first | later
    · rw [first]; intro same; cases same
    · exact ih i later
  | record r rest s m e definition kept quiet tail ih =>
    intro i mem
    rcases List.mem_cons.mp mem with first | later
    · rw [first]; intro same; cases same
    · exact ih i later

/-- A record that did not move the domain changed no row of a table in it. A put that writes the marker of a closed unit is
left out, since it moves the erasure epoch instead. -/
theorem a_row_change_is_told (declares : D → Option N) (definition : T → D) (r : Record T D) (n : N)
    (quiet : movesDomain declares definition r n = false) (e : Effect T) (mem : e ∈ r.effects) (t : T)
    (named : e.table = some t) (declared : declares (definition t) = some n) (row : changeOf e.kind ≠ none) :
    e.part = .closes := by
  have none_ := List.any_eq_false.mp (Bool.or_eq_false_iff.mp quiet).2 e mem
  have silent : advancesDomain false false false e.entry = false := by
    cases told : advancesDomain false false false e.entry with
    | false => rfl
    | true => exact absurd (by simp [named, declared, told]) none_
  unfold Effect.entry at silent
  unfold Effect.part
  cases kind : e.kind <;> cases marks : e.marks <;> cases keyed : e.keyed <;>
    simp [kind, marks, keyed, ledgerPart, entryOf, advancesDomain, changeOf] at silent row ⊢

end Fold

/-! ## Why the catalog is checked too -/

namespace Controls

/-- An epoch at its limit does not show a restore, so no comparison at the limit may pass (`compare_step.rs` `compare`). -/
theorem an_epoch_at_its_limit_hides_a_restore :
    (advance true true (fun _ : Nat => true) ⟨limit, limit, fun _ => limit⟩).catalog = limit := by
  simp [advance, raise]

/-- A definition that takes its table out of domain 0 leaves the epoch of that domain where it was. The catalog moves. -/
theorem a_definition_can_leave_its_domain :
    movesDomain (T := Unit) (D := Option Nat) (N := Nat) id (fun _ => none) ⟨[((), none)], []⟩ 0 = false ∧
      movesCatalog (T := Unit) (D := Option Nat) ⟨[((), none)], []⟩ = true :=
  ⟨rfl, rfl⟩

end Controls

end RTDB.Read.EpochFold
