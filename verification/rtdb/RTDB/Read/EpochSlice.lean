import RTDB.Read.EpochView

set_option autoImplicit false

/-!
# RTDB.Read.EpochSlice

What a reader may conclude from structural epochs that stood still between two cuts
(`spec/writer.allium` "Structural epochs"). `value/src/epochs/advance_step.rs` decides what one entry of a record advances,
for the persisted fold and for the embedded engine, and the link area `epoch_step` binds it to `advancesCatalog`,
`advancesErasure`, `advancesDomain` and `raise` here.

* `whole_unchanged`: where a table declares a whole domain, and neither the domain's epoch nor the erasure epoch advanced,
  the table is the same at both cuts, so every read of it has the same answer at every time (`whole_answers`).
* `slice_unchanged`: where the domain is partitioned, the rows that a column value selects are the same at one time `t` if the
  value's bucket, the key bucket of every row that the reader was returned at `t`, and the erasure epoch did not advance.

A table is what each key shows at each time, so valid time and expiry are the argument `t` and no entry. The whole domain
settles every time at once. A partitioned slice settles only the time that it was read at: a row that shows later was not
returned, so its key was not checked, and it can be gone (`later_row_is_not_covered`). Nothing here compares two times: a
row that expires between them changes the answer and no epoch (`expiry_is_not_covered`). A row that leaves the value advances
its key's bucket alone, so the value's bucket does not suffice (`departure_needs_its_key`).

Premises. `Steps` is that the entries of the records are the only changes and land as `lands` says. `RTDB.Read.EpochFold`
proves the statement about a whole domain from the fold's own step instead. `covers` is that a record
advances at least what its entries advance, which `StructuralMask::record_row` and `add` give. The epochs are below their
limit, since a checked epoch at the limit is refused. A database with ancestors answers no erasure epoch, so these
statements hold for an independent root.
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

/-- A row version affects its local domain and the local refund only once. -/
def excludedFromPurge (owned touched closed : Bool) : Prop :=
  ¬ (owned = true ∧ touched = true ∧ closed = false)

/-- The owner check can suppress both lookups, and a miss can suppress the
second lookup, without losing a transition from unmasked to masked. -/
theorem purge_iff_new_local_mask (owned touched closed : Bool) :
    ¬ excludedFromPurge owned (owned && touched) (owned && touched && closed) ↔
      owned = true ∧ closed = false ∧ (closed || touched) = true := by
  cases owned <;> cases touched <;> cases closed <;> simp [excludedFromPurge]

/-- One coordinate of the table's domain: `keyed` where it is the bucket of the row's key, `valued` where it is that of a
value which the row is left with. -/
def advancesDomain (partitioned keyed valued : Bool) : Entry → Bool
  | .defines | .unnamed => true
  | .row | .erases => !partitioned || keyed || valued
  | .places | .closes | .keeps => false

/-- Whether expiry permits a put to contribute a partition value at its first valid instant. -/
def arrives (expires : Option Int) (start : Int) : Prop :=
  match expires with
  | none => True
  | some deadline => start < deadline

/-- No instant of a live row can be missed by testing just the start.
The key bucket still advances separately when this test fails. -/
theorem arrives_iff_live_instant (expires : Option Int) (start : Int) :
    arrives expires start ↔ ∃ instant : Int, start ≤ instant ∧
      ∀ deadline, expires = some deadline → instant < deadline := by
  cases expires with
  | none => exact ⟨fun _ => ⟨start, Int.le_refl start, fun _ h => by cases h⟩, fun _ => True.intro⟩
  | some stop =>
    constructor
    · intro before
      refine ⟨start, Int.le_refl start, ?_⟩
      intro deadline same
      cases same
      exact before
    · rintro ⟨instant, begins, live⟩
      change start < stop
      have before := live stop rfl
      omega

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

variable {K P T B : Type}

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

/-- The one epoch of a whole domain. -/
def touchesWhole (c : Change K P) : Bool := advancesDomain false false false (entryOf c)

/-! ## A whole domain -/

theorem lands_whole (c : Change K P) (s m : Table K P T) (step : lands c s m)
    (domain : touchesWhole c = false) (erasure : touchesErasure c = false) : m = s := by
  cases c with
  | defines => simp [touchesWhole, entryOf, advancesDomain] at domain
  | unnamed => simp [touchesWhole, entryOf, advancesDomain] at domain
  | put k p => simp [touchesWhole, entryOf, advancesDomain] at domain
  | remove k => simp [touchesWhole, entryOf, advancesDomain] at domain
  | erase k => simp [touchesWhole, entryOf, advancesDomain] at domain
  | closes => simp [touchesErasure, entryOf, advancesErasure] at erasure
  | places => exact step
  | keeps => exact step

theorem steps_whole {changes : List (Change K P)} {s e : Table K P T} (run : Steps changes s e) :
    (∀ c ∈ changes, touchesWhole c = false) → (∀ c ∈ changes, touchesErasure c = false) → e = s := by
  induction run with
  | nil s => intro _ _; rfl
  | cons c rest s m e first tail ih =>
    intro domain erasure
    have later := ih (fun q mem => domain q (List.mem_cons.mpr (Or.inr mem)))
      (fun q mem => erasure q (List.mem_cons.mpr (Or.inr mem)))
    have here := lands_whole c s m first (domain c (List.mem_cons.mpr (Or.inl rfl)))
      (erasure c (List.mem_cons.mpr (Or.inl rfl)))
    rw [later, here]

/-- **A whole domain.** If neither the epoch of a table's whole domain nor the erasure epoch advanced between two cuts, no
record between them changed the table: every key shows the same at every time. -/
theorem whole_unchanged (log : List (List (Change K P))) (s e : Table K P T) (run : Steps log.flatten s e)
    (domainMoved erasureMoved : List (Change K P) → Bool)
    (domainCovers : ∀ r ∈ log, ∀ c ∈ r, touchesWhole c = true → domainMoved r = true)
    (erasureCovers : ∀ r ∈ log, ∀ c ∈ r, touchesErasure c = true → erasureMoved r = true)
    (domainEpoch erasureEpoch : Nat) (domainBelow : domainEpoch < limit) (erasureBelow : erasureEpoch < limit)
    (domainStill : after domainMoved domainEpoch log = domainEpoch)
    (erasureStill : after erasureMoved erasureEpoch log = erasureEpoch) : e = s :=
  steps_whole run (quiet touchesWhole domainMoved log domainCovers domainEpoch domainBelow domainStill)
    (quiet touchesErasure erasureMoved log erasureCovers erasureEpoch erasureBelow erasureStill)

/-- Any read of the table, a filter, an order, a join side or a total, then answers at a time what it answered at that time
before. Two times may differ, and that difference is the passage of time. -/
theorem whole_answers {A : Type} (read : Table K P T → T → A) (log : List (List (Change K P))) (s e : Table K P T)
    (run : Steps log.flatten s e) (domainMoved erasureMoved : List (Change K P) → Bool)
    (domainCovers : ∀ r ∈ log, ∀ c ∈ r, touchesWhole c = true → domainMoved r = true)
    (erasureCovers : ∀ r ∈ log, ∀ c ∈ r, touchesErasure c = true → erasureMoved r = true)
    (domainEpoch erasureEpoch : Nat) (domainBelow : domainEpoch < limit) (erasureBelow : erasureEpoch < limit)
    (domainStill : after domainMoved domainEpoch log = domainEpoch)
    (erasureStill : after erasureMoved erasureEpoch log = erasureEpoch) (t : T) : read e t = read s t := by
  rw [whole_unchanged log s e run domainMoved erasureMoved domainCovers erasureCovers domainEpoch erasureEpoch
    domainBelow erasureBelow domainStill erasureStill]

/-! ## A partitioned domain -/

section Partitioned

variable [DecidableEq B]

/-- Bucket `b` of a partitioned domain. `bucketOf` is the bucket of a key, and `values` are those of an image's partition
columns. -/
def touchesBucket (bucketOf : K → B) (values : P → List B) (b : B) : Change K P → Bool
  | .put k p => advancesDomain true (decide (bucketOf k = b)) (decide (b ∈ values p)) .row
  | .remove k => advancesDomain true (decide (bucketOf k = b)) false .row
  | .erase k => advancesDomain true (decide (bucketOf k = b)) false .erases
  | .defines => advancesDomain true false false .defines
  | .unnamed => advancesDomain true false false .unnamed
  | .closes => advancesDomain true false false .closes
  | .places => advancesDomain true false false .places
  | .keeps => advancesDomain true false false .keeps

theorem lands_key (bucketOf : K → B) (values : P → List B) (k : K) (c : Change K P) (s m : Table K P T)
    (step : lands c s m) (still : touchesBucket bucketOf values (bucketOf k) c = false)
    (erasure : touchesErasure c = false) : m k = s k := by
  cases c with
  | defines => simp [touchesBucket, advancesDomain] at still
  | unnamed => simp [touchesBucket, advancesDomain] at still
  | put j p =>
    by_cases h : j = k
    · subst h; simp [touchesBucket, advancesDomain] at still
    · obtain ⟨others, _⟩ := step
      exact others k (fun same => h same.symm)
  | remove j =>
    by_cases h : j = k
    · subst h; simp [touchesBucket, advancesDomain] at still
    · obtain ⟨others, _⟩ := step
      exact others k (fun same => h same.symm)
  | erase j =>
    by_cases h : j = k
    · subst h; simp [touchesBucket, advancesDomain] at still
    · obtain ⟨others, _⟩ := step
      exact others k (fun same => h same.symm)
  | closes => simp [touchesErasure, entryOf, advancesErasure] at erasure
  | places => exact congrFun step k
  | keeps => exact congrFun step k

theorem steps_key (bucketOf : K → B) (values : P → List B) (k : K) {changes : List (Change K P)} {s e : Table K P T}
    (run : Steps changes s e) :
    (∀ c ∈ changes, touchesBucket bucketOf values (bucketOf k) c = false) →
      (∀ c ∈ changes, touchesErasure c = false) → e k = s k := by
  induction run with
  | nil s => intro _ _; rfl
  | cons c rest s m e first tail ih =>
    intro still erasure
    exact (ih (fun q mem => still q (List.mem_cons.mpr (Or.inr mem)))
      (fun q mem => erasure q (List.mem_cons.mpr (Or.inr mem)))).trans
      (lands_key bucketOf values k c s m first (still c (List.mem_cons.mpr (Or.inl rfl)))
        (erasure c (List.mem_cons.mpr (Or.inl rfl))))

/-- Key `k` shows no row of the slice `sel` at `t`. -/
def Absent (sel : P → Bool) (s : Table K P T) (t : T) (k : K) : Prop := ∀ p, s k t = some p → sel p = false

theorem absent_of (sel : P → Bool) (s m : Table K P T) (t : T) (k : K) (gone : Absent sel s t k)
    (shows : m k t = s k t ∨ m k t = none ∨ ∃ p, m k t = some p ∧ sel p = false) : Absent sel m t k := by
  intro q shown
  rcases shows with same | blank | ⟨p, new, out⟩
  · exact gone q (same.symm.trans shown)
  · rw [blank] at shown; cases shown
  · rw [new] at shown
    cases shown
    exact out

theorem lands_absent (bucketOf : K → B) (values : P → List B) (sel : P → Bool) (b : B)
    (selected : ∀ p, sel p = true → b ∈ values p) (t : T) (k : K) (c : Change K P) (s m : Table K P T)
    (step : lands c s m) (still : touchesBucket bucketOf values b c = false) (erasure : touchesErasure c = false)
    (gone : Absent sel s t k) : Absent sel m t k := by
  apply absent_of sel s m t k gone
  cases c with
  | defines => simp [touchesBucket, advancesDomain] at still
  | unnamed => simp [touchesBucket, advancesDomain] at still
  | put j p =>
    obtain ⟨others, shows⟩ := step
    by_cases h : k = j
    · subst h
      rcases shows t with same | blank | new
      · exact Or.inl same
      · exact Or.inr (Or.inl blank)
      · refine Or.inr (Or.inr ⟨p, new, ?_⟩)
        cases out : sel p with
        | false => rfl
        | true =>
          have arrives := selected p out
          simp [touchesBucket, advancesDomain, arrives] at still
    · exact Or.inl (congrFun (others k h) t)
  | remove j =>
    obtain ⟨others, shows⟩ := step
    by_cases h : k = j
    · subst h
      rcases shows t with same | blank
      · exact Or.inl same
      · exact Or.inr (Or.inl blank)
    · exact Or.inl (congrFun (others k h) t)
  | erase j =>
    obtain ⟨others, shows⟩ := step
    by_cases h : k = j
    · subst h
      rcases shows t with same | blank
      · exact Or.inl same
      · exact Or.inr (Or.inl blank)
    · exact Or.inl (congrFun (others k h) t)
  | closes => simp [touchesErasure, entryOf, advancesErasure] at erasure
  | places => exact Or.inl (congrFun (congrFun step k) t)
  | keeps => exact Or.inl (congrFun (congrFun step k) t)

theorem steps_absent (bucketOf : K → B) (values : P → List B) (sel : P → Bool) (b : B)
    (selected : ∀ p, sel p = true → b ∈ values p) (t : T) (k : K) {changes : List (Change K P)} {s e : Table K P T}
    (run : Steps changes s e) :
    (∀ c ∈ changes, touchesBucket bucketOf values b c = false) → (∀ c ∈ changes, touchesErasure c = false) →
      Absent sel s t k → Absent sel e t k := by
  induction run with
  | nil s => intro _ _ gone; exact gone
  | cons c rest s m e first tail ih =>
    intro still erasure gone
    exact ih (fun q mem => still q (List.mem_cons.mpr (Or.inr mem)))
      (fun q mem => erasure q (List.mem_cons.mpr (Or.inr mem)))
      (lands_absent bucketOf values sel b selected t k c s m first (still c (List.mem_cons.mpr (Or.inl rfl)))
        (erasure c (List.mem_cons.mpr (Or.inl rfl))) gone)

/-- The rows of the slice at `t`. -/
def answer (sel : P → Bool) (s : Table K P T) (t : T) (k : K) : Option P :=
  match s k t with
  | some p => if sel p = true then some p else none
  | none => none

theorem answer_absent (sel : P → Bool) (s : Table K P T) (t : T) (k : K) (gone : Absent sel s t k) :
    answer sel s t k = none := by
  unfold answer
  cases h : s k t with
  | none => rfl
  | some p => simp [gone p h]

/-- **A partitioned domain.** A reader was returned the slice `sel` at time `t`, whose rows all hold a value of bucket `b`.
If the bucket `b`, the key bucket of each row that it was returned, and the erasure epoch did not advance between two cuts,
the slice at `t` is the same at both. -/
theorem slice_unchanged (bucketOf : K → B) (values : P → List B) (sel : P → Bool) (b : B)
    (selected : ∀ p, sel p = true → b ∈ values p) (t : T)
    (log : List (List (Change K P))) (s e : Table K P T) (run : Steps log.flatten s e)
    (bucketMoved : B → List (Change K P) → Bool) (erasureMoved : List (Change K P) → Bool)
    (bucketCovers : ∀ a, ∀ r ∈ log, ∀ c ∈ r, touchesBucket bucketOf values a c = true → bucketMoved a r = true)
    (erasureCovers : ∀ r ∈ log, ∀ c ∈ r, touchesErasure c = true → erasureMoved r = true)
    (epoch : B → Nat) (erasureEpoch : Nat) (erasureBelow : erasureEpoch < limit)
    (erasureStill : after erasureMoved erasureEpoch log = erasureEpoch)
    (valueBelow : epoch b < limit) (valueStill : after (bucketMoved b) (epoch b) log = epoch b)
    (keysStill : ∀ k p, s k t = some p → sel p = true →
      epoch (bucketOf k) < limit ∧ after (bucketMoved (bucketOf k)) (epoch (bucketOf k)) log = epoch (bucketOf k)) :
    ∀ k, answer sel e t k = answer sel s t k := by
  intro k
  have closed := quiet touchesErasure erasureMoved log erasureCovers erasureEpoch erasureBelow erasureStill
  by_cases returned : ∃ p, s k t = some p ∧ sel p = true
  · obtain ⟨p, shown, chosen⟩ := returned
    obtain ⟨below, still⟩ := keysStill k p shown chosen
    have same := steps_key bucketOf values k run
      (quiet (touchesBucket bucketOf values (bucketOf k)) (bucketMoved (bucketOf k)) log (bucketCovers (bucketOf k))
        (epoch (bucketOf k)) below still) closed
    unfold answer
    rw [same]
  · have gone : Absent sel s t k := by
      intro p shown
      cases chosen : sel p with
      | false => rfl
      | true => exact absurd ⟨p, shown, chosen⟩ returned
    have later := steps_absent bucketOf values sel b selected t k run
      (quiet (touchesBucket bucketOf values b) (bucketMoved b) log (bucketCovers b) (epoch b) valueBelow valueStill)
      closed gone
    rw [answer_absent sel e t k later, answer_absent sel s t k gone]

end Partitioned

/-! ## What the statements leave out -/

namespace Controls

/-- One row, key 1, which shows the value 7 from time 5 on. -/
def held : Table Nat Nat Nat := fun k t => if k = 1 ∧ 5 ≤ t then some 7 else none

def empty : Table Nat Nat Nat := fun _ _ => none

theorem removal_lands : lands (Change.remove 1) held empty := by
  show (∀ j, j ≠ 1 → empty j = held j) ∧ ∀ t, empty 1 t = held 1 t ∨ empty 1 t = none
  refine ⟨fun j other => ?_, fun _ => Or.inr rfl⟩
  funext t
  simp [held, empty, other]

/-- Keys have the bucket of their number, and an image that of its value. The removal of key 1 does not advance the bucket
of the value 7, and the slice of that value lost its row. -/
theorem departure_needs_its_key :
    touchesBucket (K := Nat) (P := Nat) id (fun p : Nat => [p]) 7 (Change.remove 1) = false ∧
      answer (fun p : Nat => p == 7) held 5 1 = some 7 ∧ answer (fun p : Nat => p == 7) empty 5 1 = none := by
  refine ⟨by decide, by decide, by decide⟩

/-- Read at time 4, the slice returned nothing, so no key was checked. The same removal then changes the answer at time 5,
though the answer at time 4 stands. -/
theorem later_row_is_not_covered :
    (∀ k, answer (fun p : Nat => p == 7) empty 4 k = answer (fun p : Nat => p == 7) held 4 k) ∧
      answer (fun p : Nat => p == 7) empty 5 1 ≠ answer (fun p : Nat => p == 7) held 5 1 := by
  refine ⟨fun k => ?_, by decide⟩
  simp [answer, empty, held]

/-- Without the erasure epoch even a whole domain does not suffice: a closed unit hides rows that its record does not name. -/
theorem closure_needs_erasure :
    touchesWhole (Change.closes : Change Nat Nat) = false ∧ lands (Change.closes : Change Nat Nat) held empty ∧
      held 1 5 ≠ empty 1 5 := by
  refine ⟨by decide, ?_, by decide⟩
  show ∀ j t, empty j t = held j t ∨ empty j t = none
  exact fun _ _ => Or.inr rfl

/-- One row, key 1, whose lifetime ends at time 9. -/
def expiring : Table Nat Nat Nat := fun k t => if k = 1 ∧ t < 9 then some 7 else none

/-- Equal epochs say nothing of the passage of time. No record at all leaves every epoch and the table as they are, and the
answer at the time of a later commit still differs from the one that was read. -/
theorem expiry_is_not_covered :
    Steps ([] : List (Change Nat Nat)) expiring expiring ∧
      answer (fun p : Nat => p == 7) expiring 5 1 = some 7 ∧ answer (fun p : Nat => p == 7) expiring 9 1 = none := by
  refine ⟨Steps.nil expiring, by decide, by decide⟩

end Controls

#print axioms whole_unchanged
#print axioms slice_unchanged

end RTDB.Read.EpochSlice
