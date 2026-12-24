import RTDB.Transaction.GuardAnswers

set_option autoImplicit false

/-!
# RTDB.Transaction.RowHistory

The rows of the two cuts that an `unchanged` guard compares, as the versions of each row show them.

`history` holds the versions of one row, oldest first. The first `basis` of them are the versions of the guard's basis,
and the rest are the edits after it. `left` says what the erases after the basis left of each version. A version shows a
row (`shows`) when it is a put, no erase of the basis took it, and it is live at the time of the basis. A row that is dead
then is dead at the commit too, so neither answer holds it.

`AtBasis` and `AtHead` are the slices that a reader sees at the two cuts: each whole run of instants at which one version
is the newest that defines the instant (`RTDB.Read.VisibleWindow.show_`), with its exact bounds, since a filter may read
them.

`evidence` builds `GuardAnswers.Evidence`. The contract of `row_changes` gives the images of each row that the change index
names (`steps`). `Sources` holds what comes from other parts of RTDB, and `StoredHistory` builds it.

Rust: `rtdb_index::derive::row_changes`, `rtdb_tx` `adapter_resolve::rows::place_changes_after`.
-/

namespace RTDB.Transaction.RowHistory

open UnchangedAnswer GuardAnswers

/-- What the erases after the basis left of a version. -/
inductive Left where
  | whole
  | empty
  | nothing
  deriving DecidableEq

structure Past where
  lo : Int
  hi : Int
  shows : Bool
  erases : Bool
  left : Left

structure Slice where
  lo : Int
  hi : Int
  version : Nat

def Defines (past : Past) (t : Int) : Prop := past.erases = true ∨ (past.lo ≤ t ∧ t < past.hi)

def Puts (past : Past) : Prop := past.shows = true ∧ past.erases = false

/-- Of the first `count` versions, `version` is the newest that defines `t`, and it shows a row (link `link_on_top`). -/
def OnTop (history : List Past) (count version : Nat) (t : Int) : Prop :=
  version < count ∧ count ≤ history.length ∧
    (∃ past, history[version]? = some past ∧ Puts past ∧ Defines past t) ∧
    ∀ newer past, version < newer → newer < count → history[newer]? = some past → ¬ Defines past t

/-- No erase took the version, and it is the newest left that defines `t` (link `link_stands`). -/
def Stands (history : List Past) (version : Nat) (t : Int) : Prop :=
  (∃ past, history[version]? = some past ∧ Puts past ∧ past.left = .whole ∧ Defines past t) ∧
    ∀ newer past, version < newer → history[newer]? = some past → past.left ≠ .nothing → ¬ Defines past t

/-- `[lo, hi)` is a whole run of the instants at which `shown` holds. -/
def Run (shown : Int → Prop) (lo hi : Int) : Prop :=
  lo < hi ∧ (∀ t, lo ≤ t → t < hi → shown t) ∧ ¬ shown (lo - 1) ∧ ¬ shown hi

def AtBasis (history : List Past) (basis : Nat) (slice : Slice) : Prop :=
  Run (OnTop history basis slice.version) slice.lo slice.hi

def AtHead (history : List Past) (slice : Slice) : Prop := Run (Stands history slice.version) slice.lo slice.hi

/-- No erase after the basis reached the version: it is not gone, and where it shows a row nothing was taken from it. An
erase of the basis can have emptied it before. -/
def Untouched (past : Past) : Prop := past.left ≠ .nothing ∧ (Puts past → past.left = .whole)

theorem an_untouched_version_stands_on_top {history : List Past} (untouched : ∀ past, past ∈ history → Untouched past)
    (version : Nat) (t : Int) : OnTop history history.length version t ↔ Stands history version t := by
  constructor
  · rintro ⟨_, _, ⟨past, found, puts, defines⟩, newest⟩
    refine ⟨⟨past, found, puts, (untouched past (List.mem_of_getElem? found)).2 puts, defines⟩, fun newer other above at_ _ => ?_⟩
    obtain ⟨inside, _⟩ := List.getElem?_eq_some_iff.mp at_
    exact newest newer other above inside at_
  · rintro ⟨⟨past, found, puts, _, defines⟩, newest⟩
    obtain ⟨inside, _⟩ := List.getElem?_eq_some_iff.mp found
    refine ⟨inside, Nat.le_refl _, ⟨past, found, puts, defines⟩, fun newer other above _ at_ => ?_⟩
    exact newest newer other above at_ (untouched other (List.mem_of_getElem? at_)).1

/-- A row with no edit and no erase after the basis shows the same slices at both cuts. -/
theorem an_untouched_row_shows_the_same {history : List Past} {basis : Nat} (unedited : history.length = basis)
    (untouched : ∀ past, past ∈ history → Untouched past) (slice : Slice) :
    AtBasis history basis slice ↔ AtHead history slice := by
  have same : OnTop history basis slice.version = Stands history slice.version := by
    subst unedited
    exact funext fun t => propext (an_untouched_version_stands_on_top untouched slice.version t)
  unfold AtBasis AtHead
  rw [same]

section Table

variable {K : Type}

/-- The rows of the basis: the slices that the first versions of each key show. -/
def before (history : K → List Past) (basis : K → Nat) (row : K × Slice) : Prop :=
  AtBasis (history row.1) (basis row.1) row.2

/-- The rows of the predecessor. -/
def after (history : K → List Past) (row : K × Slice) : Prop := AtHead (history row.1) row.2

/-- What the parts of RTDB around `row_changes` give. `StoredHistory.sources` builds it from the log and from what the
reads of the predecessor return:

* `untouched`: the change index names every key at the guard's places that an edit or an erase after the basis reached.
* `given`: each slice that `row_changes` answers is handed to the judge under its key.
* `expiring`: the seek of `rows_that_expired` holds every selected row that the predecessor shows, that was live at the clock
  of the basis and that ended by the commit.
* `stored`: the seek of `Predecessor::visible` holds every selected row that the predecessor shows. -/
structure Sources (reading : Reading (K × Slice)) (select : Select (K × Slice)) (read clock commit : Int) (since : Nat)
    (wholesale redacted : Option Nat) (history : K → List Past) (basis : K → Nat) (named : K → Prop)
    (pictured : K → Slice → Prop) (images : Nat × (K × Slice) → Prop) (expiring stored : K × Slice → Prop) : Prop where
  untouched : NoneAfter wholesale since → NoneAfter redacted since → ∀ key, ¬ named key →
    (history key).length = basis key ∧ ∀ past, past ∈ history key → Untouched past
  given : ∀ key slice, named key → pictured key slice → ∃ at_, images (at_, (key, slice)) ∧ since < at_
  expiring : ∀ row, after history row → reading.holds select read row → ¬ reading.dead clock row →
    reading.dead commit row → expiring row
  stored : ∀ instant, select = .present instant → ∀ row, after history row → ¬ reading.dead commit row →
    reading.holds select read row ∨ reading.holds select commit row → stored row

/-- **The evidence of a guard, from the contract of `row_changes`** (`steps`, link `steps_from_the_contract`). -/
theorem evidence {reading : Reading (K × Slice)} {select : Select (K × Slice)} {read clock commit : Int} {since : Nat}
    {wholesale redacted : Option Nat} {history : K → List Past} {basis : K → Nat} {named : K → Prop}
    {pictured : K → Slice → Prop} {images : Nat × (K × Slice) → Prop} {expiring stored : K × Slice → Prop}
    (steps : ∀ key, named key → OnlyImagesMoved (AtBasis (history key) (basis key)) (AtHead (history key)) (pictured key))
    (sources : Sources reading select read clock commit since wholesale redacted history basis named pictured images
      expiring stored) :
    Evidence reading select read clock commit since wholesale redacted (before history basis) (after history) images
      expiring stored := by
  refine ⟨fun whole told => ⟨?_, ?_⟩, fun row _ stays => sources.expiring row stays, sources.stored⟩
  · rintro ⟨key, slice⟩ was gone
    by_cases found : named key
    · exact sources.given key slice found ((steps key found).1 slice was gone)
    · have ⟨unedited, left⟩ := sources.untouched whole told key found
      exact absurd ((an_untouched_row_shows_the_same unedited left slice).mp was) gone
  · rintro ⟨key, slice⟩ stands fresh
    by_cases found : named key
    · exact sources.given key slice found ((steps key found).2 slice stands fresh)
    · have ⟨unedited, left⟩ := sources.untouched whole told key found
      exact absurd ((an_untouched_row_shows_the_same unedited left slice).mpr stands) fresh

end Table

/-- Control: an erase after the basis makes no edit, so a history that is judged by its edits alone hides it. The one
version of this row shows at the basis and not at the head, and no edit follows it. -/
theorem an_erase_changes_a_row_without_an_edit :
    let history : List Past := [⟨0, 9, true, false, .empty⟩]
    history.length = 1 ∧ AtBasis history 1 ⟨0, 9, 0⟩ ∧ ¬ AtHead history ⟨0, 9, 0⟩ := by
  refine ⟨rfl, ⟨by decide, fun t low high => ?_, ?_, ?_⟩, ?_⟩
  · refine ⟨by decide, by decide, ⟨_, rfl, ⟨rfl, rfl⟩, Or.inr ⟨low, high⟩⟩, fun newer _ above below => ?_⟩
    exact absurd below (by simp only at above; omega)
  · rintro ⟨_, _, ⟨past, found, _, defines⟩, _⟩
    cases (Option.some.inj found)
    rcases defines with erased | ⟨low, _⟩
    · exact absurd erased (by decide)
    · exact absurd low (by decide)
  · rintro ⟨_, _, ⟨past, found, _, defines⟩, _⟩
    cases (Option.some.inj found)
    rcases defines with erased | ⟨_, high⟩
    · exact absurd erased (by decide)
    · exact absurd high (by decide)
  · rintro ⟨_, inside, _, _⟩
    obtain ⟨⟨past, found, _, whole, _⟩, _⟩ := inside 0 (by decide) (by decide)
    cases (Option.some.inj found)
    exact absurd whole (by decide)

#print axioms an_untouched_row_shows_the_same
#print axioms evidence
#print axioms an_erase_changes_a_row_without_an_edit

end RTDB.Transaction.RowHistory
