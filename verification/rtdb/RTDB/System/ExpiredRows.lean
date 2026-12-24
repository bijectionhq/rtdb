import RTDB.System.Compose.StoredHistory

set_option autoImplicit false

/-!
# RTDB.System.ExpiredRows

A row past its lifetime is not shown.

A row can carry the instant at which its lifetime ends. A read finds the newest version of the row first and judges its
lifetime after that (`given`), so an expired version never lets an older one through. A read judges at the time of its cut,
or later (`Judged`).

* `no_expired_row_is_given`: a row that a read gives is alive at the instant of the judgement.
* `an_expired_row_stays_away`: once a cut has a time at or past the end of a version, no read at that cut or a later one
  gives this version.
* `a_live_row_is_given`: the judgement takes nothing else away.
* `a_sweep_changes_no_answer`: whether the sweep has removed an expired row makes no difference to a read at the time of the
  sweep or later.
* `a_page_gives_no_expired_row`: the same for a page of a server that folded the log.

## What the law does not say

The clock is the time of the cut, not the clock on the wall. A database that commits nothing keeps its newest cut, so a read
of it can still give a row whose lifetime ended since then. The next commit ends that, and the sweep of the row is one.
A read at an earlier cut gives the row as it was then. A client can also ask a typed read for the expired rows
(`Projection::admits_expired`), and an ERASE finds them: neither is a `given`.

## The premises

| Premise | What supplies it |
| --- | --- |
| `live` | Verus `expiry_live_at`, area `contributor_page`. |
| `Judged` | Verus `judged_at` for a scan. A typed read takes the time of its cut where it names no instant: source rule `row-expiry`. |
| `mono` | `JournalFacts.Grown.holds`: the time of a record is never below that of the record before it (U19). |
| That each read path asks | Source rule `row-expiry` for the typed paths, and the test named in TRACE.md. |

Lean was not run on this file.
-/

namespace RTDB.System.ExpiredRows

open RTDB.Read.VisibleWindow (Version)
open RTDB.Read.ServedPage (Page)
open RTDB.System.CommittedRead (told)
open RTDB.System.Compose.StoredHistory (live)

section
variable {R : Type}

/-- What a read gives of the row that it found, judged at `clock`. -/
def given (expires : R → Option Int) (clock : Int) : Option R → Option R
  | none => none
  | some row => if live (expires row) clock = true then some row else none

theorem given_iff {expires : R → Option Int} {clock : Int} {found : Option R} {row : R} :
    given expires clock found = some row ↔ found = some row ∧ live (expires row) clock = true := by
  cases found with
  | none => exact ⟨fun h => (nomatch h), fun h => (nomatch h.1)⟩
  | some held =>
    by_cases alive : live (expires held) clock = true
    · have same : given expires clock (some held) = some held := ite_eq_left alive
      rw [same]
      exact ⟨fun h => by cases h; exact ⟨rfl, alive⟩, fun h => h.1⟩
    · have none_ : given expires clock (some held) = none := ite_eq_right alive
      rw [none_]
      refine ⟨fun h => (nomatch h), fun h => ?_⟩
      obtain ⟨same, shown⟩ := h
      cases same
      exact absurd shown alive

/-- A lifetime that has not ended at an instant had not ended before it. -/
theorem live_before {expires : Option Int} {early late : Int} (order : early ≤ late)
    (alive : live expires late = true) : live expires early = true := by
  cases expires with
  | none => rfl
  | some last =>
    have after : late < last := of_decide_eq_true alive
    exact decide_eq_true (Int.lt_of_le_of_lt order after)

/-- **A row that a read gives is alive.** -/
theorem no_expired_row_is_given {expires : R → Option Int} {clock last : Int} {found : Option R} {row : R}
    (shown : given expires clock found = some row) (ends : expires row = some last) : clock < last := by
  have alive := (given_iff.mp shown).2
  rw [ends] at alive
  exact of_decide_eq_true alive

/-- The judgement takes nothing else away. -/
theorem a_live_row_is_given {expires : R → Option Int} {clock : Int} {row : R}
    (alive : live (expires row) clock = true) : given expires clock (some row) = some row :=
  given_iff.mpr ⟨rfl, alive⟩

/-- A read at `cut` judges no earlier than the time of that cut. -/
def Judged (times : Nat → Int) (cut : Nat) (clock : Int) : Prop := times cut ≤ clock

/-- **An expired row stays away.** The cut `first` has a time at or past the end of the row, and no read at that cut or a
later one gives it, whether or not a sweep has removed it. -/
theorem an_expired_row_stays_away {expires : R → Option Int} {times : Nat → Int}
    (mono : ∀ a b, a ≤ b → times a ≤ times b) {first cut : Nat} (later : first ≤ cut) {clock : Int}
    (judged : Judged times cut clock) {row : R} (ended : live (expires row) (times first) = false)
    (found : Option R) : given expires clock found ≠ some row := by
  intro shown
  have alive := live_before (Int.le_trans (mono first cut later) judged) (given_iff.mp shown).2
  rw [ended] at alive
  exact Bool.noConfusion alive

/-- What a sweep at `swept` leaves of a row: the row, or nothing where its lifetime had ended by then. -/
def Swept (expires : R → Option Int) (swept : Int) (before after : Option R) : Prop :=
  after = before ∨ (after = none ∧ ∀ row, before = some row → live (expires row) swept = false)

/-- **A sweep changes no answer.** -/
theorem a_sweep_changes_no_answer {expires : R → Option Int} {swept clock : Int} {before after : Option R}
    (step : Swept expires swept before after) (since : swept ≤ clock) :
    given expires clock after = given expires clock before := by
  rcases step with same | ⟨gone, dead⟩
  · rw [same]
  · rw [gone]
    cases held : before with
    | none => rfl
    | some row =>
      have ended : ¬ live (expires row) clock = true := fun alive => by
        have still := live_before since alive
        rw [dead row held] at still
        exact Bool.noConfusion still
      exact (ite_eq_right ended : given expires clock (some row) = none).symm

end

/-- **A page gives no expired row, and it gives each live row that it holds.** `found` is what the page tells of the key at an
instant, which `CommittedRead.a_page_shows_the_committed_rows` equates with the committed rows of its cut. -/
theorem a_page_gives_no_expired_row {K V : Type} [DecidableEq K] {expires : Version V → Option Int} {times : Nat → Int}
    (mono : ∀ a b, a ≤ b → times a ≤ times b) {page : Page K V} {hide : K → Version V → Bool} {k : K} {t clock : Int}
    (judged : Judged times page.cut clock) {row : Version V} :
    given expires clock (told page hide k t) = some row ↔
      told page hide k t = some row ∧ live (expires row) clock = true ∧
        ∀ first, first ≤ page.cut → live (expires row) (times first) = true := by
  constructor
  · intro shown
    obtain ⟨found, alive⟩ := given_iff.mp shown
    exact ⟨found, alive, fun first below => live_before (Int.le_trans (mono first page.cut below) judged) alive⟩
  · intro held
    exact given_iff.mpr ⟨held.1, held.2.1⟩

end RTDB.System.ExpiredRows
