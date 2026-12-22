import Std

/-!
# A missed deadline is never hidden

An erase has a legal deadline. Finishing in time needs the store, the key home and the scheduler, which this code does
not decide. What it decides is that a miss is reported: `deadline::pages` pages every visit that leaves the erase owed
within the margin, and `deadline::next_review` arms no review past the start of the margin.

`missed_deadline_was_paged` concludes that an erase still owed at every visit was paged no later than its deadline. Its
one timing premise is the scheduler's: a due is served within `gap` of its instant, and `gap` fits in the margin.

`work_is_driven_before_it_pages` says the same of the work that a quiet member still owes. It starts some time before the
paging, and `deadline::next_stop` lets no review wait past that start. An alert then means that the work did not help.
-/

namespace RTDB.Erase.Deadline

/-- `deadline::pages`: the start of paging, and the keeper's upper bound on now. An unread one pages. -/
def pages (start upper : Option Int) : Bool :=
  match start with
  | some start => match upper with
    | some upper => decide (start ≤ upper)
    | none => true
  | none => true

/-- `deadline::next_review`. -/
def nextReview (regular : Option Int) (start : Int) : Int :=
  match regular with
  | some next => if next ≤ start then next else start
  | none => start

theorem next_review_is_in_time (regular : Option Int) (start : Int) : nextReview regular start ≤ start := by
  unfold nextReview
  split
  · split <;> omega
  · exact Int.le_refl _

/-- `deadline::next_stop`. -/
def nextStop (driven : Bool) (start paging : Int) : Int := if driven then paging else start

/-- The stop at the start of the work arms no review later than the stop at the page alone would. So
`missed_deadline_was_paged` still holds of the visits that production arms. -/
theorem next_stop_keeps_the_page_in_time (regular : Option Int) (driven : Bool) {start paging : Int} (before : start ≤ paging) :
    nextReview regular (nextStop driven start paging) ≤ nextReview regular paging := by
  cases regular <;> cases driven <;> simp only [nextReview, nextStop, if_true, if_false, Bool.false_eq_true] <;>
    repeat' split
  all_goals omega

/-- A visit: when it ran, and the keeper's upper bound it read, absent where no round answered. -/
structure Visit where
  at_ : Int
  upper : Option Int

/-- A witnessed upper bound is never below the true time. -/
def Visit.Witnessed (v : Visit) : Prop := ∀ upper, v.upper = some upper → v.at_ ≤ upper

/-- A visit at or after the start of paging pages, with or without a witness. -/
theorem late_visit_pages {v : Visit} (witnessed : v.Witnessed) {start : Int} (late : start ≤ v.at_) :
    pages (some start) v.upper = true := by
  cases read : v.upper with
  | none => rfl
  | some upper =>
    have := witnessed upper read
    simp only [pages, decide_eq_true_eq]
    omega

/-- **A missed deadline was paged by then.** The visits leave the erase owed. Each arms the next through `nextReview`, the
scheduler serves it within `gap` of the armed instant, and time moves on between visits. -/
theorem missed_deadline_was_paged {visit : Nat → Visit} {regular : Nat → Option Int} {start deadline gap : Int}
    (witnessed : ∀ k, (visit k).Witnessed)
    (served : ∀ k, (visit k).at_ < start → (visit (k + 1)).at_ ≤ nextReview (regular k) start + gap)
    (forward : ∀ k, (visit k).at_ < (visit (k + 1)).at_)
    (begun : (visit 0).at_ ≤ start + gap) (margin : start + gap ≤ deadline) :
    ∃ k, (visit k).at_ ≤ deadline ∧ pages (some start) (visit k).upper = true := by
  have reached : ∀ n k : Nat, (visit k).at_ ≤ start + gap → start - (visit k).at_ ≤ (n : Int) →
      ∃ j, start ≤ (visit j).at_ ∧ (visit j).at_ ≤ start + gap := by
    intro n
    induction n with
    | zero => intro k within near; exact ⟨k, by omega, within⟩
    | succ n ih =>
      intro k within near
      by_cases late : start ≤ (visit k).at_
      · exact ⟨k, late, within⟩
      · have next := served k (by omega)
        have bound := next_review_is_in_time (regular k) start
        have moved := forward k
        exact ih (k + 1) (by omega) (by omega)
  obtain ⟨j, late, within⟩ := reached (start - (visit 0).at_).toNat 0 begun (by omega)
  exact ⟨j, by omega, late_visit_pages (witnessed j) late⟩

/-- **The work starts before the page.** The visits leave the erase owed and read the clock. Each arms the next through
`nextStop`, and the scheduler serves it within `gap` of the armed instant. Then one visit drives the member before any
page is due. -/
theorem work_is_driven_before_it_pages {ran upper : Nat → Int} {regular : Nat → Option Int} {start paging gap : Int}
    (witnessed : ∀ k, ran k ≤ upper k)
    (served : ∀ k, ran k < start →
      ran (k + 1) ≤ nextReview (regular k) (nextStop (pages (some start) (some (upper k))) start paging) + gap)
    (forward : ∀ k, ran k < ran (k + 1))
    (begun : ran 0 ≤ start + gap) (before : start < paging) (margin : start + gap < paging) :
    ∃ k, ran k < paging ∧ pages (some start) (some (upper k)) = true := by
  by_cases found : ∃ k, ran k < paging ∧ pages (some start) (some (upper k)) = true
  · exact found
  · obtain ⟨k, early, driven⟩ := missed_deadline_was_paged (visit := fun k => ⟨ran k, some (upper k)⟩) (regular := regular)
      (start := start) (deadline := paging - 1) (gap := gap)
      (by
        intro k bound read
        have same : upper k = bound := Option.some.inj read
        have := witnessed k
        change ran k ≤ bound
        omega)
      (by
        intro k early
        change ran k < start at early
        change ran (k + 1) ≤ nextReview (regular k) start + gap
        have next := served k early
        cases driven : pages (some start) (some (upper k)) with
        | true => exact absurd ⟨k, by omega, driven⟩ found
        | false =>
          rw [driven] at next
          exact next)
      forward begun (by omega)
    change ran k ≤ paging - 1 at early
    exact ⟨k, by omega, driven⟩

/-- **A review that stops at the page alone comes too late.** Before the start of the work, with no regular review, it is
armed at the page itself, where the visit that first drives the member also pages. -/
theorem a_review_that_stops_at_the_page_alone_drives_too_late :
    nextReview none 10 = 10 ∧ nextReview none (nextStop (pages (some 0) (some (-1))) 0 10) = 0 := by decide

/-- **A failed read that pages nothing hides a miss.** The keeper answers no round, and a rule that waits for one stays
silent past every deadline. -/
theorem a_silent_unread_clock_hides_a_miss :
    let silent : Option Int → Bool := fun upper => match upper with | some upper => decide (0 ≤ upper) | none => false
    silent none = false ∧ pages (some 0) none = true := by
  exact ⟨rfl, rfl⟩

end RTDB.Erase.Deadline
