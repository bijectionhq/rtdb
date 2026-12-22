import Std

/-!
# A missed deadline is never hidden

An erase has a legal deadline. Finishing in time needs the store, the key home and the scheduler, which this code does
not decide. What it decides is that a miss is reported: `deadline::pages` pages every visit that leaves the erase owed
within the margin, and `deadline::next_review` arms no review past the start of the margin.

`missed_deadline_was_paged` concludes that an erase still owed at every visit was paged no later than its deadline. Its
one timing premise is the scheduler's: a due is served within `gap` of its instant, and `gap` fits in the margin.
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

/-- **A failed read that pages nothing hides a miss.** The keeper answers no round, and a rule that waits for one stays
silent past every deadline. -/
theorem a_silent_unread_clock_hides_a_miss :
    let silent : Option Int → Bool := fun upper => match upper with | some upper => decide (0 ≤ upper) | none => false
    silent none = false ∧ pages (some 0) none = true := by
  exact ⟨rfl, rfl⟩

end RTDB.Erase.Deadline
