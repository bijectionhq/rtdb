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

A sleeping member does that work in a wake. Its instants lie one period apart (`deadline::until_instant`), and
`erases_before_one_instant_share_it` says that all erases that are ready before the same instant wait for that one. So the
period bounds the wakes, and `a_share_starts_within_a_period` bounds the wait.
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
  cases regular <;> cases driven <;> simp only [nextReview, nextStop, ite_true, ite_false, Bool.false_eq_true] <;>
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

/-- `deadline::until_instant`: the wait from `after` to the next time at `phase` within a period. -/
def untilInstant (after phase period : Nat) : Nat :=
  if after % period ≤ phase then phase - after % period else period - after % period + phase

/-- The work of a member starts less than one period after the erase is ready for it. -/
theorem a_share_starts_within_a_period (after : Nat) {phase period : Nat} (inside : phase < period) :
    untilInstant after phase period < period := by
  have rest := Nat.mod_lt after (Nat.zero_lt_of_lt inside)
  unfold untilInstant
  generalize after % period = past at *
  split <;> omega

/-- The wait ends at an instant of the member. -/
theorem the_wait_ends_at_an_instant (after : Nat) {phase period : Nat} (inside : phase < period) :
    (after + untilInstant after phase period) % period = phase := by
  have rest := Nat.mod_lt after (Nat.zero_lt_of_lt inside)
  have whole := Nat.div_add_mod after period
  unfold untilInstant
  split
  · have same : after + (phase - after % period) = period * (after / period) + phase := by omega
    rw [same, Nat.mul_add_mod, Nat.mod_eq_of_lt inside]
  · have same : after + (period - after % period + phase) = period * (after / period) + (period + phase) := by omega
    rw [same, Nat.mul_add_mod, Nat.add_mod_left, Nat.mod_eq_of_lt inside]

/-- Two different instants of one member lie at least one period apart. -/
theorem instants_lie_a_period_apart {first second period : Nat} (same : second % period = first % period)
    (before : first < second) : first + period ≤ second := by
  have divides : period ∣ second - first := Nat.dvd_of_mod_eq_zero (Nat.sub_mod_eq_zero_of_mod_eq same)
  have := Nat.le_of_dvd (by omega) divides
  omega

/-- **One wake for all of them.** An erase that is ready no later than the instant another one waits for waits for the same
instant. -/
theorem erases_before_one_instant_share_it {first second phase period : Nat} (inside : phase < period)
    (after : first ≤ second) (ready : second ≤ first + untilInstant first phase period) :
    second + untilInstant second phase period = first + untilInstant first phase period := by
  have one := the_wait_ends_at_an_instant first inside
  have other := the_wait_ends_at_an_instant second inside
  have near := a_share_starts_within_a_period first inside
  have far := a_share_starts_within_a_period second inside
  rcases Nat.lt_trichotomy (second + untilInstant second phase period) (first + untilInstant first phase period) with
    early | same | late
  · have := instants_lie_a_period_apart (one.trans other.symm) early
    omega
  · exact same
  · have := instants_lie_a_period_apart (other.trans one.symm) late
    omega

/-- **Without common instants each erase costs a wake.** Two erases that are ready at 5 and at 7 start at two times if each
only waits a fixed while. With instants at 3 of every 12 both start at 15. -/
theorem a_fixed_wait_wakes_once_for_each_erase :
    (5 : Nat) + 1 ≠ 7 + 1 ∧ 5 + untilInstant 5 3 12 = 15 ∧ 7 + untilInstant 7 3 12 = 15 := by decide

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
