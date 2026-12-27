set_option autoImplicit false

/-!
# Pages read from a cursor

One law for a read that is answered in pages, whatever the rows, the cursor and the order. `rest c` is the unbounded
read from the cursor `c`. A page `Continues` that read when its rows, followed by what its own cursor still reads, are
the rest from the cursor it was asked from. A page has a next cursor or it says that there is no more.

* `pages_join`: the rows of a chain of pages, followed by what is left, are the unbounded read.
* `filter_splits` gives the premise `Continues` for the rows between two stops.
* `same_rows` makes two strictly ordered lists with the same members one list.

This law is RTDB's. It names no log, keeper or image.

Lean was not run on this file.
-/

namespace RTDB.Read.PageCursor

variable {R C : Type}

/-- One page: its rows, and where the read goes on. `none` says that there is no more. -/
structure Page (R C : Type) where
  rows : List R
  next : Option C

/-- What a read still owes. -/
def remaining (rest : C → List R) : Option C → List R
  | none => []
  | some c => rest c

/-- The page answers the read from `at_`: it leaves out nothing between its rows and its next cursor. -/
def Continues (rest : C → List R) (at_ : C) (p : Page R C) : Prop :=
  p.rows ++ remaining rest p.next = rest at_

/-- Pages that are each asked for at the cursor of the one before. -/
inductive Chain (rest : C → List R) : Option C → List (Page R C) → Option C → Prop
  | stay (at_ : Option C) : Chain rest at_ [] at_
  | turn {at_ : C} {p : Page R C} {later : List (Page R C)} {last : Option C}
      (continues : Continues rest at_ p) (onward : Chain rest p.next later last) :
      Chain rest (some at_) (p :: later) last

/-- The rows a reader was given, in the order of its pages. -/
def given (pages : List (Page R C)) : List R := pages.flatMap Page.rows

theorem given_cons (p : Page R C) (later : List (Page R C)) : given (p :: later) = p.rows ++ given later := by
  simp [given]

variable {rest : C → List R} {start last : Option C} {pages : List (Page R C)}

/-- The rows given, followed by what is left, are the unbounded read. -/
theorem pages_join (chain : Chain rest start pages last) :
    given pages ++ remaining rest last = remaining rest start := by
  induction chain with
  | stay => rfl
  | turn continues _ joined =>
    rw [given_cons, List.append_assoc, joined]
    exact continues

/-! ### Pages of a list -/

/-- The rows between two stops, then those past the second, are those past the first. `p` holds of the rows past the
cursor that was asked, and `q` of those past the next one. -/
theorem filter_splits {p q : R → Bool} : ∀ {l : List R}, (l.Pairwise fun a b => q a = true → q b = true) →
    (∀ r, r ∈ l → q r = true → p r = true) → (l.filter fun r => p r && !q r) ++ l.filter q = l.filter p
  | [], _, _ => rfl
  | x :: tail, divides, onward => by
    have parts := List.pairwise_cons.mp divides
    cases beyond : q x with
    | false =>
      have joined := filter_splits parts.2 fun r member => onward r (List.mem_cons_of_mem _ member)
      cases asked : p x with
      | true => simpa [List.filter_cons, beyond, asked] using joined
      | false => simpa [List.filter_cons, beyond, asked] using joined
    | true =>
      have all : ∀ r, r ∈ x :: tail → q r = true := by
        intro r member
        rcases List.mem_cons.mp member with same | later
        · rw [same]
          exact beyond
        · exact parts.1 r later beyond
      have nothing : ((x :: tail).filter fun r => p r && !q r) = [] :=
        List.filter_eq_nil_iff.mpr fun r member taken => by simp [all r member] at taken
      rw [nothing, List.nil_append]
      exact List.filter_congr fun r member => (all r member).trans (onward r member (all r member)).symm

/-- Two strictly ordered lists of the same rows are one list. -/
theorem same_rows {before : R → R → Prop} (asymmetric : ∀ a b, before a b → ¬ before b a) :
    ∀ (l m : List R), l.Pairwise before → m.Pairwise before → (∀ r, r ∈ l ↔ r ∈ m) → l = m
  | [], [], _, _, _ => rfl
  | [], y :: _, _, _, same => absurd ((same y).mpr List.mem_cons_self) List.not_mem_nil
  | x :: _, [], _, _, same => absurd ((same x).mp List.mem_cons_self) List.not_mem_nil
  | x :: xs, y :: ys, left, right, same => by
    have ls := List.pairwise_cons.mp left
    have rs := List.pairwise_cons.mp right
    have heads : x = y := by
      rcases List.mem_cons.mp ((same x).mp List.mem_cons_self) with equal | later
      · exact equal
      · rcases List.mem_cons.mp ((same y).mpr List.mem_cons_self) with equal | after
        · exact equal.symm
        · exact absurd (ls.1 y after) (asymmetric y x (rs.1 x later))
    subst heads
    have tails : xs = ys := same_rows asymmetric xs ys ls.2 rs.2 fun r => by
      constructor
      · intro member
        rcases List.mem_cons.mp ((same r).mp (List.mem_cons_of_mem _ member)) with equal | later
        · subst equal
          exact absurd (ls.1 _ member) (asymmetric _ _ (ls.1 _ member))
        · exact later
      · intro member
        rcases List.mem_cons.mp ((same r).mpr (List.mem_cons_of_mem _ member)) with equal | later
        · subst equal
          exact absurd (rs.1 _ member) (asymmetric _ _ (rs.1 _ member))
        · exact later
    rw [tails]

/-! ## Controls -/

namespace Controls

/-- The cursor of a page passed a row that the page does not hold. -/
theorem a_skipped_row_does_not_continue :
    ¬ Continues (fun c : Nat => ([1, 2, 3] : List Nat).drop c) 0 ⟨[1], some 2⟩ := by
  show ¬ ([1] ++ ([1, 2, 3] : List Nat).drop 2 = ([1, 2, 3] : List Nat).drop 0)
  decide

/-- The cursor of a page is before a row that the page holds, so the next page gives it again. -/
theorem a_repeated_row_does_not_continue :
    ¬ Continues (fun c : Nat => ([1, 2, 3] : List Nat).drop c) 0 ⟨[1, 2], some 1⟩ := by
  show ¬ ([1, 2] ++ ([1, 2, 3] : List Nat).drop 1 = ([1, 2, 3] : List Nat).drop 0)
  decide

/-- A page that was cut at its limit says that there is no more. -/
theorem a_cut_page_is_not_the_last :
    ¬ Continues (fun c : Nat => ([1, 2, 3] : List Nat).drop c) 0 ⟨[1], none⟩ := by
  show ¬ ([1] ++ ([] : List Nat) = ([1, 2, 3] : List Nat).drop 0)
  decide

end Controls

end RTDB.Read.PageCursor
