/-!
# Where a test stops passing along a list

The laws of `rust/crates/storage-encoding/src/algebra/cut.rs`, which every ordered lookup calls (Verus area `algebra`).
A search ends beside a boundary on any items. On items that `Descends` admits, that boundary is the one cut.
-/

namespace RTDB.Algebra

variable {α : Type}

/-- An item that passes has only passing items before it. -/
def Descends (passes : α → Bool) (items : List α) : Prop :=
  ∀ (i j : Nat) (hi : i < items.length) (hj : j < items.length),
    i < j → passes items[j] = true → passes items[i] = true

/-- The item before `stop` passes and the item at `stop` does not. -/
def Boundary (passes : α → Bool) (items : List α) (stop : Nat) : Prop :=
  stop ≤ items.length ∧
  (0 < stop → ∀ h : stop - 1 < items.length, passes items[stop - 1] = true) ∧
  (∀ h : stop < items.length, passes items[stop] = false)

/-- Exactly the items before `stop` pass. -/
def Cut (passes : α → Bool) (items : List α) (stop : Nat) : Prop :=
  stop ≤ items.length ∧ ∀ (i : Nat) (h : i < items.length), passes items[i] = true ↔ i < stop

/-- On ordered items a boundary is the cut. -/
theorem boundary_cuts {passes : α → Bool} {items : List α} {stop : Nat}
    (ordered : Descends passes items) (boundary : Boundary passes items stop) : Cut passes items stop := by
  refine ⟨boundary.1, fun i h => ⟨fun held => ?_, fun early => ?_⟩⟩
  · rcases Nat.lt_or_ge i stop with early | late
    · exact early
    · exfalso
      have inside : stop < items.length := Nat.lt_of_le_of_lt late h
      have fails : passes items[stop] = false := boundary.2.2 inside
      rcases Nat.eq_or_lt_of_le late with same | later
      · subst same
        exact absurd (held.symm.trans fails) (by decide)
      · exact absurd ((ordered stop i inside h later held).symm.trans fails) (by decide)
  · have positive : 0 < stop := Nat.lt_of_le_of_lt (Nat.zero_le i) early
    have last : stop - 1 < items.length := by
      have within := boundary.1
      omega
    have held := boundary.2.1 positive last
    rcases Nat.eq_or_lt_of_le (Nat.le_sub_one_of_lt early) with same | before
    · subst same
      exact held
    · exact ordered i (stop - 1) h last before held

/-- There is one cut, so the way it was searched decides nothing. -/
theorem one_cut {passes : α → Bool} {items : List α} {a b : Nat}
    (first : Cut passes items a) (second : Cut passes items b) : a = b := by
  rcases Nat.lt_trichotomy a b with less | same | more
  · have inside : a < items.length := Nat.lt_of_lt_of_le less second.1
    exact absurd ((first.2 a inside).mp ((second.2 a inside).mpr less)) (Nat.lt_irrefl a)
  · exact same
  · have inside : b < items.length := Nat.lt_of_lt_of_le more first.1
    exact absurd ((second.2 b inside).mp ((first.2 b inside).mpr more)) (Nat.lt_irrefl b)

/-- A cut never falls when its test admits more. -/
theorem cuts_rise {narrow wide : α → Bool} {items : List α} {a b : Nat}
    (first : Cut narrow items a) (second : Cut wide items b)
    (admits : ∀ item, narrow item = true → wide item = true) : a ≤ b := by
  rcases Nat.lt_or_ge b a with more | fine
  · have inside : b < items.length := Nat.lt_of_lt_of_le more first.1
    exact absurd ((second.2 b inside).mp (admits _ ((first.2 b inside).mpr more))) (Nat.lt_irrefl b)
  · exact fine

/-- The items before the cut are exactly the ones that pass. -/
theorem page_is_filter {passes : α → Bool} :
    ∀ (items : List α) (stop : Nat), Cut passes items stop → items.filter passes = items.take stop
  | [], _, _ => by simp
  | x :: xs, 0, cut => by
    have none_passes : ∀ a ∈ x :: xs, ¬ passes a = true := by
      intro a member held
      obtain ⟨i, h, rfl⟩ := List.getElem_of_mem member
      exact Nat.not_lt_zero i ((cut.2 i h).mp held)
    rw [List.filter_eq_nil_iff.mpr none_passes, List.take_zero]
  | x :: xs, n + 1, cut => by
    have head : passes x = true := (cut.2 0 (Nat.succ_pos _)).mpr (Nat.succ_pos n)
    have tail : Cut passes xs n :=
      ⟨Nat.le_of_succ_le_succ cut.1, fun i h =>
        ⟨fun held => Nat.lt_of_succ_lt_succ ((cut.2 (i + 1) (Nat.succ_lt_succ h)).mp held),
          fun early => (cut.2 (i + 1) (Nat.succ_lt_succ h)).mpr (Nat.succ_lt_succ early)⟩⟩
    rw [List.filter_cons_of_pos head, List.take_succ_cons, page_is_filter xs n tail]

/-- A page that stops at a cut and the page that starts there hold every item once. -/
theorem pages_join {passes : α → Bool} {items : List α} {stop : Nat} (cut : Cut passes items stop) :
    items.filter passes ++ items.drop stop = items := by
  rw [page_is_filter items stop cut, List.take_append_drop]

/-- Control: unordered items have two boundaries, so a boundary alone names no cut. -/
theorem unordered_items_have_two_boundaries :
    Boundary id [true, false, true] 1 ∧ Boundary id [true, false, true] 3 :=
  ⟨⟨by decide, fun _ _ => rfl, fun _ => rfl⟩, ⟨by decide, fun _ _ => rfl, fun h => absurd h (by decide)⟩⟩

end RTDB.Algebra
