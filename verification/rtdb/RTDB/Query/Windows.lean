import RTDB.Query.IndexBounds

set_option autoImplicit false

/-!
# Window functions, as laws of the query semantics

A window function gives each row a value read from the sorted rows of its partition.
`overPartition` is the answer for one sorted partition and `window` that of the operator.

* The operator keeps every row and its multiplicity (`window_rows`). Under a total order it turns equal bags into equal
  bags (`window_same`), so rewrites below it need only keep the bag.
* A selection on the partition key moves below the operator (`window_where`), because it keeps or drops whole
  partitions. Any other selection must stay above it (`a_row_selection_renumbers`).
* Rust sorts the input by partition and order, and reads a partition as the positions `[lower, upper)` of that one
  sorted run. `row_number_in_place`, `lead_in_place` and `lag_in_place` prove that `Aggregates.rowNumber`, `leadTarget`
  and `lagTarget` at those positions give the values here. Rust `window_target` computes them (Verus area and link
  area `window_target`).

That the sorted run holds each partition contiguously is a premise about `window.rs`, not linked.
A `LEAD` whose target passes the signed 64-bit range is refused (`Aggregates.leadRefused`). Values here are total.
-/

namespace RTDB.Query.Windows

open RTDB.Query.Relational
open RTDB.Query.Semantics
open RTDB.Query.Aggregates (rowNumber leadTarget lagTarget)
open RTDB.Repr.Layout.OrderedRead (Order)

/-! ## One sorted partition -/

section Partition

variable {α β γ : Type}

/-- Each row of a sorted partition with its value, which `value` reads from the partition and the row's position. -/
def overPartition (value : List α → Nat → γ) (part : List α) : List (α × γ) :=
  part.zipIdx.map fun x => (x.1, value part x.2)

theorem overPartition_rows (value : List α → Nat → γ) (part : List α) :
    (overPartition value part).map Prod.fst = part := by
  unfold overPartition
  rw [List.map_map]
  exact List.zipIdx_map_fst 0 part

/-- `ROW_NUMBER()`. -/
def rowNumberOf (_ : List α) (index : Nat) : Nat := rowNumber 0 index

private theorem numbered_prefix_from (part : List α) (start count : Nat) (test : Nat → Truth)
    (bound : ∀ place, admits (test (place + 1)) = true ↔ place < count) :
    select (fun x : α × Nat => test x.2)
        ((part.zipIdx start).map fun x => (x.1, x.2 + 1)) =
      ((part.take (count - start)).zipIdx start).map fun x => (x.1, x.2 + 1) := by
  induction part generalizing start with
  | nil => simp [select]
  | cons row rest ih =>
    have tail := ih (start + 1)
    unfold select at tail ⊢
    rw [List.zipIdx_cons, List.map_cons, List.filter_cons]
    by_cases inside : start < count
    · have kept := (bound start).mpr inside
      have more : count - start = (count - (start + 1)) + 1 := by omega
      rw [ite_eq_left kept, tail, more, List.take_succ_cons, List.zipIdx_cons, List.map_cons]
    · have dropped : ¬ admits (test (start + 1)) = true := fun h => inside ((bound start).mp h)
      rw [ite_eq_right dropped, tail]
      simp [show count - start = 0 by omega, show count - (start + 1) = 0 by omega]

/-- NUMBER-BOUND-1 supplies `bound` for the written comparison whenever the planner returns a limit.
Taking that many sorted rows before numbering preserves every retained occurrence and its number. -/
theorem row_number_prefix (part : List α) (count : Nat) (test : Nat → Truth)
    (bound : ∀ place, admits (test (place + 1)) = true ↔ place < count) :
    select (fun x : α × Nat => test x.2) (overPartition rowNumberOf part) =
      overPartition rowNumberOf (part.take count) := by
  simpa only [overPartition, rowNumberOf, rowNumber, Nat.sub_zero] using
    numbered_prefix_from part 0 count test bound

/-- Keeping the same payload from the wrong side of a tie still changes its row number. -/
theorem a_late_number_is_no_prefix :
    select (fun x : Nat × Nat => some (x.2 == 2)) (overPartition rowNumberOf [7, 7]) ≠
      overPartition rowNumberOf ([7, 7].take 1) := by
  decide

/-- `LEAD(column, offset)`: absent past the partition's end. -/
def leadOf (column : α → Option β) (offset : Nat) (part : List α) (index : Nat) : Option β :=
  (leadTarget part.length index offset).bind fun target => part[target]?.bind column

/-- `LAG(column, offset)`: absent before the partition's start. -/
def lagOf (column : α → Option β) (offset : Nat) (part : List α) (index : Nat) : Option β :=
  (lagTarget 0 index offset).bind fun target => part[target]?.bind column

/-! ### A partition inside the one sorted run -/

private theorem inside (before part after : List α) (index : Nat) (h : index < part.length) :
    (before ++ part ++ after)[before.length + index]? = part[index]? := by
  rw [List.append_assoc, List.getElem?_append_right (Nat.le_add_right _ _), Nat.add_sub_cancel_left,
    List.getElem?_append_left h]

theorem row_number_in_place (part : List α) (lower index : Nat) :
    rowNumber lower (lower + index) = rowNumberOf part index := by
  unfold rowNumberOf rowNumber
  omega

theorem lead_in_place (column : α → Option β) (offset : Nat) (before part after : List α) (index : Nat) :
    (leadTarget (before.length + part.length) (before.length + index) offset).bind
        (fun target => (before ++ part ++ after)[target]?.bind column) =
      leadOf column offset part index := by
  unfold leadOf leadTarget
  by_cases h : index + offset < part.length
  · have placed : before.length + index + offset < before.length + part.length := by omega
    rw [ite_eq_left placed, ite_eq_left h]
    show (before ++ part ++ after)[before.length + index + offset]?.bind column = part[index + offset]?.bind column
    rw [Nat.add_assoc, inside before part after (index + offset) h]
  · have placed : ¬ before.length + index + offset < before.length + part.length := by omega
    rw [ite_eq_right placed, ite_eq_right h]
    try rfl

theorem lag_in_place (column : α → Option β) (offset : Nat) (before part after : List α) (index : Nat)
    (row : index < part.length) :
    (lagTarget before.length (before.length + index) offset).bind
        (fun target => (before ++ part ++ after)[target]?.bind column) =
      lagOf column offset part index := by
  unfold lagOf lagTarget
  by_cases h : 0 + offset ≤ index
  · have placed : before.length + offset ≤ before.length + index := by omega
    have target : before.length + index - offset = before.length + (index - offset) := by omega
    have held : index - offset < part.length := by omega
    rw [ite_eq_left placed, ite_eq_left h]
    show (before ++ part ++ after)[before.length + index - offset]?.bind column = part[index - offset]?.bind column
    rw [target, inside before part after (index - offset) held]
  · have placed : ¬ before.length + offset ≤ before.length + index := by omega
    rw [ite_eq_right placed, ite_eq_right h]
    try rfl

end Partition

/-- A selection that splits a partition must stay above the window: below it, the kept row is numbered 1. -/
theorem a_row_selection_renumbers :
    select (fun x : Nat × Nat => some (x.1 == 2)) (overPartition rowNumberOf [1, 2]) = [(2, 2)] ∧
      overPartition rowNumberOf (select (fun r : Nat => some (r == 2)) [1, 2]) = [(2, 1)] := by
  decide

/-! ## The operator -/

section Operator

variable {α κ γ : Type} [DecidableEq κ]

/-- `OVER (PARTITION BY key ORDER BY order)`. -/
def window (order : Order α) (key : α → κ) (value : List α → Nat → γ) (rows : List α) : List (α × γ) :=
  (distinct (rows.map key)).flatMap fun k => overPartition value ((rowsOf key rows k).mergeSort order.le)

/-- A partitioned limit restarts at each key, using the same order as the unbounded window. -/
theorem window_number_prefix (order : Order α) (key : α → κ) (rows : List α)
    (count : Nat) (test : Nat → Truth)
    (bound : ∀ place, admits (test (place + 1)) = true ↔ place < count) :
    select (fun x : α × Nat => test x.2) (window order key rowNumberOf rows) =
      (distinct (rows.map key)).flatMap fun k =>
        overPartition rowNumberOf (((rowsOf key rows k).mergeSort order.le).take count) := by
  unfold window select
  rw [List.filter_flatMap]
  refine congrArg (fun f : κ → List (α × Nat) => (distinct (rows.map key)).flatMap f) ?_
  funext k
  exact row_number_prefix ((rowsOf key rows k).mergeSort order.le) count test bound

/-- The groups of some keys are together the rows that have one of them. -/
private theorem partitions (key : α → κ) (rows : List α) : ∀ ks : List κ, ks.Nodup →
    Same .bag (ks.flatMap (rowsOf key rows)) (rows.filter fun r => decide (key r ∈ ks))
  | [], _ => by
    have none_kept : rows.filter (fun r => decide (key r ∈ ([] : List κ))) = [] := by
      rw [List.filter_eq_nil_iff]
      intro r _ t
      exact absurd (of_decide_eq_true t) List.not_mem_nil
    exact Same.of_eq .bag none_kept.symm
  | k :: ks, nodup => by
    have parts := List.nodup_cons.mp nodup
    have here : (rows.filter fun r => decide (key r ∈ k :: ks)).filter (fun r => decide (key r = k)) =
        rowsOf key rows k := by
      unfold rowsOf
      rw [List.filter_filter]
      apply List.filter_congr
      intro r _
      show (decide (key r = k) && decide (key r ∈ k :: ks)) = decide (key r = k)
      by_cases e : key r = k
      · have found : key r ∈ k :: ks := by
          rw [e]
          exact List.mem_cons_self
        rw [decide_eq_true found, Bool.and_true]
      · rw [decide_eq_false e, Bool.false_and]
    have there : (rows.filter fun r => decide (key r ∈ k :: ks)).filter (fun r => !decide (key r = k)) =
        rows.filter fun r => decide (key r ∈ ks) := by
      rw [List.filter_filter]
      apply List.filter_congr
      intro r _
      show (!decide (key r = k) && decide (key r ∈ k :: ks)) = decide (key r ∈ ks)
      by_cases e : key r = k
      · have absent : ¬ key r ∈ ks := by
          rw [e]
          exact parts.1
        rw [decide_eq_true e, decide_eq_false absent]
        try rfl
      · by_cases m : key r ∈ ks
        · rw [decide_eq_false e, decide_eq_true m, decide_eq_true (List.mem_cons_of_mem k m)]
          try rfl
        · have absent : ¬ key r ∈ k :: ks := fun found => (List.mem_cons.mp found).elim e m
          rw [decide_eq_false e, decide_eq_false m, decide_eq_false absent]
          try rfl
    have split : Same .bag (rowsOf key rows k ++ rows.filter fun r => decide (key r ∈ ks))
        (rows.filter fun r => decide (key r ∈ k :: ks)) := by
      rw [← here, ← there]
      exact List.filter_append_perm (fun r => decide (key r = k)) (rows.filter fun r => decide (key r ∈ k :: ks))
    rw [List.flatMap_cons]
    exact (append_same (Same.refl .bag _) (partitions key rows ks parts.2)).trans split

/-- The window emits each input row once. -/
theorem window_rows (order : Order α) (key : α → κ) (value : List α → Nat → γ) (rows : List α) :
    Same .bag ((window order key value rows).map Prod.fst) rows := by
  have each : ∀ k, Same .bag ((overPartition value ((rowsOf key rows k).mergeSort order.le)).map Prod.fst)
      (rowsOf key rows k) := by
    intro k
    rw [overPartition_rows]
    exact List.mergeSort_perm _ order.le
  have whole : rows.filter (fun r => decide (key r ∈ distinct (rows.map key))) = rows := by
    rw [List.filter_eq_self]
    intro r hr
    exact decide_eq_true ((mem_distinct (key r) (rows.map key)).mpr (List.mem_map.mpr ⟨r, hr, rfl⟩))
  have parts := partitions key rows _ (distinct_nodup (rows.map key))
  rw [whole] at parts
  unfold window
  rw [List.map_flatMap]
  exact (flatMap_same (Same.refl .bag _) each).trans parts

/-- Equal bags have equal windows. `order` is total and antisymmetric: with ties left open, `ROW_NUMBER` would depend
on the order of the input. -/
theorem window_same (order : Order α) (key : α → κ) (value : List α → Nat → γ) {a b : List α}
    (h : Same .bag a b) :
    Same .bag (window order key value a) (window order key value b) := by
  have perm : a.Perm b := h
  unfold window
  refine flatMap_same (distinct_same (map_same key h).toMembers) fun k => ?_
  have members : Same .bag (rowsOf key a k) (rowsOf key b k) := perm.filter _
  have sorted : (rowsOf key a k).mergeSort order.le = (rowsOf key b k).mergeSort order.le :=
    RTDB.Query.IndexBounds.sort_same order members
  exact Same.of_eq .bag (congrArg (overPartition value) sorted)

omit [DecidableEq κ] in
/-- A selection on the key of a partitioned answer keeps the partitions whose key it admits. -/
private theorem select_partitions (key : α → κ) (p : κ → Truth) (answer : κ → List (α × γ))
    (carried : ∀ k, ∀ x ∈ answer k, key x.1 = k) :
    ∀ ks : List κ, select (fun x => p (key x.1)) (ks.flatMap answer) = (select p ks).flatMap answer
  | [] => rfl
  | k :: ks => by
    have rest := select_partitions key p answer carried ks
    rw [List.flatMap_cons, select_append, rest]
    by_cases h : admits (p k) = true
    · have whole : select (fun x => p (key x.1)) (answer k) = answer k := by
        unfold select
        rw [List.filter_eq_self]
        intro x hx
        show admits (p (key x.1)) = true
        rw [carried k x hx]
        exact h
      have kept : select p (k :: ks) = k :: select p ks := by
        unfold select
        rw [List.filter_cons]
        exact ite_eq_left h
      rw [whole, kept, List.flatMap_cons]
    · have nothing : select (fun x => p (key x.1)) (answer k) = [] := by
        unfold select
        rw [List.filter_eq_nil_iff]
        intro x hx t
        have t : admits (p (key x.1)) = true := t
        rw [carried k x hx] at t
        exact h t
      have dropped : select p (k :: ks) = select p ks := by
        unfold select
        rw [List.filter_cons]
        exact ite_eq_right h
      rw [nothing, dropped, List.nil_append]

/-- A selection on the partition key moves below the window. -/
theorem window_where (order : Order α) (key : α → κ) (value : List α → Nat → γ) (p : κ → Truth)
    (rows : List α) :
    Same .bag (select (fun x => p (key x.1)) (window order key value rows))
      (window order key value (select (fun r => p (key r)) rows)) := by
  let whole : κ → List (α × γ) := fun k => overPartition value ((rowsOf key rows k).mergeSort order.le)
  let kept : κ → List (α × γ) := fun k =>
    overPartition value ((rowsOf key (select (fun r => p (key r)) rows) k).mergeSort order.le)
  have carried : ∀ k, ∀ x ∈ whole k, key x.1 = k := by
    intro k x hx
    have found : x.1 ∈ (overPartition value ((rowsOf key rows k).mergeSort order.le)).map Prod.fst :=
      List.mem_map.mpr ⟨x, hx, rfl⟩
    rw [overPartition_rows] at found
    have member : x.1 ∈ rowsOf key rows k := (List.mergeSort_perm _ order.le).mem_iff.mp found
    exact of_decide_eq_true (List.mem_filter.mp member).2
  have above : select (fun x => p (key x.1)) (window order key value rows) =
      (select p (distinct (rows.map key))).flatMap whole :=
    select_partitions key p whole carried (distinct (rows.map key))
  have agree : (select p (distinct (rows.map key))).flatMap whole =
      (select p (distinct (rows.map key))).flatMap kept := by
    show ((select p (distinct (rows.map key))).map whole).flatten =
      ((select p (distinct (rows.map key))).map kept).flatten
    refine congrArg List.flatten (List.map_congr_left ?_)
    intro k hk
    exact congrArg (fun part => overPartition value (part.mergeSort order.le))
      (rowsOf_where key p rows (List.mem_filter.mp hk).2).symm
  have keys : select p (rows.map key) = (select (fun r => p (key r)) rows).map key :=
    RTDB.Query.Operators.select_project p key rows
  have below : Same .bag (select p (distinct (rows.map key)))
      (distinct ((select (fun r => p (key r)) rows).map key)) := by
    rw [← keys]
    exact distinct_where p (rows.map key)
  rw [above, agree]
  exact flatMap_same below fun _ => Same.refl .bag _

end Operator

#print axioms row_number_prefix
#print axioms a_late_number_is_no_prefix
#print axioms window_number_prefix
#print axioms lead_in_place
#print axioms lag_in_place
#print axioms a_row_selection_renumbers
#print axioms window_rows
#print axioms window_same
#print axioms window_where

end RTDB.Query.Windows
