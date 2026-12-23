import RTDB.Query.Semantics

set_option autoImplicit false

/-!
# Work that is cut by key

The executor cuts large inputs into parts by some bits of the hash of a key, runs an operator on each part and puts the
answers one after the other. That answers the whole input when rows that the operator reads together share a part.
`Divides` states it once for every operator of two inputs, and each operator proves it once:

* a hash join, with the rows its kind keeps (`join_divides`);
* `INTERSECT`, `EXCEPT` and their `ALL` forms, and `DISTINCT` as an operator that ignores its second input
  (`set_divides`, `distinct_divides`), because how often each row is in the answer depends on how often that row is in
  each input (`counted_divides`);
* `GROUP BY` (`groups_divide`), whatever the aggregate, because a part holds the rows of a group in their input order.

A part that is still too large is cut again by other bits. `divides_again` says that this answers the same.
Verus area `hash_split` proves that production assigns a part by the hash alone and reads each part once.
-/

namespace RTDB.Query.Splits

open RTDB.Query.Relational
open RTDB.Query.Semantics

variable {α β γ κ : Type} [DecidableEq κ]

/-- The rows of one part, in input order. -/
def part (key : α → κ) (p : κ) (rows : List α) : List α := rows.filter fun a => decide (key a = p)

/-- Running `op` part by part answers `op`, for every list of parts that holds each row's own. -/
def Divides (op : List α → List β → List γ) (left : α → κ) (right : β → κ) : Prop :=
  ∀ (parts : List κ), parts.Nodup → ∀ (l : List α) (r : List β), (∀ a ∈ l, left a ∈ parts) →
    (∀ b ∈ r, right b ∈ parts) → (parts.flatMap fun p => op (part left p l) (part right p r)).Perm (op l r)

theorem join_divides (keeps tracks : Bool) (on : α → β → Truth) (left : α → κ) (right : β → κ)
    (same : ∀ a b, admits (on a b) = true → right b = left a) : Divides (hashed keeps tracks on) left right :=
  fun parts nodup l r insideLeft insideRight =>
    parts_are_the_join left right on same parts nodup keeps tracks l r insideLeft insideRight

/-! ## Operators that count copies -/

section Counted

variable [DecidableEq α]

theorem count_part (key : α → κ) (p : κ) (rows : List α) (x : α) :
    (part key p rows).count x = if key x = p then rows.count x else 0 := by
  unfold part
  by_cases h : key x = p
  · rw [ite_eq_left h, List.count_filter (by simp [h])]
  · rw [ite_eq_right h]
    exact List.count_eq_zero.mpr fun m => h (of_decide_eq_true (List.mem_filter.mp m).2)

private theorem one_part_counts (f : κ → Nat) (q : κ) (elsewhere : ∀ p, p ≠ q → f p = 0) :
    ∀ parts : List κ, parts.Nodup → (parts.map f).sum = if q ∈ parts then f q else 0
  | [], _ => by simp
  | p :: parts, nodup => by
    have nodup := List.nodup_cons.mp nodup
    rw [List.map_cons, List.sum_cons, one_part_counts f q elsewhere parts nodup.2]
    by_cases h : p = q
    · subst h
      rw [ite_eq_right nodup.1, ite_eq_left List.mem_cons_self, Nat.add_zero]
    · rw [elsewhere p h, Nat.zero_add]
      by_cases m : q ∈ parts
      · rw [ite_eq_left m, ite_eq_left (List.mem_cons_of_mem p m)]
      · rw [ite_eq_right m, ite_eq_right fun k => (List.mem_cons.mp k).elim (fun e => h e.symm) m]

/-- An operator divides if the copies of a row in its answer depend on the copies of that row in each input alone. -/
theorem counted_divides (op : List α → List α → List α) (copies : Nat → Nat → Nat) (nothing : copies 0 0 = 0)
    (counts : ∀ l r x, (op l r).count x = copies (l.count x) (r.count x)) (key : α → κ) : Divides op key key := by
  intro parts nodup l r insideLeft insideRight
  refine List.perm_iff_count.mpr fun x => ?_
  have each : ∀ p, (op (part key p l) (part key p r)).count x =
      if key x = p then copies (l.count x) (r.count x) else 0 := by
    intro p
    rw [counts, count_part, count_part]
    by_cases h : key x = p
    · rw [ite_eq_left h, ite_eq_left h, ite_eq_left h]
    · rw [ite_eq_right h, ite_eq_right h, ite_eq_right h, nothing]
  rw [List.count_flatMap, counts]
  show (parts.map fun p => (op (part key p l) (part key p r)).count x).sum = _
  rw [funext each, one_part_counts _ (key x) (fun p h => ite_eq_right fun e => h e.symm) parts nodup,
    ite_eq_left (rfl : key x = key x)]
  by_cases m : key x ∈ parts
  · rw [ite_eq_left m]
  · rw [ite_eq_right m, List.count_eq_zero.mpr fun h => m (insideLeft x h),
      List.count_eq_zero.mpr fun h => m (insideRight x h), nothing]

private theorem count_of_nodup {rows : List α} (nodup : rows.Nodup) (x : α) :
    rows.count x = if x ∈ rows then 1 else 0 := by
  by_cases m : x ∈ rows
  · rw [ite_eq_left m]
    exact Nat.le_antisymm (List.nodup_iff_count.mp nodup x) (List.count_pos_iff.mpr m)
  · rw [ite_eq_right m]
    exact List.count_eq_zero.mpr m

private theorem member_counts (rows : List α) (x : α) : x ∈ rows ↔ rows.count x ≠ 0 :=
  List.count_pos_iff.symm.trans Nat.pos_iff_ne_zero

theorem distinct_divides (key : α → κ) : Divides (fun l _ : List α => distinct l) key key := by
  refine counted_divides _ (fun n _ => if n ≠ 0 then 1 else 0) rfl (fun l _ x => ?_) key
  rw [count_of_nodup (distinct_nodup l)]
  simp only [mem_distinct, member_counts l x]

theorem intersect_divides (key : α → κ) : Divides (intersect (α := α)) key key := by
  refine counted_divides _ (fun n m => if n ≠ 0 ∧ m ≠ 0 then 1 else 0) rfl (fun l r x => ?_) key
  rw [count_of_nodup (by unfold intersect; exact distinct_nodup _)]
  simp only [mem_intersect, member_counts l x, member_counts r x]

theorem except_divides (key : α → κ) : Divides (except (α := α)) key key := by
  refine counted_divides _ (fun n m => if n ≠ 0 ∧ ¬ m ≠ 0 then 1 else 0) rfl (fun l r x => ?_) key
  rw [count_of_nodup (by unfold except; exact distinct_nodup _)]
  simp only [mem_except, member_counts l x, member_counts r x]

theorem intersectAll_divides (key : α → κ) : Divides (intersectAll (α := α)) key key :=
  counted_divides _ min rfl (fun l r x => count_intersectAll x l r) key

theorem exceptAll_divides (key : α → κ) : Divides (exceptAll (α := α)) key key :=
  counted_divides _ (· - ·) rfl (fun l r x => count_exceptAll x l r) key

end Counted

/-! ## Groups -/

theorem flatMap_perm {δ ε : Type} {f g : δ → List ε} : ∀ rows : List δ, (∀ a ∈ rows, (f a).Perm (g a)) →
    (rows.flatMap f).Perm (rows.flatMap g)
  | [], _ => List.Perm.refl _
  | a :: rows, h => by
    rw [List.flatMap_cons, List.flatMap_cons]
    exact (h a List.mem_cons_self).append (flatMap_perm rows fun b m => h b (List.mem_cons_of_mem a m))

/-- Grouping each part answers the grouping, for any aggregate: the part of a group holds all its rows, in order. -/
theorem groups_divide {σ : Type} [DecidableEq σ] (key : α → σ) (agg : List α → γ) (hash : σ → κ) (parts : List κ)
    (nodup : parts.Nodup) (l : List α) (inside : ∀ a ∈ l, hash (key a) ∈ parts) :
    (parts.flatMap fun p => groups key agg (part (fun a => hash (key a)) p l)).Perm (groups key agg l) := by
  let whole : σ → σ × γ := fun k => (k, agg (l.filter fun a => decide (key a = k)))
  have keys : ∀ p, (part (fun a => hash (key a)) p l).map key = part hash p (l.map key) := by
    intro p
    unfold part
    rw [List.filter_map]
    try rfl
  have each : ∀ p, groups key agg (part (fun a => hash (key a)) p l) = (distinct (part hash p (l.map key))).map whole := by
    intro p
    unfold groups
    rw [keys p]
    refine List.map_congr_left fun k m => ?_
    have here : hash k = p := of_decide_eq_true (List.mem_filter.mp ((mem_distinct k _).mp m)).2
    have rows : (part (fun a => hash (key a)) p l).filter (fun a => decide (key a = k)) =
        l.filter fun a => decide (key a = k) := by
      unfold part
      rw [List.filter_filter]
      refine List.filter_congr fun a _ => ?_
      by_cases h : key a = k
      · simp [h, here]
      · simp [h]
    show (k, agg _) = (k, agg _)
    rw [rows]
  rw [funext each, ← List.map_flatMap]
  exact (distinct_divides hash parts nodup (l.map key) (l.map key)
    (fun k m => by obtain ⟨a, ha, rfl⟩ := List.mem_map.mp m; exact inside a ha)
    (fun k m => by obtain ⟨a, ha, rfl⟩ := List.mem_map.mp m; exact inside a ha)).map whole

/-! ## Cutting again -/

/-- Each part may be cut again by a second key, with parts of its own (`hash_split::Split::again`). -/
theorem divides_again {κ' : Type} [DecidableEq κ'] {op : List α → List β → List γ} {left : α → κ} {right : β → κ}
    {left' : α → κ'} {right' : β → κ'} (first : Divides op left right) (second : Divides op left' right')
    (parts : List κ) (nodup : parts.Nodup) (again : κ → List κ') (nodup' : ∀ p, (again p).Nodup) (l : List α)
    (r : List β) (insideLeft : ∀ a ∈ l, left a ∈ parts) (insideRight : ∀ b ∈ r, right b ∈ parts)
    (againLeft : ∀ a ∈ l, left' a ∈ again (left a)) (againRight : ∀ b ∈ r, right' b ∈ again (right b)) :
    (parts.flatMap fun p => (again p).flatMap fun q =>
      op (part left' q (part left p l)) (part right' q (part right p r))).Perm (op l r) := by
  refine (flatMap_perm parts fun p _ => ?_).trans (first parts nodup l r insideLeft insideRight)
  refine second (again p) (nodup' p) (part left p l) (part right p r) (fun a m => ?_) (fun b m => ?_)
  · have h := List.mem_filter.mp m
    rw [← of_decide_eq_true h.2]
    exact againLeft a h.1
  · have h := List.mem_filter.mp m
    rw [← of_decide_eq_true h.2]
    exact againRight b h.1

/-- Control: cut by something that equal keys do not share, a group is answered twice. -/
theorem a_split_group_is_two_groups :
    ¬ ([0, 1].flatMap fun p => groups (fun a : Nat × Nat => a.1) List.length
        (part (fun a : Nat × Nat => a.2) p [(7, 0), (7, 1)])).Perm
      (groups (fun a : Nat × Nat => a.1) List.length [(7, 0), (7, 1)]) := by
  intro h
  exact absurd h.length_eq (by decide)

/-! ## Axioms -/

#print axioms join_divides
#print axioms counted_divides
#print axioms distinct_divides
#print axioms intersect_divides
#print axioms except_divides
#print axioms intersectAll_divides
#print axioms exceptAll_divides
#print axioms groups_divide
#print axioms divides_again
#print axioms a_split_group_is_two_groups

end RTDB.Query.Splits
