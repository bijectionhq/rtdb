import RTDB.Query.Operators
import RTDB.Query.Decorrelate

set_option autoImplicit false

/-!
# When a local rewrite is an equivalence of the whole query

An operator denotes a function on lists of rows, defined by `Relational`, `OuterJoin`, `Operators` and `Aggregates`.
A rewrite is a law about two such functions.
This module says how equal the two sides are, and which operators carry that equality upwards, so an operator or an
optimizer rule needs one local law and no proof about the plan around it.

* `Same .sequence` is equality of lists, `Same .bag` keeps each row's multiplicity and `Same .members` only the rows.
  Each implies the next (`Same.toBag`, `Same.toMembers`).
* Selection, projection, `UNION ALL`, correlated expansion and every join carry each mode (`select_same`, `map_same`,
  `append_same`, `flatMap_same`, `join_same`, `leftJoin_same`, `fullJoin_same`).
  The right side of a semi, anti or mark join matters only through its members (`semiJoin_same`, `antiJoin_same`,
  `markJoin_same`), so a `DISTINCT` there is redundant.
* `INTERSECT ALL` and `EXCEPT ALL` need both inputs as bags (`intersectAll_same`, `exceptAll_same`), because they
  count copies (`count_intersectAll`, `count_exceptAll`).
* `DISTINCT` turns equal members into equal bags (`distinct_same`), and an aggregate that ignores row order turns equal
  bags into one answer (`groups_same`). A sort by a total order turns equal bags into equal sequences
  (`IndexBounds.sort_same`).
* `LIMIT` carries equality of sequences only (`slice_needs_order`), so a rule that is an equality of bags must stay
  below a sort by a total order.

The rows are typed: a column list is a type, and a predicate reads a row.
Scalar evaluation is total here. A rule that changes which rows an expression reads must separately show that the
expression neither fails nor is volatile, as `rtdb-plan` `rules.rs` checks before it applies one.
Grouping and `DISTINCT` compare keys by `=`, so a key stands for its class under SQL equality
(`Relational.via_eq`), such as one zero for both.
-/

namespace RTDB.Query.Semantics

open RTDB.Query.Relational
open RTDB.Query.OuterJoin (leftJoin matchFor semiJoin antiJoin matched keepsMember standsFor takenAfter Preserved
  pushesInto conditionPushesInto JoinKind ApplyKind Needed probeOutput extendsProbe)

/-! ## Equality of answers -/

/-- What an observer of an answer can tell apart. -/
inductive Mode where
  | sequence
  | bag
  | members

/-- Two answers that an observer of the given mode cannot tell apart. -/
def Same {α : Type} : Mode → List α → List α → Prop
  | .sequence, a, b => a = b
  | .bag, a, b => a.Perm b
  | .members, a, b => ∀ x, x ∈ a ↔ x ∈ b

section Equality

variable {α : Type}

theorem Same.refl (m : Mode) (a : List α) : Same m a a := by
  cases m with
  | sequence => show a = a; rfl
  | bag => show a.Perm a; exact List.Perm.refl a
  | members => show ∀ x, x ∈ a ↔ x ∈ a; exact fun _ => Iff.rfl

/-- An equality of lists is an equality in every mode. -/
theorem Same.of_eq (m : Mode) {a b : List α} (h : a = b) : Same m a b := by
  subst h
  exact Same.refl m a

theorem Same.symm {m : Mode} {a b : List α} (h : Same m a b) : Same m b a := by
  cases m with
  | sequence => have h : a = b := h; show b = a; exact h.symm
  | bag => have h : a.Perm b := h; show b.Perm a; exact h.symm
  | members => have h : ∀ x, x ∈ a ↔ x ∈ b := h; show ∀ x, x ∈ b ↔ x ∈ a; exact fun x => (h x).symm

theorem Same.trans {m : Mode} {a b c : List α} (h : Same m a b) (k : Same m b c) : Same m a c := by
  cases m with
  | sequence => have h : a = b := h; have k : b = c := k; show a = c; exact h.trans k
  | bag => have h : a.Perm b := h; have k : b.Perm c := k; show a.Perm c; exact h.trans k
  | members =>
    have h : ∀ x, x ∈ a ↔ x ∈ b := h
    have k : ∀ x, x ∈ b ↔ x ∈ c := k
    show ∀ x, x ∈ a ↔ x ∈ c
    exact fun x => (h x).trans (k x)

theorem Same.toBag {a b : List α} (h : Same .sequence a b) : Same .bag a b := Same.of_eq .bag h

theorem Same.toMembers {m : Mode} {a b : List α} (h : Same m a b) : Same .members a b := by
  cases m with
  | sequence => exact Same.of_eq .members h
  | bag => have h : a.Perm b := h; show ∀ x, x ∈ a ↔ x ∈ b; exact fun _ => h.mem_iff
  | members => exact h

end Equality

/-! ## The operators that carry every mode -/

section Carry

variable {α β : Type}

theorem filter_same (keep : α → Bool) {m : Mode} {a b : List α} (h : Same m a b) :
    Same m (a.filter keep) (b.filter keep) := by
  cases m with
  | sequence =>
    have h : a = b := h
    exact Same.of_eq .sequence (congrArg (List.filter keep) h)
  | bag => have h : a.Perm b := h; show (a.filter keep).Perm (b.filter keep); exact h.filter keep
  | members =>
    have h : ∀ x, x ∈ a ↔ x ∈ b := h
    show ∀ x, x ∈ a.filter keep ↔ x ∈ b.filter keep
    intro x
    rw [List.mem_filter, List.mem_filter, h x]

theorem select_same (p : α → Truth) {m : Mode} {a b : List α} (h : Same m a b) :
    Same m (select p a) (select p b) :=
  filter_same (fun r => admits (p r)) h

theorem map_same (f : α → β) {m : Mode} {a b : List α} (h : Same m a b) : Same m (a.map f) (b.map f) := by
  cases m with
  | sequence =>
    have h : a = b := h
    exact Same.of_eq .sequence (congrArg (List.map f) h)
  | bag => have h : a.Perm b := h; show (a.map f).Perm (b.map f); exact h.map f
  | members =>
    have h : ∀ x, x ∈ a ↔ x ∈ b := h
    show ∀ y, y ∈ a.map f ↔ y ∈ b.map f
    intro y
    rw [List.mem_map, List.mem_map]
    constructor
    · rintro ⟨x, hx, e⟩
      exact ⟨x, (h x).mp hx, e⟩
    · rintro ⟨x, hx, e⟩
      exact ⟨x, (h x).mpr hx, e⟩

/-- `UNION ALL`. -/
theorem append_same {m : Mode} {a a' b b' : List α} (h : Same m a a') (k : Same m b b') :
    Same m (a ++ b) (a' ++ b') := by
  cases m with
  | sequence =>
    have h : a = a' := h
    have k : b = b' := k
    show a ++ b = a' ++ b'
    rw [h, k]
  | bag =>
    have h : a.Perm a' := h
    have k : b.Perm b' := k
    show (a ++ b).Perm (a' ++ b')
    exact h.append k
  | members =>
    have h : ∀ x, x ∈ a ↔ x ∈ a' := h
    have k : ∀ x, x ∈ b ↔ x ∈ b' := k
    show ∀ x, x ∈ a ++ b ↔ x ∈ a' ++ b'
    intro x
    rw [List.mem_append, List.mem_append, h x, k x]

private theorem flatMap_pointwise {f g : α → List β} (h : ∀ a, (f a).Perm (g a)) :
    ∀ l : List α, (l.flatMap f).Perm (l.flatMap g)
  | [] => List.Perm.refl []
  | a :: l => by
    rw [List.flatMap_cons, List.flatMap_cons]
    exact (h a).append (flatMap_pointwise h l)

/-- A correlated expansion: an apply, an unnest, or the pairs a join forms for each outer row. -/
theorem flatMap_same {m : Mode} {l l' : List α} {f g : α → List β} (outer : Same m l l')
    (inner : ∀ a, Same m (f a) (g a)) : Same m (l.flatMap f) (l'.flatMap g) := by
  cases m with
  | sequence =>
    have outer : l = l' := outer
    have inner : f = g := funext inner
    subst outer
    subst inner
    exact Same.refl .sequence _
  | bag =>
    have outer : l.Perm l' := outer
    show (l.flatMap f).Perm (l'.flatMap g)
    exact (outer.flatMap_right f).trans (flatMap_pointwise inner l')
  | members =>
    have outer : ∀ x, x ∈ l ↔ x ∈ l' := outer
    have inner : ∀ a x, x ∈ f a ↔ x ∈ g a := inner
    show ∀ x, x ∈ l.flatMap f ↔ x ∈ l'.flatMap g
    intro x
    rw [List.mem_flatMap, List.mem_flatMap]
    constructor
    · rintro ⟨a, ha, hx⟩
      exact ⟨a, (outer a).mp ha, (inner a x).mp hx⟩
    · rintro ⟨a, ha, hx⟩
      exact ⟨a, (outer a).mpr ha, (inner a x).mpr hx⟩

end Carry

/-! ## Joins -/

section Joins

variable {α β : Type}

theorem cross_flatMap (r : List β) : ∀ l : List α, cross l r = l.flatMap fun a => r.map fun b => (a, b)
  | [] => rfl
  | a :: l => by
    rw [List.flatMap_cons, ← cross_flatMap r l]
    rfl

theorem cross_same {m : Mode} {l l' : List α} {r r' : List β} (left : Same m l l') (right : Same m r r') :
    Same m (cross l r) (cross l' r') := by
  rw [cross_flatMap, cross_flatMap]
  exact flatMap_same left fun a => map_same (fun b => (a, b)) right

theorem join_same (on : α × β → Truth) {m : Mode} {l l' : List α} {r r' : List β} (left : Same m l l')
    (right : Same m r r') : Same m (join on l r) (join on l' r') :=
  select_same on (cross_same left right)

/-- The matches of a kept row: NULL once when there is none. -/
def extend : List β → List (Option β)
  | [] => [none]
  | b :: rest => (b :: rest).map some

theorem matchFor_extend (on : α → β → Truth) (a : α) (r : List β) :
    matchFor on a r = extend (r.filter fun b => admits (on a b)) := by
  unfold matchFor
  cases r.filter (fun b => admits (on a b)) with
  | nil => rfl
  | cons _ _ => rfl

theorem extend_same {m : Mode} {a b : List β} (h : Same m a b) : Same m (extend a) (extend b) := by
  have members : ∀ x, x ∈ a ↔ x ∈ b := h.toMembers
  cases a with
  | nil =>
    cases b with
    | nil => exact Same.refl m _
    | cons y _ => exact absurd ((members y).mpr List.mem_cons_self) List.not_mem_nil
  | cons x _ =>
    cases b with
    | nil => exact absurd ((members x).mp List.mem_cons_self) List.not_mem_nil
    | cons _ _ => exact map_same some h

theorem leftJoin_same (on : α → β → Truth) {m : Mode} {l l' : List α} {r r' : List β} (left : Same m l l')
    (right : Same m r r') : Same m (leftJoin on l r) (leftJoin on l' r') := by
  refine flatMap_same left fun a => map_same (fun b => (a, b)) ?_
  rw [matchFor_extend, matchFor_extend]
  exact extend_same (filter_same _ right)

/-- Whether some right row matches depends on the right side's members only. -/
theorem matched_same (on : α → β → Truth) (a : α) {r r' : List β} (right : Same .members r r') :
    matched on a r = matched on a r' := by
  have right : ∀ x, x ∈ r ↔ x ∈ r' := right
  unfold matched
  rw [Bool.eq_iff_iff, List.any_eq_true, List.any_eq_true]
  constructor
  · rintro ⟨b, hb, t⟩
    exact ⟨b, (right b).mp hb, t⟩
  · rintro ⟨b, hb, t⟩
    exact ⟨b, (right b).mpr hb, t⟩

theorem semiJoin_same (on : α → β → Truth) {m : Mode} {l l' : List α} {r r' : List β} (left : Same m l l')
    (right : Same .members r r') : Same m (semiJoin on l r) (semiJoin on l' r') := by
  have e : (fun a => keepsMember true (matched on a r)) = fun a => keepsMember true (matched on a r') :=
    funext fun a => congrArg (keepsMember true) (matched_same on a right)
  unfold semiJoin
  rw [e]
  exact filter_same _ left

theorem antiJoin_same (on : α → β → Truth) {m : Mode} {l l' : List α} {r r' : List β} (left : Same m l l')
    (right : Same .members r r') : Same m (antiJoin on l r) (antiJoin on l' r') := by
  have e : (fun a => keepsMember false (matched on a r)) = fun a => keepsMember false (matched on a r') :=
    funext fun a => congrArg (keepsMember false) (matched_same on a right)
  unfold antiJoin
  rw [e]
  exact filter_same _ left

/-- A full join: the left join, then the right rows no left row matched. -/
def fullJoin (on : α → β → Truth) (l : List α) (r : List β) : List (Option α × Option β) :=
  (leftJoin on l r).map (fun x => (some x.1, x.2)) ++
    (r.filter fun b => !matched (fun b a => on a b) b l).map fun b => (none, some b)

theorem fullJoin_same (on : α → β → Truth) {m : Mode} {l l' : List α} {r r' : List β} (left : Same m l l')
    (right : Same m r r') : Same m (fullJoin on l r) (fullJoin on l' r') := by
  have e : (fun b => !matched (fun b a => on a b) b l) = fun b => !matched (fun b a => on a b) b l' :=
    funext fun b => congrArg not (matched_same (fun b a => on a b) b left.toMembers)
  unfold fullJoin
  rw [e]
  exact append_same (map_same _ (leftJoin_same on left right)) (map_same _ (filter_same _ right))

end Joins

/-! ### Inner joins: `WHERE` is `ON`, either side takes its own conjuncts, and the order of the inputs is free -/

section Inner

variable {α β γ : Type}

/-- A selection over an inner join is a conjunct of its condition. -/
theorem where_is_on (p on : α × β → Truth) (l : List α) (r : List β) :
    select p (join on l r) = join (fun x => conj (on x) (p x)) l r :=
  (select_conj on p (cross l r)).symm

theorem inner_where_left (p : α → Truth) (on : α × β → Truth) (l : List α) (r : List β) :
    select (fun x => p x.1) (join on l r) = join on (select p l) r := by
  rw [where_is_on, ← select_pushes_into_join p on l r]
  have e : (fun x : α × β => conj (on x) (p x.1)) = fun x => conj (p x.1) (on x) := funext fun x => conj_comm _ _
  exact congrArg (fun q => select q (cross l r)) e

theorem select_cross_right (p : β → Truth) (r : List β) :
    ∀ l : List α, select (fun x => p x.2) (cross l r) = cross l (select p r)
  | [] => rfl
  | a :: l => by
    have head : select (fun x : α × β => p x.2) (r.map fun b => (a, b)) = (select p r).map fun b => (a, b) :=
      RTDB.Query.Operators.select_project (fun x : α × β => p x.2) (fun b => (a, b)) r
    show select _ ((r.map fun b => (a, b)) ++ cross l r) = ((select p r).map fun b => (a, b)) ++ cross l (select p r)
    rw [select_append, head, select_cross_right p r l]

theorem inner_where_right (p : β → Truth) (on : α × β → Truth) (l : List α) (r : List β) :
    select (fun x => p x.2) (join on l r) = join on l (select p r) := by
  have e : (fun x : α × β => conj (on x) (p x.2)) = fun x => conj (p x.2) (on x) := funext fun x => conj_comm _ _
  rw [where_is_on]
  show select (fun x => conj (on x) (p x.2)) (cross l r) = select on (cross l (select p r))
  rw [e, select_conj, select_cross_right]

private theorem append_left_comm (x y z : List γ) : (x ++ (y ++ z)).Perm (y ++ (x ++ z)) := by
  have h := (List.perm_append_comm (l₁ := x) (l₂ := y)).append_right z
  rw [List.append_assoc, List.append_assoc] at h
  exact h

private theorem cross_nil : ∀ l : List α, cross l ([] : List β) = []
  | [] => rfl
  | _ :: l => cross_nil l

private theorem cross_cons (b : β) (r : List β) :
    ∀ l : List α, (cross l (b :: r)).Perm ((l.map fun a => (a, b)) ++ cross l r)
  | [] => List.Perm.refl []
  | a :: l => by
    show ((a, b) :: ((r.map fun b => (a, b)) ++ cross l (b :: r))).Perm
      ((a, b) :: ((l.map fun a => (a, b)) ++ ((r.map fun b => (a, b)) ++ cross l r)))
    exact (((cross_cons b r l).append_left _).trans (append_left_comm _ _ _)).cons _

theorem cross_comm (r : List β) : ∀ l : List α, ((cross l r).map fun x => (x.2, x.1)).Perm (cross r l)
  | [] => by
    rw [cross_nil]
    exact List.Perm.refl []
  | a :: l => by
    show (((r.map fun b => (a, b)) ++ cross l r).map fun x => (x.2, x.1)).Perm (cross r (a :: l))
    rw [List.map_append, List.map_map]
    exact ((cross_comm r l).append_left _).trans (cross_cons a l r).symm

/-- The inputs of an inner join swap, as a bag: the order of its rows changes. -/
theorem inner_comm (on : α × β → Truth) (l : List α) (r : List β) :
    Same .bag ((join on l r).map fun x => (x.2, x.1)) (join (fun x => on (x.2, x.1)) r l) := by
  have e : (join on l r).map (fun x => (x.2, x.1)) =
      select (fun x : β × α => on (x.2, x.1)) ((cross l r).map fun x => (x.2, x.1)) :=
    (RTDB.Query.Operators.select_project (fun x : β × α => on (x.2, x.1)) (fun x : α × β => (x.2, x.1))
      (cross l r)).symm
  rw [e]
  exact select_same _ (show Same .bag _ _ from cross_comm r l)

private theorem cross_append (s : List γ) :
    ∀ l l' : List α, cross (l ++ l') s = cross l s ++ cross l' s
  | [], _ => rfl
  | a :: l, l' => by
    show (s.map fun c => (a, c)) ++ cross (l ++ l') s = ((s.map fun c => (a, c)) ++ cross l s) ++ cross l' s
    rw [cross_append s l l', List.append_assoc]

private theorem cross_paired (a : α) (s : List γ) :
    ∀ r : List β, (cross (r.map fun b => (a, b)) s).map (fun x => (x.1.1, (x.1.2, x.2))) =
      (cross r s).map fun y => (a, y)
  | [] => rfl
  | b :: r => by
    show ((s.map fun c => ((a, b), c)) ++ cross (r.map fun b => (a, b)) s).map (fun x => (x.1.1, (x.1.2, x.2))) =
      ((s.map fun c => (b, c)) ++ cross r s).map fun y => (a, y)
    rw [List.map_append, List.map_append, cross_paired a s r, List.map_map, List.map_map]
    try rfl

theorem cross_assoc (r : List β) (s : List γ) :
    ∀ l : List α, (cross (cross l r) s).map (fun x => (x.1.1, (x.1.2, x.2))) = cross l (cross r s)
  | [] => rfl
  | a :: l => by
    show (cross ((r.map fun b => (a, b)) ++ cross l r) s).map (fun x => (x.1.1, (x.1.2, x.2))) =
      ((cross r s).map fun y => (a, y)) ++ cross l (cross r s)
    rw [cross_append, List.map_append, cross_paired, cross_assoc r s l]

/-- Inner joins reassociate, conditions pooled. With `inner_comm`, `inner_where_left` and `inner_where_right` this is
what a join reorder needs: `optimize.rs` `reorder_by` pools the conditions and joins the inputs in another order. -/
theorem inner_assoc (first : α × β → Truth) (second : (α × β) × γ → Truth) (l : List α) (r : List β) (s : List γ) :
    (join second (join first l r) s).map (fun x => (x.1.1, (x.1.2, x.2))) =
      join (fun x => conj (first (x.1, x.2.1)) (second ((x.1, x.2.1), x.2.2))) l (cross r s) := by
  have pooled : join second (join first l r) s =
      select (fun x => conj (first x.1) (second x)) (cross (cross l r) s) :=
    (select_pushes_into_join first second (cross l r) s).symm
  rw [pooled]
  unfold join
  rw [← cross_assoc]
  exact (RTDB.Query.Operators.select_project
    (fun x : α × (β × γ) => conj (first (x.1, x.2.1)) (second ((x.1, x.2.1), x.2.2)))
    (fun x : (α × β) × γ => (x.1.1, (x.1.2, x.2))) (cross (cross l r) s)).symm

end Inner

/-! ### Which conjuncts move below which join

One statement for all four row-keeping joins. A `WHERE` conjunct on one side moves below the join exactly when
`pushesInto` says so, and an `ON` conjunct on one side moves into it exactly when `conditionPushesInto` does, which is
`pushesInto` for the *other* side. They are the decisions of Rust `join_push::pushes_into` and
`join_push::condition_pushes_into` (Verus area and link area `join_push`), which `rules.rs` `select_below_join` and `condition_below_join`
ask by join kind (`joined` below). -/

section Kept

variable {α β : Type}

/-- The join that keeps the given sides whole, with both sides' columns nullable. -/
def keptJoin (kept : Preserved) (on : α → β → Truth) (l : List α) (r : List β) : List (Option α × Option β) :=
  match kept with
  | .neither => (join (fun x => on x.1 x.2) l r).map fun x => (some x.1, some x.2)
  | .left => (leftJoin on l r).map fun x => (some x.1, x.2)
  | .right => (leftJoin (fun b a => on a b) r l).map fun x => (x.2, some x.1)
  | .both => fullJoin on l r

def WhereLeftMoves (kept : Preserved) : Prop :=
  ∀ (α β : Type) (p : Option α → Truth) (on : α → β → Truth) (l : List α) (r : List β),
    Same .bag (select (fun x => p x.1) (keptJoin kept on l r)) (keptJoin kept on (select (fun a => p (some a)) l) r)

def WhereRightMoves (kept : Preserved) : Prop :=
  ∀ (α β : Type) (p : Option β → Truth) (on : α → β → Truth) (l : List α) (r : List β),
    Same .bag (select (fun x => p x.2) (keptJoin kept on l r)) (keptJoin kept on l (select (fun b => p (some b)) r))

def OnLeftMoves (kept : Preserved) : Prop :=
  ∀ (α β : Type) (p : α → Truth) (on : α → β → Truth) (l : List α) (r : List β),
    Same .bag (keptJoin kept (fun a b => conj (on a b) (p a)) l r) (keptJoin kept on (select p l) r)

def OnRightMoves (kept : Preserved) : Prop :=
  ∀ (α β : Type) (p : β → Truth) (on : α → β → Truth) (l : List α) (r : List β),
    Same .bag (keptJoin kept (fun a b => conj (on a b) (p b)) l r) (keptJoin kept on l (select p r))

private theorem not_bag {γ : Type} {a b : List γ} (h : Same .bag a b) (lengths : a.length ≠ b.length) : False :=
  lengths (List.Perm.length_eq h)

private def always : Unit → Unit → Truth := fun _ _ => some true

theorem where_left_moves_iff (kept : Preserved) : WhereLeftMoves kept ↔ pushesInto kept true = true := by
  constructor
  · intro moves
    have h := moves Unit Unit RTDB.Query.OuterJoin.isNull always [()] [()]
    cases kept with
    | neither => rfl
    | left => rfl
    | right => exact (not_bag h (by decide)).elim
    | both => exact (not_bag h (by decide)).elim
  · intro allowed α β p on l r
    cases kept with
    | neither =>
      exact Same.of_eq .bag ((RTDB.Query.Operators.select_project (fun x : Option α × Option β => p x.1)
        (fun x : α × β => (some x.1, some x.2)) (join (fun x => on x.1 x.2) l r)).trans
        (congrArg (List.map _) (inner_where_left (fun a => p (some a)) (fun x => on x.1 x.2) l r)))
    | left =>
      exact Same.of_eq .bag ((RTDB.Query.Operators.select_project (fun x : Option α × Option β => p x.1)
        (fun x : α × Option β => (some x.1, x.2)) (leftJoin on l r)).trans
        (congrArg (List.map _) (RTDB.Query.OuterJoin.preserved_side_where_filters_before_left_join on
          (fun a => p (some a)) l r)))
    | right => exact absurd allowed (by decide)
    | both => exact absurd allowed (by decide)

theorem where_right_moves_iff (kept : Preserved) : WhereRightMoves kept ↔ pushesInto kept false = true := by
  constructor
  · intro moves
    have h := moves Unit Unit RTDB.Query.OuterJoin.isNull always [()] [()]
    cases kept with
    | neither => rfl
    | left => exact (not_bag h (by decide)).elim
    | right => rfl
    | both => exact (not_bag h (by decide)).elim
  · intro allowed α β p on l r
    cases kept with
    | neither =>
      exact Same.of_eq .bag ((RTDB.Query.Operators.select_project (fun x : Option α × Option β => p x.2)
        (fun x : α × β => (some x.1, some x.2)) (join (fun x => on x.1 x.2) l r)).trans
        (congrArg (List.map _) (inner_where_right (fun b => p (some b)) (fun x => on x.1 x.2) l r)))
    | left => exact absurd allowed (by decide)
    | right =>
      exact Same.of_eq .bag ((RTDB.Query.Operators.select_project (fun x : Option α × Option β => p x.2)
        (fun x : β × Option α => (x.2, some x.1)) (leftJoin (fun b a => on a b) r l)).trans
        (congrArg (List.map _) (RTDB.Query.OuterJoin.preserved_side_where_filters_before_left_join
          (fun b a => on a b) (fun b => p (some b)) r l)))
    | both => exact absurd allowed (by decide)

theorem on_left_moves_iff (kept : Preserved) : OnLeftMoves kept ↔ conditionPushesInto kept true = true := by
  constructor
  · intro moves
    have h := moves Unit Unit (fun _ => some false) always [()] [()]
    cases kept with
    | neither => rfl
    | left => exact (not_bag h (by decide)).elim
    | right => rfl
    | both => exact (not_bag h (by decide)).elim
  · intro allowed α β p on l r
    cases kept with
    | neither =>
      exact Same.of_eq .bag (congrArg (List.map _)
        ((where_is_on (fun x : α × β => p x.1) (fun x => on x.1 x.2) l r).symm.trans
          (inner_where_left p (fun x => on x.1 x.2) l r)))
    | left => exact absurd allowed (by decide)
    | right =>
      exact Same.of_eq .bag (congrArg (List.map _)
        (RTDB.Query.OuterJoin.unpreserved_side_on_filters_before_left_join (fun b a => on a b) p r l))
    | both => exact absurd allowed (by decide)

theorem on_right_moves_iff (kept : Preserved) : OnRightMoves kept ↔ conditionPushesInto kept false = true := by
  constructor
  · intro moves
    have h := moves Unit Unit (fun _ => some false) always [()] [()]
    cases kept with
    | neither => rfl
    | left => rfl
    | right => exact (not_bag h (by decide)).elim
    | both => exact (not_bag h (by decide)).elim
  · intro allowed α β p on l r
    cases kept with
    | neither =>
      exact Same.of_eq .bag (congrArg (List.map _)
        ((where_is_on (fun x : α × β => p x.2) (fun x => on x.1 x.2) l r).symm.trans
          (inner_where_right p (fun x => on x.1 x.2) l r)))
    | left =>
      exact Same.of_eq .bag (congrArg (List.map _)
        (RTDB.Query.OuterJoin.unpreserved_side_on_filters_before_left_join on p l r))
    | right => exact absurd allowed (by decide)
    | both => exact absurd allowed (by decide)

end Kept

/-! ### Semi, anti and mark joins -/

section Membership

variable {α β : Type}

private theorem filter_comm (p q : α → Bool) (l : List α) : (l.filter p).filter q = (l.filter q).filter p := by
  rw [List.filter_filter, List.filter_filter]
  exact congrArg (fun f => l.filter f) (funext fun _ => Bool.and_comm _ _)

/-- A selection on the emitted side moves below a semi join. -/
theorem semi_where (p : α → Truth) (on : α → β → Truth) (l : List α) (r : List β) :
    select p (semiJoin on l r) = semiJoin on (select p l) r :=
  filter_comm _ _ l

/-- A selection on the emitted side moves below an anti join. -/
theorem anti_where (p : α → Truth) (on : α → β → Truth) (l : List α) (r : List β) :
    select p (antiJoin on l r) = antiJoin on (select p l) r :=
  filter_comm _ _ l

/-- A condition's conjunct on the tested side filters that side, for a semi join and an anti join alike. -/
theorem matched_on_right (on : α → β → Truth) (p : β → Truth) (a : α) (r : List β) :
    matched (fun a b => conj (on a b) (p b)) a r = matched on a (select p r) := by
  unfold matched
  rw [Bool.eq_iff_iff, List.any_eq_true, List.any_eq_true]
  constructor
  · rintro ⟨b, hb, t⟩
    have t : admits (conj (on a b) (p b)) = true := t
    rw [admits_conj, Bool.and_eq_true] at t
    exact ⟨b, List.mem_filter.mpr ⟨hb, t.2⟩, t.1⟩
  · rintro ⟨b, hb, t⟩
    have kept := List.mem_filter.mp hb
    refine ⟨b, kept.1, ?_⟩
    show admits (conj (on a b) (p b)) = true
    rw [admits_conj, Bool.and_eq_true]
    exact ⟨t, kept.2⟩

/-- A semi join's conjunct on the emitted side filters that side. -/
theorem semi_on_left (p : α → Truth) (on : α → β → Truth) (r : List β) (l : List α) :
    semiJoin (fun a b => conj (on a b) (p a)) l r = semiJoin on (select p l) r := by
  unfold semiJoin select
  rw [List.filter_filter]
  apply List.filter_congr
  intro a _
  show matched (fun a b => conj (on a b) (p a)) a r = (matched on a r && admits (p a))
  rw [Bool.eq_iff_iff, Bool.and_eq_true]
  unfold matched
  rw [List.any_eq_true, List.any_eq_true]
  constructor
  · rintro ⟨b, hb, t⟩
    have t : admits (conj (on a b) (p a)) = true := t
    rw [admits_conj, Bool.and_eq_true] at t
    exact ⟨⟨b, hb, t.1⟩, t.2⟩
  · rintro ⟨⟨b, hb, t⟩, h⟩
    refine ⟨b, hb, ?_⟩
    show admits (conj (on a b) (p a)) = true
    rw [admits_conj, Bool.and_eq_true]
    exact ⟨t, h⟩

/-- An anti join emits the left rows its condition rejects, so a conjunct on that side must not filter it. -/
theorem anti_keeps_a_failed_condition :
    antiJoin (fun (_ _ : Unit) => conj (some true) (some false)) [()] [()] = [()] ∧
      antiJoin (fun (_ _ : Unit) => some true) (select (fun _ => some false) [()]) [()] = [] := by
  decide

/-- The mark of a row: SQL's `ANY` over its comparisons, false over none. Rust `RelationNode::Mark`. -/
def markOf (on : α → β → Truth) (a : α) : List β → Truth
  | [] => some false
  | b :: rest => disj (on a b) (markOf on a rest)

/-- `IN` is the mark of an equality. -/
theorem mark_is_within {γ : Type} (order : γ → γ → Ordering) (x : Option γ) :
    ∀ values : List (Option γ), markOf (compared order .eq) x values = within order x values
  | [] => rfl
  | v :: rest => congrArg (disj (compared order .eq x v)) (mark_is_within order x rest)

theorem mark_true (on : α → β → Truth) (a : α) (r : List β) :
    markOf on a r = some true ↔ ∃ b ∈ r, on a b = some true := by
  induction r with
  | nil => simp [markOf]
  | cons b rest ih => simp [markOf, disj_true, ih]

theorem mark_false (on : α → β → Truth) (a : α) (r : List β) :
    markOf on a r = some false ↔ ∀ b ∈ r, on a b = some false := by
  induction r with
  | nil => simp [markOf]
  | cons b rest ih => simp [markOf, disj_false, ih]

private theorem truth_ext : ∀ s t : Truth, (s = some true ↔ t = some true) → (s = some false ↔ t = some false) →
    s = t := by decide

private theorem admits_iff : ∀ t : Truth, admits t = true ↔ t = some true := by decide

/-- A mark depends on the tested side's members only, unknown comparisons included. -/
theorem markOf_same (on : α → β → Truth) (a : α) {r r' : List β} (right : Same .members r r') :
    markOf on a r = markOf on a r' := by
  have right : ∀ x, x ∈ r ↔ x ∈ r' := right
  apply truth_ext
  · rw [mark_true, mark_true]
    constructor
    · rintro ⟨b, hb, t⟩
      exact ⟨b, (right b).mp hb, t⟩
    · rintro ⟨b, hb, t⟩
      exact ⟨b, (right b).mpr hb, t⟩
  · rw [mark_false, mark_false]
    constructor
    · exact fun h b hb => h b ((right b).mpr hb)
    · exact fun h b hb => h b ((right b).mp hb)

def markJoin (on : α → β → Truth) (l : List α) (r : List β) : List (α × Truth) :=
  l.map fun a => (a, markOf on a r)

theorem markJoin_same (on : α → β → Truth) {m : Mode} {l l' : List α} {r r' : List β} (left : Same m l l')
    (right : Same .members r r') : Same m (markJoin on l r) (markJoin on l' r') := by
  have e : (fun a => (a, markOf on a r)) = fun a => (a, markOf on a r') :=
    funext fun a => congrArg (Prod.mk a) (markOf_same on a right)
  unfold markJoin
  rw [e]
  exact map_same _ left

theorem admits_mark (on : α → β → Truth) (a : α) (r : List β) : admits (markOf on a r) = matched on a r := by
  rw [Bool.eq_iff_iff, admits_iff, mark_true]
  unfold matched
  rw [List.any_eq_true]
  constructor
  · rintro ⟨b, hb, t⟩
    exact ⟨b, hb, (admits_iff _).mpr t⟩
  · rintro ⟨b, hb, t⟩
    exact ⟨b, hb, (admits_iff _).mp t⟩

/-- Selecting the rows whose mark is true is the semi join. -/
theorem mark_is_semi (on : α → β → Truth) (l : List α) (r : List β) :
    (select Prod.snd (markJoin on l r)).map Prod.fst = semiJoin on l r := by
  have e : (fun a => admits (markOf on a r)) = fun a => matched on a r := funext fun a => admits_mark on a r
  unfold markJoin
  rw [RTDB.Query.Operators.select_project, List.map_map]
  exact (List.map_id _).trans (congrArg (fun keep => l.filter keep) e)

/-- The comparison as `NOT (c IS FALSE)`, which is never unknown. -/
def unlessFalse (on : α → β → Truth) (a : α) (b : β) : Truth := some (decide (on a b ≠ some false))

private theorem admits_neg_iff : ∀ t : Truth, admits (neg t) = true ↔ t = some false := by decide

private theorem unless_false_refuses : ∀ t : Truth, admits (some (decide (t ≠ some false))) = false ↔ t = some false := by
  decide

/-- A negated mark is true for the rows that no candidate stands against: one whose comparison is not false. -/
theorem admits_negated_mark (on : α → β → Truth) (a : α) (r : List β) :
    admits (neg (markOf on a r)) = !matched (unlessFalse on) a r := by
  rw [Bool.eq_iff_iff, admits_neg_iff, mark_false, Bool.not_eq_true']
  unfold matched
  rw [List.any_eq_false]
  constructor
  · intro all b hb accepted
    have refused : admits (unlessFalse on a b) = false := (unless_false_refuses _).mpr (all b hb)
    have accepted : admits (unlessFalse on a b) = true := accepted
    rw [refused] at accepted
    exact nomatch accepted
  · intro none b hb
    exact (unless_false_refuses _).mp (Bool.eq_false_iff.mpr (none b hb))

/-- `NOT IN` is the anti join on `NOT (c IS FALSE)`. Rust `decorrelate::mark_apply_join` and `select_mark` build it. -/
theorem negated_mark_is_anti_unless_false (on : α → β → Truth) (l : List α) (r : List β) :
    (select (fun x => neg x.2) (markJoin on l r)).map Prod.fst = antiJoin (unlessFalse on) l r := by
  have e : (fun a => admits (neg (markOf on a r))) = fun a => !matched (unlessFalse on) a r :=
    funext fun a => admits_negated_mark on a r
  unfold markJoin
  rw [RTDB.Query.Operators.select_project, List.map_map]
  exact (List.map_id _).trans (congrArg (fun keep => l.filter keep) e)

/-- A selection on a mark, or on its negation, is the join that `markJoins` lets it become. -/
theorem a_selected_mark_is_its_join (negated certain : Bool)
    (allowed : RTDB.Query.OuterJoin.markJoins negated certain = true) (on : α → β → Truth)
    (known : certain = true → ∀ a b, on a b ≠ none) (l : List α) (r : List β) :
    (select (fun x => if negated then neg x.2 else x.2) (markJoin on l r)).map Prod.fst =
      match RTDB.Query.OuterJoin.JoinKind.ofMark negated with
      | .anti => antiJoin on l r
      | _ => semiJoin on l r := by
  cases negated with
  | false => exact mark_is_semi on l r
  | true =>
    have same : unlessFalse on = on := funext fun a => funext fun b => by
      have some_truth := known allowed a b
      unfold unlessFalse
      cases h : on a b with
      | none => exact absurd h some_truth
      | some t => cases t <;> rfl
    have joined := negated_mark_is_anti_unless_false on l r
    rw [same] at joined
    exact joined

/-- `NOT IN` is not an anti join: an unknown comparison leaves the row out of `NOT IN`, and `NOT EXISTS` keeps it. -/
theorem negated_mark_is_not_anti :
    select (fun a => neg (markOf (fun (_ _ : Unit) => (none : Truth)) a [()])) [()] = [] ∧
      antiJoin (fun (_ _ : Unit) => (none : Truth)) [()] [()] = [()] := by
  decide

/-! ### The moves of each join kind

`joined` is the answer of a join of any kind, with the columns it does not emit absent.
A single-row join is a left join here. It refuses a left row with two matches, and the laws speak of the inputs it
answers. A cross join is given no condition. -/

def joined (kind : JoinKind) (on : α → β → Truth) (l : List α) (r : List β) : List (Option α × Option β) :=
  match kind with
  | .inner => keptJoin .neither on l r
  | .left => keptJoin .left on l r
  | .right => keptJoin .right on l r
  | .full => keptJoin .both on l r
  | .semi => (semiJoin on l r).map fun a => (some a, none)
  | .anti => (antiJoin on l r).map fun a => (some a, none)
  | .cross => keptJoin .neither on l r
  | .single => keptJoin .left on l r

/-- Every result row carries both original rows and satisfies the condition used to derive equalities. -/
theorem inherited_pair (kind : JoinKind) (on : α → β → Truth) (l : List α) (r : List β)
    (eligible : kind.inheritsEqualities = true) {row : Option α × Option β}
    (seen : row ∈ joined kind on l r) :
    ∃ a ∈ l, ∃ b ∈ r, admits (on a b) = true ∧ row = (some a, some b) := by
  have shape : joined kind on l r = keptJoin .neither on l r := by
    cases kind <;> simp [JoinKind.inheritsEqualities, joined] at eligible ⊢
  rw [shape] at seen
  simp only [keptJoin, join, select] at seen
  obtain ⟨⟨a, b⟩, paired, e⟩ := List.mem_map.mp seen
  obtain ⟨source, accepted⟩ := List.mem_filter.mp paired
  rw [cross_flatMap] at source
  obtain ⟨x, hx, pair⟩ := List.mem_flatMap.mp source
  obtain ⟨y, hy, xy⟩ := List.mem_map.mp pair
  cases xy
  exact ⟨_, hx, _, hy, accepted, e.symm⟩

/-! ### The hash join

A hash join builds a table from one side and probes it with the other. It emits each probe row's matches, a probe row
without one if it keeps the probe side, and then the build rows without a match if it keeps the build side.
A side is kept when the join extends the other one with NULL (`JoinKind.extendsSide`, Rust `join_push::extends_side`),
so `batch_join.rs` asks for the build side at each probe row and for the probe side when it tracks the build rows.
Whichever side is built, the answer is that of the join kind (`hash_join_is_joined`).
The laws after it say that the join may look only at the build rows of one hash (`a_bucket_holds_the_matches`), take the
probe side in pieces of any size (`pieces_are_the_join`) and split both sides by hash (`spilled_parts_are_the_join`). -/

/-- Probing `r` with `l`. The rows of `l` are kept if `keeps`, and those of `r` if `tracks`. -/
def hashed (keeps tracks : Bool) (on : α → β → Truth) (l : List α) (r : List β) : List (Option α × Option β) :=
  (l.flatMap fun a => (probeOutput keeps on a r).map fun b => (some a, b)) ++
    (if tracks then (r.filter fun b => !matched (fun b a => on a b) b l).map fun b => ((none, some b) : Option α × Option β)
      else [])

/-- The hash join of a kind, built from the left side or from the right. -/
def hashJoin (kind : JoinKind) (buildLeft : Bool) (on : α → β → Truth) (l : List α) (r : List β) :
    List (Option α × Option β) :=
  if buildLeft then
    (hashed (kind.extendsSide true) (kind.extendsSide false) (fun b a => on a b) r l).map fun x => (x.2, x.1)
  else hashed (kind.extendsSide false) (kind.extendsSide true) on l r

private def leftRows (on : α → β → Truth) (l : List α) (r : List β) : List (Option α × Option β) :=
  (l.filter fun a => !matched on a r).map fun a => (some a, none)

private def rightRows (on : α → β → Truth) (l : List α) (r : List β) : List (Option α × Option β) :=
  (r.filter fun b => !matched (fun b a => on a b) b l).map fun b => (none, some b)

private theorem any_filter {γ : Type} (p : γ → Bool) : ∀ rows : List γ, (!(rows.filter p).isEmpty) = rows.any p
  | [] => rfl
  | row :: rows => by
    cases h : p row with
    | false =>
      rw [List.filter_cons_of_neg (p := p) (a := row) (l := rows) (by simp [h]), List.any_cons, h, any_filter p rows]
      try rfl
    | true =>
      rw [List.filter_cons_of_pos (p := p) (a := row) (l := rows) h, List.any_cons, h]
      try rfl

private theorem flatMap_split {γ δ : Type} (f g : γ → List δ) :
    ∀ rows : List γ, (rows.flatMap fun a => f a ++ g a).Perm (rows.flatMap f ++ rows.flatMap g)
  | [] => List.Perm.refl []
  | a :: rows => by
    have ih := flatMap_split f g rows
    simp only [List.flatMap_cons, List.append_assoc]
    exact ((ih.append_left (g a)).trans (append_left_comm (g a) (rows.flatMap f) (rows.flatMap g))).append_left (f a)

private theorem pairs_flatMap (on : α → β → Truth) (r : List β) :
    ∀ l : List α, keptJoin .neither on l r =
      l.flatMap fun a => (r.filter fun b => admits (on a b)).map fun b => (some a, some b)
  | [] => rfl
  | a :: l => by
    rw [List.flatMap_cons, ← pairs_flatMap on r l]
    show (((r.map fun b => (a, b)) ++ cross l r).filter fun x : α × β => admits (on x.1 x.2)).map
        (fun x : α × β => (some x.1, some x.2)) =
      ((r.filter fun b => admits (on a b)).map fun b => (some a, some b)) ++
        ((cross l r).filter fun x : α × β => admits (on x.1 x.2)).map fun x : α × β => (some x.1, some x.2)
    rw [List.filter_append, List.map_append, List.filter_map, List.map_map]
    try rfl

private theorem extended_flatMap (keeps : Bool) (on : α → β → Truth) (l : List α) (r : List β) :
    (l.flatMap fun a => if extendsProbe keeps (!(r.filter fun b => admits (on a b)).isEmpty) then
        [((some a, none) : Option α × Option β)] else []) = if keeps then leftRows on l r else [] := by
  cases keeps with
  | false =>
    induction l with
    | nil => rfl
    | cons a l ih =>
      rw [List.flatMap_cons]
      exact ih
  | true =>
    induction l with
    | nil => rfl
    | cons a l ih =>
      have test : (!(r.filter fun b => admits (on a b)).isEmpty) = matched on a r :=
        any_filter (fun b => admits (on a b)) r
      cases h : matched on a r with
      | false =>
        have rows : leftRows on (a :: l) r = (some a, none) :: leftRows on l r := by
          unfold leftRows
          rw [List.filter_cons_of_pos (p := fun a => !matched on a r) (a := a) (l := l) (by simp [h])]
          try rfl
        rw [List.flatMap_cons, test, h, rows]
        exact congrArg (List.cons ((some a, none) : Option α × Option β)) ih
      | true =>
        have rows : leftRows on (a :: l) r = leftRows on l r := by
          unfold leftRows
          rw [List.filter_cons_of_neg (p := fun a => !matched on a r) (a := a) (l := l) (by simp [h])]
        rw [List.flatMap_cons, test, h, rows]
        exact ih

private theorem probed_rows (keeps : Bool) (on : α → β → Truth) (l : List α) (r : List β) :
    (l.flatMap fun a => (probeOutput keeps on a r).map fun b => ((some a, b) : Option α × Option β)).Perm
      (keptJoin .neither on l r ++ if keeps then leftRows on l r else []) := by
  have one : ∀ a, ((probeOutput keeps on a r).map fun b => ((some a, b) : Option α × Option β)) =
      ((r.filter fun b => admits (on a b)).map fun b => ((some a, some b) : Option α × Option β)) ++
        if extendsProbe keeps (!(r.filter fun b => admits (on a b)).isEmpty) then
          [((some a, none) : Option α × Option β)] else [] := by
    intro a
    show (((r.filter fun b => admits (on a b)).map some) ++
      (if extendsProbe keeps (!(r.filter fun b => admits (on a b)).isEmpty) then [none] else [])).map
        (fun b => ((some a, b) : Option α × Option β)) = _
    rw [List.map_append, List.map_map]
    cases extendsProbe keeps (!(r.filter fun b => admits (on a b)).isEmpty) <;> rfl
  rw [funext one, pairs_flatMap, ← extended_flatMap keeps on l r]
  exact flatMap_split _ _ l

private theorem hashed_rows (keeps tracks : Bool) (on : α → β → Truth) (l : List α) (r : List β) :
    (hashed keeps tracks on l r).Perm
      (keptJoin .neither on l r ++ ((if keeps then leftRows on l r else []) ++
        if tracks then rightRows on l r else [])) := by
  have h := (probed_rows keeps on l r).append_right (if tracks then rightRows on l r else [])
  rw [List.append_assoc] at h
  exact h

private theorem leftJoin_rows (on : α → β → Truth) (l : List α) (r : List β) :
    (keptJoin .left on l r).Perm (keptJoin .neither on l r ++ leftRows on l r) := by
  have probed : ∀ l : List α, keptJoin .left on l r =
      l.flatMap fun a => (probeOutput true on a r).map fun b => ((some a, b) : Option α × Option β) := by
    intro l
    induction l with
    | nil => rfl
    | cons a l ih =>
      rw [List.flatMap_cons, ← ih, RTDB.Query.OuterJoin.probe_output_is_match]
      show (((matchFor on a r).map fun b => (a, b)) ++ leftJoin on l r).map (fun x : α × Option β => (some x.1, x.2)) =
        ((matchFor on a r).map fun b => (some a, b)) ++
          (leftJoin on l r).map fun x : α × Option β => (some x.1, x.2)
      rw [List.map_append, List.map_map]
      try rfl
  rw [probed l]
  exact probed_rows true on l r

private theorem swapped_pairs (on : α → β → Truth) (l : List α) (r : List β) :
    ((keptJoin .neither (fun b a => on a b) r l).map fun x => (x.2, x.1)).Perm (keptJoin .neither on l r) := by
  have h : Same .bag _ _ := map_same (fun x : α × β => (some x.1, some x.2))
    (inner_comm (fun x : β × α => on x.2 x.1) r l)
  rw [List.map_map] at h
  show (((join (fun x : β × α => on x.2 x.1) r l).map fun x : β × α => (some x.1, some x.2)).map
    fun x : Option β × Option α => (x.2, x.1)).Perm _
  rw [List.map_map]
  exact h

private theorem swapped_left (on : α → β → Truth) (l : List α) (r : List β) :
    (leftRows (fun b a => on a b) r l).map (fun x => (x.2, x.1)) = rightRows on l r := by
  unfold leftRows rightRows
  rw [List.map_map]
  try rfl

private theorem swapped_right (on : α → β → Truth) (l : List α) (r : List β) :
    (rightRows (fun b a => on a b) r l).map (fun x => (x.2, x.1)) = leftRows on l r := by
  unfold leftRows rightRows
  rw [List.map_map]
  try rfl

private theorem kept_rows (kept : Preserved) (on : α → β → Truth) (l : List α) (r : List β) :
    (keptJoin kept on l r).Perm
      (keptJoin .neither on l r ++ ((if RTDB.Query.OuterJoin.nullExtends kept false then leftRows on l r else []) ++
        if RTDB.Query.OuterJoin.nullExtends kept true then rightRows on l r else [])) := by
  cases kept with
  | neither =>
    exact Same.of_eq .bag (List.append_nil _).symm
  | left =>
    show (keptJoin .left on l r).Perm (keptJoin .neither on l r ++ (leftRows on l r ++ []))
    rw [List.append_nil]
    exact leftJoin_rows on l r
  | right =>
    show (keptJoin .right on l r).Perm (keptJoin .neither on l r ++ rightRows on l r)
    have h := (leftJoin_rows (fun b a => on a b) r l).map fun x : Option β × Option α => (x.2, x.1)
    rw [List.map_append, swapped_left on l r] at h
    have e : keptJoin .right on l r =
        (keptJoin .left (fun b a => on a b) r l).map fun x : Option β × Option α => (x.2, x.1) := by
      show (leftJoin (fun b a => on a b) r l).map (fun x : β × Option α => (x.2, some x.1)) =
        ((leftJoin (fun b a => on a b) r l).map fun x : β × Option α => (some x.1, x.2)).map
          fun x : Option β × Option α => (x.2, x.1)
      rw [List.map_map]
      try rfl
    rw [e]
    exact h.trans ((swapped_pairs on l r).append_right _)
  | both =>
    show (keptJoin .left on l r ++ rightRows on l r).Perm
      (keptJoin .neither on l r ++ (leftRows on l r ++ rightRows on l r))
    rw [← List.append_assoc]
    exact (leftJoin_rows on l r).append_right _

/-- Whichever side a hash join builds, it emits the matches and the rows of the sides that its kind keeps. -/
theorem hash_join_is_kept (kind : JoinKind) (buildLeft : Bool) (on : α → β → Truth) (l : List α) (r : List β) :
    Same .bag (hashJoin kind buildLeft on l r) (keptJoin kind.preserved on l r) := by
  show (hashJoin kind buildLeft on l r).Perm (keptJoin kind.preserved on l r)
  refine List.Perm.trans ?_ (kept_rows kind.preserved on l r).symm
  cases buildLeft with
  | false => exact hashed_rows (kind.extendsSide false) (kind.extendsSide true) on l r
  | true =>
    have h := (hashed_rows (kind.extendsSide true) (kind.extendsSide false) (fun b a => on a b) r l).map
      fun x : Option β × Option α => (x.2, x.1)
    have first : (if kind.extendsSide true then leftRows (fun b a => on a b) r l else []).map
        (fun x : Option β × Option α => (x.2, x.1)) = if kind.extendsSide true then rightRows on l r else [] := by
      cases kind.extendsSide true with
      | false => rfl
      | true => exact swapped_left on l r
    have second : (if kind.extendsSide false then rightRows (fun b a => on a b) r l else []).map
        (fun x : Option β × Option α => (x.2, x.1)) = if kind.extendsSide false then leftRows on l r else [] := by
      cases kind.extendsSide false with
      | false => rfl
      | true => exact swapped_right on l r
    rw [List.map_append, List.map_append, first, second] at h
    exact h.trans (((swapped_pairs on l r).append_right _).trans (List.perm_append_comm.append_left _))

/-- A hash join answers its join kind. Semi and anti joins emit a probe row once and never go through it. -/
theorem hash_join_is_joined (kind : JoinKind) (notSemi : kind ≠ .semi) (notAnti : kind ≠ .anti) (buildLeft : Bool)
    (on : α → β → Truth) (l : List α) (r : List β) :
    Same .bag (hashJoin kind buildLeft on l r) (joined kind on l r) := by
  have h := hash_join_is_kept kind buildLeft on l r
  cases kind with
  | semi => exact absurd rfl notSemi
  | anti => exact absurd rfl notAnti
  | inner => exact h
  | left => exact h
  | right => exact h
  | full => exact h
  | cross => exact h
  | single => exact h

/-- Control: a left join built from its left side that extends its probe rows loses the unmatched left row. -/
theorem the_build_side_decides_who_is_kept :
    ¬ Same .bag (hashed (JoinKind.extendsSide .left false) (JoinKind.extendsSide .left true)
        (fun (_ _ : Unit) => (some false : Truth)) ([] : List Unit) [()])
      ((keptJoin .left (fun (_ _ : Unit) => (some false : Truth)) [()] []).map fun x => (x.2, x.1)) := by
  intro h
  exact absurd (List.Perm.length_eq h) (by decide)

/-! ### The table by hash, by page and by part

The table finds the build rows of one hash and then tests the condition, so it needs that rows which the condition accepts
have one hash (`same`). The index of each hash holds exactly its rows, in input order, whatever page they came on (Verus
area `row_chains`, `laws.rs` `a_key_leads_to_exactly_its_rows`; `run_starts::place` finds the page).
Probe rows come in pages, and threads divide a page into morsels whose answers are put back in order. A build row's flag
is cleared when a probe row matches it and never set again, and the rows with a flag left are told once, after the last
piece. A spilled join reads both sides by parts of the hash. Verus area `hash_split` proves that a part depends on the
hash alone, that each probe row is read while the build part of its hash is loaded, and no probe part twice, and that a
build part is closed only after its last probe part. -/

/-- What a probe row emits. -/
private def probedRow (keeps : Bool) (on : α → β → Truth) (r : List β) (a : α) : List (Option α × Option β) :=
  (probeOutput keeps on a r).map fun b => (some a, b)

private def alone (b : β) : Option α × Option β := (none, some b)

/-- What the probe rows `l` emit. -/
def probed (keeps : Bool) (on : α → β → Truth) (l : List α) (r : List β) : List (Option α × Option β) :=
  l.flatMap (probedRow keeps on r)

/-- The build rows that no row of `l` matches. -/
def untouched (on : α → β → Truth) (l : List α) (r : List β) : List β :=
  r.filter fun b => !matched (fun b a => on a b) b l

private theorem hashed_is (keeps tracks : Bool) (on : α → β → Truth) (l : List α) (r : List β) :
    hashed keeps tracks on l r = probed keeps on l r ++ if tracks then (untouched on l r).map alone else [] := rfl

/-- A probe row finds all its matches among the build rows of its hash, and is kept as if it had looked at every row. -/
theorem a_bucket_holds_the_matches {κ : Type} [DecidableEq κ] (hashLeft : α → κ) (hashRight : β → κ)
    (on : α → β → Truth) (same : ∀ a b, admits (on a b) = true → hashRight b = hashLeft a) (keeps : Bool) (a : α)
    (r : List β) :
    probeOutput keeps on a (r.filter fun b => decide (hashRight b = hashLeft a)) = probeOutput keeps on a r := by
  have rows : ((r.filter fun b => decide (hashRight b = hashLeft a)).filter fun b => admits (on a b)) =
      r.filter fun b => admits (on a b) := by
    rw [List.filter_filter]
    refine List.filter_congr fun b _ => ?_
    show (admits (on a b) && decide (hashRight b = hashLeft a)) = admits (on a b)
    cases h : admits (on a b) with
    | false => rfl
    | true => exact decide_eq_true (same a b h)
  show (((r.filter fun b => decide (hashRight b = hashLeft a)).filter fun b => admits (on a b)).map some) ++
    (if extendsProbe keeps
        (!((r.filter fun b => decide (hashRight b = hashLeft a)).filter fun b => admits (on a b)).isEmpty) then [none]
      else []) = _
  rw [rows]
  try rfl

private theorem matched_append (on : β → α → Truth) (b : β) (l m : List α) :
    matched on b (l ++ m) = (matched on b l || matched on b m) := by
  unfold matched
  exact List.any_append

/-- The build rows whose flag is left after the pieces were probed in turn. -/
def unmatchedAfter (on : α → β → Truth) (pieces : List (List α)) (r : List β) : List β :=
  pieces.foldl (fun left piece => untouched on piece left) r

private theorem untouched_pieces (on : α → β → Truth) :
    ∀ (pieces : List (List α)) (r : List β), unmatchedAfter on pieces r = untouched on pieces.flatten r
  | [], r => by
    show r = r.filter fun b => !matched (fun b a => on a b) b []
    exact (List.filter_eq_self.mpr fun _ _ => rfl).symm
  | piece :: pieces, r => by
    show unmatchedAfter on pieces (untouched on piece r) = _
    rw [untouched_pieces on pieces, List.flatten_cons]
    unfold untouched
    rw [List.filter_filter]
    refine List.filter_congr fun b _ => ?_
    show (!matched (fun b a => on a b) b pieces.flatten && !matched (fun b a => on a b) b piece) =
      !matched (fun b a => on a b) b (piece ++ pieces.flatten)
    rw [matched_append]
    cases matched (fun b a => on a b) b piece <;> cases matched (fun b a => on a b) b pieces.flatten <;> rfl

private theorem probed_pieces (keeps : Bool) (on : α → β → Truth) (r : List β) :
    ∀ pieces : List (List α), (pieces.flatMap fun l => probed keeps on l r) = probed keeps on pieces.flatten r
  | [] => rfl
  | piece :: pieces => by
    rw [List.flatMap_cons, probed_pieces keeps on r pieces, List.flatten_cons]
    unfold probed
    rw [List.flatMap_append]

/-- The join over pieces of its probe side, with one table and one set of flags. -/
def hashedPieces (keeps tracks : Bool) (on : α → β → Truth) (pieces : List (List α)) (r : List β) :
    List (Option α × Option β) :=
  (pieces.flatMap fun l => probed keeps on l r) ++ if tracks then (unmatchedAfter on pieces r).map alone else []

/-- How the probe side is cut into pages and morsels changes no row of the answer and not their order. -/
theorem pieces_are_the_join (keeps tracks : Bool) (on : α → β → Truth) (pieces : List (List α)) (r : List β) :
    hashedPieces keeps tracks on pieces r = hashed keeps tracks on pieces.flatten r := by
  rw [hashed_is]
  unfold hashedPieces
  rw [probed_pieces, untouched_pieces]

/-- Control: told after each piece, a build row that one piece matches is also emitted as unmatched by the other. -/
theorem the_unmatched_are_told_once :
    ¬ (hashed false true (fun a b : Nat => (some (decide (a = b)) : Truth)) [1] [1] ++
        hashed false true (fun a b : Nat => (some (decide (a = b)) : Truth)) [2] [1]).Perm
      (hashed false true (fun a b : Nat => (some (decide (a = b)) : Truth)) [1, 2] [1]) := by
  intro h
  exact absurd (List.Perm.length_eq h) (by decide)

private theorem matched_perm {l m : List α} (h : l.Perm m) (on : β → α → Truth) (b : β) :
    matched on b l = matched on b m := by
  refine Bool.eq_iff_iff.mpr ?_
  unfold matched
  rw [List.any_eq_true, List.any_eq_true]
  exact ⟨fun ⟨a, ha, t⟩ => ⟨a, h.mem_iff.mp ha, t⟩, fun ⟨a, ha, t⟩ => ⟨a, h.mem_iff.mpr ha, t⟩⟩

/-- The order of the probe rows changes only the order of the answer. -/
theorem hashed_probe_order (keeps tracks : Bool) (on : α → β → Truth) {l m : List α} (h : l.Perm m) (r : List β) :
    (hashed keeps tracks on l r).Perm (hashed keeps tracks on m r) := by
  have rest : untouched on l r = untouched on m r := by
    unfold untouched
    exact List.filter_congr fun b _ => congrArg Bool.not (matched_perm h (fun b a => on a b) b)
  rw [hashed_is, hashed_is, rest]
  exact (h.flatMap_right (probedRow keeps on r)).append_right _

private theorem flatMap_agrees {γ δ : Type} {f g : γ → List δ} :
    ∀ rows : List γ, (∀ x ∈ rows, f x = g x) → rows.flatMap f = rows.flatMap g
  | [], _ => rfl
  | x :: rows, h => by
    rw [List.flatMap_cons, List.flatMap_cons, h x (List.mem_cons.mpr (Or.inl rfl)),
      flatMap_agrees rows fun y m => h y (List.mem_cons.mpr (Or.inr m))]

private theorem flatMap_perm {γ δ : Type} {f g : γ → List δ} :
    ∀ rows : List γ, (∀ x ∈ rows, (f x).Perm (g x)) → (rows.flatMap f).Perm (rows.flatMap g)
  | [], _ => List.Perm.refl []
  | x :: rows, h => by
    rw [List.flatMap_cons, List.flatMap_cons]
    exact (h x (List.mem_cons.mpr (Or.inl rfl))).append
      (flatMap_perm rows fun y m => h y (List.mem_cons.mpr (Or.inr m)))

private theorem in_no_part {κ γ : Type} [DecidableEq κ] (x : γ) (k : κ) :
    ∀ parts : List κ, ¬ k ∈ parts → (parts.flatMap fun p => if k = p then [x] else []) = []
  | [], _ => rfl
  | p :: parts, out => by
    rw [List.flatMap_cons, ite_eq_right fun e => out (List.mem_cons.mpr (Or.inl e)),
      in_no_part x k parts fun m => out (List.mem_cons.mpr (Or.inr m))]
    try rfl

private theorem in_one_part {κ γ : Type} [DecidableEq κ] (x : γ) (k : κ) :
    ∀ parts : List κ, parts.Nodup → k ∈ parts → (parts.flatMap fun p => if k = p then [x] else []) = [x]
  | [], _, m => nomatch m
  | p :: parts, nodup, m => by
    have apart := List.nodup_cons.mp nodup
    by_cases e : k = p
    · rw [List.flatMap_cons, ite_eq_left e, in_no_part x k parts fun m => apart.1 (e ▸ m)]
      try rfl
    · rw [List.flatMap_cons, ite_eq_right e, in_one_part x k parts apart.2 ((List.mem_cons.mp m).resolve_left e)]
      try rfl

/-- Rows that are split by a key and put together again are the same rows. -/
theorem parted {κ γ : Type} [DecidableEq κ] (key : γ → κ) (parts : List κ) (nodup : parts.Nodup) :
    ∀ rows : List γ, (∀ x ∈ rows, key x ∈ parts) →
      (parts.flatMap fun p => rows.filter fun x => decide (key x = p)).Perm rows
  | [], _ => by
    have none_left : (parts.flatMap fun p => ([] : List γ).filter fun x => decide (key x = p)) = [] :=
      List.flatMap_eq_nil_iff.mpr fun _ _ => rfl
    exact Same.of_eq .bag none_left
  | x :: rows, inside => by
    have split : ∀ p, ((x :: rows).filter fun x => decide (key x = p)) =
        (if key x = p then [x] else []) ++ rows.filter fun x => decide (key x = p) := by
      intro p
      by_cases e : key x = p
      · rw [List.filter_cons_of_pos (p := fun x => decide (key x = p)) (a := x) (l := rows) (decide_eq_true e),
          ite_eq_left e]
        try rfl
      · rw [List.filter_cons_of_neg (p := fun x => decide (key x = p)) (a := x) (l := rows) (by simp [e]),
          ite_eq_right e]
        try rfl
    have h := flatMap_split (fun p => if key x = p then [x] else [])
      (fun p => rows.filter fun x => decide (key x = p)) parts
    rw [in_one_part x (key x) parts nodup (inside x (List.mem_cons.mpr (Or.inl rfl)))] at h
    rw [funext split]
    exact h.trans ((parted key parts nodup rows fun y m => inside y (List.mem_cons.mpr (Or.inr m))).append_left [x])

/-- Joining each part of the build side with the same part of the probe side answers the whole join. -/
theorem parts_are_the_join {κ : Type} [DecidableEq κ] (partLeft : α → κ) (partRight : β → κ) (on : α → β → Truth)
    (same : ∀ a b, admits (on a b) = true → partRight b = partLeft a) (parts : List κ) (nodup : parts.Nodup)
    (keeps tracks : Bool) (l : List α) (r : List β) (insideLeft : ∀ a ∈ l, partLeft a ∈ parts)
    (insideRight : ∀ b ∈ r, partRight b ∈ parts) :
    (parts.flatMap fun p => hashed keeps tracks on (l.filter fun a => decide (partLeft a = p))
        (r.filter fun b => decide (partRight b = p))).Perm (hashed keeps tracks on l r) := by
  have probe : ∀ p, probed keeps on (l.filter fun a => decide (partLeft a = p))
      (r.filter fun b => decide (partRight b = p)) =
        (l.filter fun a => decide (partLeft a = p)).flatMap (probedRow keeps on r) := by
    intro p
    unfold probed
    refine flatMap_agrees _ fun a m => ?_
    have e : partLeft a = p := of_decide_eq_true (List.mem_filter.mp m).2
    unfold probedRow
    rw [← e, a_bucket_holds_the_matches partLeft partRight on same keeps a r]
  have rest : ∀ p, untouched on (l.filter fun a => decide (partLeft a = p))
      (r.filter fun b => decide (partRight b = p)) =
        (untouched on l r).filter fun b => decide (partRight b = p) := by
    intro p
    unfold untouched
    rw [List.filter_filter, List.filter_filter]
    refine List.filter_congr fun b _ => ?_
    show (!matched (fun b a => on a b) b (l.filter fun a => decide (partLeft a = p)) && decide (partRight b = p)) =
      (decide (partRight b = p) && !matched (fun b a => on a b) b l)
    by_cases e : partRight b = p
    · have m : matched (fun b a => on a b) b (l.filter fun a => decide (partLeft a = p)) =
          matched (fun b a => on a b) b l := by
        refine Bool.eq_iff_iff.mpr ?_
        unfold matched
        rw [List.any_eq_true, List.any_eq_true]
        constructor
        · rintro ⟨a, ha, t⟩
          exact ⟨a, (List.mem_filter.mp ha).1, t⟩
        · rintro ⟨a, ha, t⟩
          exact ⟨a, List.mem_filter.mpr ⟨ha, decide_eq_true ((same a b t).symm.trans e)⟩, t⟩
      rw [m, decide_eq_true e]
      cases matched (fun b a => on a b) b l <;> rfl
    · rw [decide_eq_false e, Bool.and_false, Bool.false_and]
  have one : ∀ p, hashed keeps tracks on (l.filter fun a => decide (partLeft a = p))
      (r.filter fun b => decide (partRight b = p)) =
        (l.filter fun a => decide (partLeft a = p)).flatMap (probedRow keeps on r) ++
          (if tracks then ((untouched on l r).filter fun b => decide (partRight b = p)).map alone else []) := by
    intro p
    rw [hashed_is, probe p, rest p]
  rw [funext one, hashed_is]
  refine (flatMap_split (fun p => (l.filter fun a => decide (partLeft a = p)).flatMap (probedRow keeps on r))
    (fun p => if tracks then ((untouched on l r).filter fun b => decide (partRight b = p)).map alone else [])
    parts).trans (List.Perm.append ?_ ?_)
  · rw [← List.flatMap_assoc]
    exact (parted partLeft parts nodup l insideLeft).flatMap_right (probedRow keeps on r)
  · cases tracks with
    | false =>
      exact Same.of_eq .bag (List.flatMap_eq_nil_iff.mpr fun _ _ => rfl)
    | true =>
      show (parts.flatMap fun p => ((untouched on l r).filter fun b => decide (partRight b = p)).map alone).Perm
        ((untouched on l r).map alone)
      rw [← List.map_flatMap]
      exact (parted partRight parts nodup (untouched on l r) fun b m =>
        insideRight b (List.mem_filter.mp m).1).map alone

/-- A spilled join answers the whole join. For each build part it reads pieces that together hold the probe rows of the
part, in any order, and tells the unmatched rows of the part after the last one. -/
theorem spilled_parts_are_the_join {κ : Type} [DecidableEq κ] (partLeft : α → κ) (partRight : β → κ)
    (on : α → β → Truth) (same : ∀ a b, admits (on a b) = true → partRight b = partLeft a) (parts : List κ)
    (nodup : parts.Nodup) (keeps tracks : Bool) (l : List α) (r : List β) (insideLeft : ∀ a ∈ l, partLeft a ∈ parts)
    (insideRight : ∀ b ∈ r, partRight b ∈ parts) (turns : κ → List (List α))
    (read : ∀ p ∈ parts, (turns p).flatten.Perm (l.filter fun a => decide (partLeft a = p))) :
    (parts.flatMap fun p => hashedPieces keeps tracks on (turns p) (r.filter fun b => decide (partRight b = p))).Perm
      (hashed keeps tracks on l r) := by
  refine List.Perm.trans (flatMap_perm parts fun p m => ?_)
    (parts_are_the_join partLeft partRight on same parts nodup keeps tracks l r insideLeft insideRight)
  rw [pieces_are_the_join]
  exact hashed_probe_order keeps tracks on (read p m) _

/-- Every selection on the left side that `join_push::selection_moves` lets below a join keeps the answer. -/
theorem selection_on_left (kind : JoinKind) (allowed : kind.selectionMoves true = true) (p : Option α → Truth)
    (on : α → β → Truth) (l : List α) (r : List β) :
    Same .bag (select (fun x => p x.1) (joined kind on l r)) (joined kind on (select (fun a => p (some a)) l) r) := by
  cases kind with
  | inner => exact (where_left_moves_iff .neither).mpr rfl α β p on l r
  | left => exact (where_left_moves_iff .left).mpr rfl α β p on l r
  | right => exact absurd allowed (by decide)
  | full => exact absurd allowed (by decide)
  | semi =>
    exact Same.of_eq .bag ((RTDB.Query.Operators.select_project (fun x : Option α × Option β => p x.1)
      (fun a : α => (some a, (none : Option β))) (semiJoin on l r)).trans
      (congrArg (List.map _) (semi_where (fun a => p (some a)) on l r)))
  | anti =>
    exact Same.of_eq .bag ((RTDB.Query.Operators.select_project (fun x : Option α × Option β => p x.1)
      (fun a : α => (some a, (none : Option β))) (antiJoin on l r)).trans
      (congrArg (List.map _) (anti_where (fun a => p (some a)) on l r)))
  | cross => exact (where_left_moves_iff .neither).mpr rfl α β p on l r
  | single => exact (where_left_moves_iff .left).mpr rfl α β p on l r

/-- The same on the right side, whose columns a semi or anti join does not emit. -/
theorem selection_on_right (kind : JoinKind) (notSemi : kind ≠ .semi) (notAnti : kind ≠ .anti)
    (allowed : kind.selectionMoves false = true) (p : Option β → Truth) (on : α → β → Truth) (l : List α)
    (r : List β) :
    Same .bag (select (fun x => p x.2) (joined kind on l r)) (joined kind on l (select (fun b => p (some b)) r)) := by
  cases kind with
  | inner => exact (where_right_moves_iff .neither).mpr rfl α β p on l r
  | left => exact absurd allowed (by decide)
  | right => exact (where_right_moves_iff .right).mpr rfl α β p on l r
  | full => exact absurd allowed (by decide)
  | semi => exact absurd rfl notSemi
  | anti => exact absurd rfl notAnti
  | cross => exact (where_right_moves_iff .neither).mpr rfl α β p on l r
  | single => exact absurd allowed (by decide)

/-- Every conjunct on the left side that `join_push::condition_moves` lets into it keeps the answer. -/
theorem condition_on_left (kind : JoinKind) (allowed : kind.conditionMoves true = true) (p : α → Truth)
    (on : α → β → Truth) (l : List α) (r : List β) :
    Same .bag (joined kind (fun a b => conj (on a b) (p a)) l r) (joined kind on (select p l) r) := by
  cases kind with
  | inner => exact (on_left_moves_iff .neither).mpr rfl α β p on l r
  | left => exact absurd allowed (by decide)
  | right => exact (on_left_moves_iff .right).mpr rfl α β p on l r
  | full => exact absurd allowed (by decide)
  | semi => exact Same.of_eq .bag (congrArg (List.map _) (semi_on_left p on r l))
  | anti => exact absurd allowed (by decide)
  | cross => exact (on_left_moves_iff .neither).mpr rfl α β p on l r
  | single => exact absurd allowed (by decide)

/-- The same on the right side. -/
theorem condition_on_right (kind : JoinKind) (allowed : kind.conditionMoves false = true) (p : β → Truth)
    (on : α → β → Truth) (l : List α) (r : List β) :
    Same .bag (joined kind (fun a b => conj (on a b) (p b)) l r) (joined kind on l (select p r)) := by
  have tested : (fun a => matched (fun a b => conj (on a b) (p b)) a r) = fun a => matched on a (select p r) :=
    funext fun a => matched_on_right on p a r
  cases kind with
  | inner => exact (on_right_moves_iff .neither).mpr rfl α β p on l r
  | left => exact (on_right_moves_iff .left).mpr rfl α β p on l r
  | right => exact absurd allowed (by decide)
  | full => exact absurd allowed (by decide)
  | semi =>
    exact Same.of_eq .bag (congrArg (fun member : α → Bool =>
      (l.filter fun a => keepsMember true (member a)).map fun a => (some a, (none : Option β))) tested)
  | anti =>
    exact Same.of_eq .bag (congrArg (fun member : α → Bool =>
      (l.filter fun a => keepsMember false (member a)).map fun a => (some a, (none : Option β))) tested)
  | cross => exact (on_right_moves_iff .neither).mpr rfl α β p on l r
  | single => exact absurd allowed (by decide)

/-! ### Join key filters

A join leaves rows out of its inputs that cannot meet an equality: a Bloom filter or a set of ids that keeps every row
that can. Two such filters reach a side of a join.

* The join's own filter keeps every probe row that the condition accepts with some build row. Then the filter is a
  conjunct that the condition implies, so `JoinKind.conditionMoves` decides which side it reaches
  (`own_filter_on_left`, `own_filter_on_right`).
* The filter of a join above keeps every row that the equality `p` over the output can accept. The equality never accepts
  NULL. The join above reads the same rows whichever side the filter reaches (`filter_on_left`, `filter_on_right`), but
  a single-row join must see each match on its right side, to refuse a second one
  (`Decorrelate.Controls.a_dropped_match_hides_the_refusal`). `JoinKind.filterPasses` leaves that side out. -/

/-- Two conditions that accept the same pairs join the same rows. -/
theorem joined_accepts (kind : JoinKind) (on on' : α → β → Truth) (same : ∀ a b, admits (on a b) = admits (on' a b))
    (l : List α) (r : List β) : joined kind on l r = joined kind on' l r := by
  cases kind <;>
    simp only [joined, keptJoin, fullJoin, join, select, leftJoin, matchFor, semiJoin, antiJoin, matched,
      RTDB.Query.OuterJoin.accepts, same]

/-- A filter that keeps each left row the condition accepts with some right row is a conjunct of the condition. -/
theorem own_filter_on_left (kind : JoinKind) (allowed : kind.conditionMoves true = true) (keep : α → Bool)
    (on : α → β → Truth) (kept : ∀ a b, admits (on a b) = true → keep a = true) (l : List α) (r : List β) :
    Same .bag (joined kind on (l.filter keep) r) (joined kind on l r) := by
  have implied : ∀ a b, admits (conj (on a b) (some (keep a))) = admits (on a b) := by
    intro a b
    have here := kept a b
    cases h : on a b with
    | none => cases keep a <;> rfl
    | some t =>
      cases t with
      | false => cases keep a <;> rfl
      | true =>
        have held := here (by simp [h, admits])
        rw [held]
        try rfl
  have moved := condition_on_left kind allowed (fun a => some (keep a)) on l r
  rw [joined_accepts kind _ on implied l r] at moved
  exact moved.symm

/-- The same on the right side. -/
theorem own_filter_on_right (kind : JoinKind) (allowed : kind.conditionMoves false = true) (keep : β → Bool)
    (on : α → β → Truth) (kept : ∀ a b, admits (on a b) = true → keep b = true) (l : List α) (r : List β) :
    Same .bag (joined kind on l (r.filter keep)) (joined kind on l r) := by
  have implied : ∀ a b, admits (conj (on a b) (some (keep b))) = admits (on a b) := by
    intro a b
    have here := kept a b
    cases h : on a b with
    | none => cases keep b <;> rfl
    | some t =>
      cases t with
      | false => cases keep b <;> rfl
      | true =>
        have held := here (by simp [h, admits])
        rw [held]
        try rfl
  have moved := condition_on_right kind allowed (fun b => some (keep b)) on l r
  rw [joined_accepts kind _ on implied l r] at moved
  exact moved.symm

/-- A selection after a filter that keeps all the rows it can accept is the selection alone. -/
private theorem select_kept (q : α → Truth) (keep : α → Bool) (kept : ∀ a, admits (q a) = true → keep a = true)
    (l : List α) : select q (l.filter keep) = select q l := by
  unfold select
  rw [List.filter_filter]
  apply List.filter_congr
  intro a _
  cases h : admits (q a) with
  | false => simp
  | true => simp [kept a h]

/-- The matches of `b` that `q` accepts, where `q` refuses the null extension. -/
private theorem accepted_matches (q : Option α → Truth) (absent : admits (q none) = false) (on : β → α → Truth) (b : β)
    (l : List α) :
    (matchFor on b l).filter (fun m => admits (q m)) =
      ((l.filter fun a => admits (q (some a))).filter fun a => admits (on b a)).map some := by
  rw [filter_comm, matchFor_extend]
  cases l.filter (fun a => admits (on b a)) with
  | nil => simp [extend, absent]
  | cons a rest =>
    show ((a :: rest).map some).filter (fun m => admits (q m)) = _
    rw [List.filter_map]
    try rfl

/-- The accepted rows of a left join do not depend on the right rows that a sound filter leaves out. -/
private theorem left_join_kept (q : Option α → Truth) (absent : admits (q none) = false) (keep : α → Bool)
    (kept : ∀ a, admits (q (some a)) = true → keep a = true) (on : β → α → Truth) (l : List α) :
    ∀ r : List β, select (fun x : β × Option α => q x.2) (leftJoin on r (l.filter keep)) =
      select (fun x : β × Option α => q x.2) (leftJoin on r l)
  | [] => rfl
  | b :: r => by
    have head : ∀ m : List (Option α), select (fun x : β × Option α => q x.2) (m.map fun a => (b, a)) =
        (m.filter fun a => admits (q a)).map fun a => (b, a) :=
      fun m => RTDB.Query.Operators.select_project (fun x : β × Option α => q x.2) (fun a => (b, a)) m
    have same : (l.filter keep).filter (fun a => admits (q (some a))) = l.filter fun a => admits (q (some a)) :=
      select_kept (fun a => q (some a)) keep kept l
    show select _ (((matchFor on b (l.filter keep)).map fun a => (b, a)) ++ leftJoin on r (l.filter keep)) =
      select _ (((matchFor on b l).map fun a => (b, a)) ++ leftJoin on r l)
    rw [select_append, select_append, head, head, accepted_matches q absent, accepted_matches q absent, same,
      left_join_kept q absent keep kept on l r]

/-- The rows of a full join that an equality on its right column accepts. -/
private theorem full_join_kept_right (p : Option β → Truth) (absent : admits (p none) = false) (keep : β → Bool)
    (kept : ∀ b, admits (p (some b)) = true → keep b = true) (on : α → β → Truth) (l : List α) (r : List β) :
    select (fun x : Option α × Option β => p x.2) (fullJoin on l (r.filter keep)) =
      select (fun x : Option α × Option β => p x.2) (fullJoin on l r) := by
  have matches_ : ∀ r : List β, select (fun x : Option α × Option β => p x.2)
      ((leftJoin on l r).map fun x => (some x.1, x.2)) =
        (select (fun x : α × Option β => p x.2) (leftJoin on l r)).map fun x => (some x.1, x.2) :=
    fun r => RTDB.Query.Operators.select_project (fun x : Option α × Option β => p x.2) _ (leftJoin on l r)
  have alone : ∀ r : List β, select (fun x : Option α × Option β => p x.2)
      ((r.filter fun b => !matched (fun b a => on a b) b l).map fun b => ((none : Option α), some b)) =
        ((r.filter fun b => admits (p (some b))).filter fun b => !matched (fun b a => on a b) b l).map
          fun b => ((none : Option α), some b) := by
    intro r
    rw [RTDB.Query.Operators.select_project (fun x : Option α × Option β => p x.2) (fun b => (none, some b)), filter_comm]
    try rfl
  have same : (r.filter keep).filter (fun b => admits (p (some b))) = r.filter fun b => admits (p (some b)) :=
    select_kept (fun b => p (some b)) keep kept r
  unfold fullJoin
  rw [select_append, select_append, matches_, matches_, alone, alone, same, left_join_kept p absent keep kept on r l]

/-- The filter of an equality above reaches the left side of a join of any kind. -/
theorem filter_on_left (kind : JoinKind) (p : Option α → Truth) (absent : admits (p none) = false) (keep : α → Bool)
    (kept : ∀ a, admits (p (some a)) = true → keep a = true) (on : α → β → Truth) (l : List α) (r : List β) :
    Same .bag (select (fun x => p x.1) (joined kind on (l.filter keep) r))
      (select (fun x => p x.1) (joined kind on l r)) := by
  have moved : ∀ kind : JoinKind, kind.selectionMoves true = true →
      Same .bag (select (fun x => p x.1) (joined kind on (l.filter keep) r))
        (select (fun x => p x.1) (joined kind on l r)) := fun kind allowed =>
    ((selection_on_left kind allowed p on (l.filter keep) r).trans
      (Same.of_eq .bag (congrArg (fun l => joined kind on l r) (select_kept (fun a => p (some a)) keep kept l)))).trans
        (selection_on_left kind allowed p on l r).symm
  cases kind with
  | inner => exact moved .inner rfl
  | left => exact moved .left rfl
  | right =>
    have carried : ∀ l : List α, select (fun x : Option α × Option β => p x.1) (joined .right on l r) =
        (select (fun x : β × Option α => p x.2) (leftJoin (fun b a => on a b) r l)).map fun x => (x.2, some x.1) :=
      fun l => RTDB.Query.Operators.select_project (fun x : Option α × Option β => p x.1) _
        (leftJoin (fun b a => on a b) r l)
    rw [carried, carried, left_join_kept p absent keep kept (fun b a => on a b) l r]
    exact Same.refl .bag _
  | full =>
    have extended : ∀ l : List α, select (fun x : Option α × Option β => p x.1) (joined .full on l r) =
        select (fun x : Option α × Option β => p x.1) (joined .left on l r) := by
      intro l
      have none_left : ∀ rows : List β, select (fun x : Option α × Option β => p x.1)
          (rows.map fun b => ((none : Option α), some b)) = [] := by
        intro rows
        unfold select
        rw [List.filter_eq_nil_iff]
        intro x found
        obtain ⟨b, _, rfl⟩ := List.mem_map.mp found
        simp [absent]
      show select _ (fullJoin on l r) = _
      unfold fullJoin
      rw [select_append, none_left, List.append_nil]
      try rfl
    rw [extended, extended]
    exact moved .left rfl
  | semi => exact moved .semi rfl
  | anti => exact moved .anti rfl
  | cross => exact moved .cross rfl
  | single => exact moved .single rfl

/-- It reaches the right side of each join that emits its right rows and refuses no second match. -/
theorem filter_on_right (kind : JoinKind) (allowed : kind.filterPasses false = true) (p : Option β → Truth)
    (absent : admits (p none) = false) (keep : β → Bool) (kept : ∀ b, admits (p (some b)) = true → keep b = true)
    (on : α → β → Truth) (l : List α) (r : List β) :
    Same .bag (select (fun x => p x.2) (joined kind on l (r.filter keep)))
      (select (fun x => p x.2) (joined kind on l r)) := by
  have moved : ∀ kind : JoinKind, kind ≠ .semi → kind ≠ .anti → kind.selectionMoves false = true →
      Same .bag (select (fun x => p x.2) (joined kind on l (r.filter keep)))
        (select (fun x => p x.2) (joined kind on l r)) := fun kind notSemi notAnti allowed =>
    ((selection_on_right kind notSemi notAnti allowed p on l (r.filter keep)).trans
      (Same.of_eq .bag (congrArg (fun r => joined kind on l r) (select_kept (fun b => p (some b)) keep kept r)))).trans
        (selection_on_right kind notSemi notAnti allowed p on l r).symm
  cases kind with
  | inner => exact moved .inner (by decide) (by decide) rfl
  | left =>
    have carried : ∀ r : List β, select (fun x : Option α × Option β => p x.2) (joined .left on l r) =
        (select (fun x : α × Option β => p x.2) (leftJoin on l r)).map fun x => (some x.1, x.2) :=
      fun r => RTDB.Query.Operators.select_project (fun x : Option α × Option β => p x.2) _ (leftJoin on l r)
    rw [carried, carried, left_join_kept p absent keep kept on r l]
    exact Same.refl .bag _
  | right => exact moved .right (by decide) (by decide) rfl
  | full => exact Same.of_eq .bag (full_join_kept_right p absent keep kept on l r)
  | semi => exact absurd allowed (by decide)
  | anti => exact absurd allowed (by decide)
  | cross => exact moved .cross (by decide) (by decide) rfl
  | single => exact absurd allowed (by decide)

end Membership

/-! ### A selection that rejects the null extension undoes a left join -/

/-- A `WHERE` that never accepts the null extension reads a left join as the inner one. -/
theorem left_is_inner {α β : Type} (p : α × Option β → Truth) (rejects : ∀ a, admits (p (a, none)) = false)
    (on : α → β → Truth) (r : List β) :
    ∀ l : List α, select p (leftJoin on l r) =
      select p ((join (fun x => on x.1 x.2) l r).map fun x => (x.1, some x.2))
  | [] => rfl
  | a :: l => by
    have head : select p ((matchFor on a r).map fun b => (a, b)) =
        select p ((r.filter fun b => admits (on a b)).map fun b => (a, some b)) := by
      rw [matchFor_extend]
      cases r.filter (fun b => admits (on a b)) with
      | nil =>
        show List.filter (fun x => admits (p x)) [(a, none)] = []
        rw [List.filter_cons, rejects a]
        try rfl
      | cons b rest =>
        show select p (((b :: rest).map some).map fun b => (a, b)) = _
        rw [List.map_map]
        try rfl
    have pairs : select (fun x : α × β => on x.1 x.2) (r.map fun b => (a, b)) =
        (r.filter fun b => admits (on a b)).map fun b => (a, b) :=
      RTDB.Query.Operators.select_project (fun x : α × β => on x.1 x.2) (fun b => (a, b)) r
    show select p (((matchFor on a r).map fun b => (a, b)) ++ leftJoin on l r) =
      select p ((select (fun x => on x.1 x.2) ((r.map fun b => (a, b)) ++ cross l r)).map fun x => (x.1, some x.2))
    rw [select_append, head, left_is_inner p rejects on r l, select_append, pairs, List.map_append, select_append,
      List.map_map]
    try rfl

/-! ## `DISTINCT` and the set operations -/

section Distinct

variable {α : Type} [DecidableEq α]

/-- One row of each class. -/
def distinct (rows : List α) : List α := RTDB.Query.Aggregates.dedup (fun a b => decide (a = b)) rows

theorem distinct_cons (a : α) (rows : List α) :
    distinct (a :: rows) = if a ∈ distinct rows then distinct rows else a :: distinct rows := by
  show (if (distinct rows).any (fun b => decide (a = b)) = true then distinct rows else a :: distinct rows) = _
  by_cases h : a ∈ distinct rows
  · have t : (distinct rows).any (fun b => decide (a = b)) = true :=
      List.any_eq_true.mpr ⟨a, h, decide_eq_true rfl⟩
    rw [ite_eq_left t, ite_eq_left h]
  · have t : ¬ (distinct rows).any (fun b => decide (a = b)) = true := by
      intro t
      obtain ⟨b, hb, e⟩ := List.any_eq_true.mp t
      have e : a = b := of_decide_eq_true e
      apply h
      rw [e]
      exact hb
    rw [ite_eq_right t, ite_eq_right h]

theorem mem_distinct (x : α) (rows : List α) : x ∈ distinct rows ↔ x ∈ rows := by
  induction rows with
  | nil => exact Iff.rfl
  | cons a rows ih =>
    rw [distinct_cons]
    by_cases h : a ∈ distinct rows
    · rw [ite_eq_left h]
      constructor
      · exact fun hx => List.mem_cons_of_mem a (ih.mp hx)
      · intro hx
        rcases List.mem_cons.mp hx with e | hx
        · rw [e]
          exact h
        · exact ih.mpr hx
    · rw [ite_eq_right h, List.mem_cons, List.mem_cons, ih]

theorem distinct_nodup (rows : List α) : (distinct rows).Nodup := by
  induction rows with
  | nil => exact List.nodup_nil
  | cons a rows ih =>
    rw [distinct_cons]
    by_cases h : a ∈ distinct rows
    · rw [ite_eq_left h]
      exact ih
    · rw [ite_eq_right h]
      exact List.nodup_cons.mpr ⟨h, ih⟩

omit [DecidableEq α] in
private theorem nodup_bag {a b : List α} (na : a.Nodup) (nb : b.Nodup) (h : ∀ x, x ∈ a ↔ x ∈ b) : Same .bag a b :=
  (List.perm_ext_iff_of_nodup na nb).mpr h

/-- `DISTINCT` turns equal members into equal bags. -/
theorem distinct_same {a b : List α} (h : Same .members a b) : Same .bag (distinct a) (distinct b) := by
  have h : ∀ x, x ∈ a ↔ x ∈ b := h
  exact nodup_bag (distinct_nodup a) (distinct_nodup b) fun x =>
    (mem_distinct x a).trans ((h x).trans (mem_distinct x b).symm)

/-- `DISTINCT` is invisible to an observer of members, such as the tested side of a semi join. -/
theorem distinct_members (rows : List α) : Same .members (distinct rows) rows := by
  show ∀ x, x ∈ distinct rows ↔ x ∈ rows
  exact fun x => mem_distinct x rows

theorem distinct_idem (rows : List α) : Same .bag (distinct (distinct rows)) (distinct rows) :=
  distinct_same (distinct_members rows)

/-- A selection moves below `DISTINCT`. -/
theorem distinct_where (p : α → Truth) (rows : List α) :
    Same .bag (select p (distinct rows)) (distinct (select p rows)) := by
  refine nodup_bag (List.Pairwise.filter _ (distinct_nodup rows)) (distinct_nodup _) fun x => ?_
  rw [mem_distinct]
  unfold select
  rw [List.mem_filter, List.mem_filter, mem_distinct]

/-- `UNION`: the inputs' own `DISTINCT` is redundant. -/
theorem union_distinct (a b : List α) : Same .bag (distinct (distinct a ++ distinct b)) (distinct (a ++ b)) :=
  distinct_same (append_same (distinct_members a) (distinct_members b))

/-- Set operations put rows together, NULL with NULL, so their condition is never unknown. -/
def together (a b : α) : Truth := some (decide (a = b))

def intersect (a b : List α) : List α := distinct (semiJoin together a b)

def except (a b : List α) : List α := distinct (antiJoin together a b)

private theorem matched_together (x : α) (rows : List α) : matched together x rows = true ↔ x ∈ rows := by
  unfold matched
  rw [List.any_eq_true]
  constructor
  · rintro ⟨y, hy, t⟩
    have t : decide (x = y) = true := t
    rw [of_decide_eq_true t]
    exact hy
  · exact fun hx => ⟨x, hx, show decide (x = x) = true from decide_eq_true rfl⟩

theorem mem_intersect (x : α) (a b : List α) : x ∈ intersect a b ↔ x ∈ a ∧ x ∈ b := by
  unfold intersect semiJoin
  rw [mem_distinct, List.mem_filter]
  exact and_congr Iff.rfl (matched_together x b)

theorem mem_except (x : α) (a b : List α) : x ∈ except a b ↔ x ∈ a ∧ ¬ x ∈ b := by
  unfold except antiJoin
  rw [mem_distinct, List.mem_filter]
  refine and_congr Iff.rfl ?_
  show (!matched together x b) = true ↔ ¬ x ∈ b
  rw [← matched_together x b]
  cases matched together x b <;> decide

/-! `INTERSECT ALL` and `EXCEPT ALL` pair each row of the first input with one equal row of the second that no earlier
row took. `INTERSECT ALL` keeps the paired rows and `EXCEPT ALL` the others, in the order of the first input.
Rust `batches::BatchSet` decides each row by `join_sides::keeps_member`, linked to `OuterJoin.keepsMember`
(`intersectAll_step`, `exceptAll_step`). The index that holds the second input keeps a flag at each row. A search takes
the first equal row that stands (Rust `take_once`, Verus area and link area `take_once`), which is `takeFirst`, and a scan
that searches this way is the set operation (`the_index_answers_intersectAll`, `the_index_answers_exceptAll`). The index
looks only at the rows of one hash, which changes no search (`a_bucket_takes_for_all`). -/

def intersectAll : List α → List α → List α
  | [], _ => []
  | a :: l, r => if a ∈ r then a :: intersectAll l (r.erase a) else intersectAll l r

def exceptAll : List α → List α → List α
  | [], _ => []
  | a :: l, r => if a ∈ r then exceptAll l (r.erase a) else a :: exceptAll l r

/-- One row of the scan: the row is kept as a semi join keeps it, and the row it matched is taken. -/
theorem intersectAll_step (a : α) (l r : List α) :
    intersectAll (a :: l) r =
      if keepsMember true (decide (a ∈ r)) = true then a :: intersectAll l (r.erase a)
      else intersectAll l (r.erase a) := by
  by_cases h : a ∈ r
  · have step : intersectAll (a :: l) r = a :: intersectAll l (r.erase a) := by
      show (if a ∈ r then a :: intersectAll l (r.erase a) else intersectAll l r) = _
      exact ite_eq_left h
    rw [step, decide_eq_true h]
    try rfl
  · have step : intersectAll (a :: l) r = intersectAll l r := by
      show (if a ∈ r then a :: intersectAll l (r.erase a) else intersectAll l r) = _
      exact ite_eq_right h
    rw [step, decide_eq_false h, List.erase_of_not_mem h]
    try rfl

/-- One row of the scan: the row is kept as an anti join keeps it, and the row it matched is taken. -/
theorem exceptAll_step (a : α) (l r : List α) :
    exceptAll (a :: l) r =
      if keepsMember false (decide (a ∈ r)) = true then a :: exceptAll l (r.erase a)
      else exceptAll l (r.erase a) := by
  by_cases h : a ∈ r
  · have step : exceptAll (a :: l) r = exceptAll l (r.erase a) := by
      show (if a ∈ r then exceptAll l (r.erase a) else a :: exceptAll l r) = _
      exact ite_eq_left h
    rw [step, decide_eq_true h]
    try rfl
  · have step : exceptAll (a :: l) r = a :: exceptAll l r := by
      show (if a ∈ r then exceptAll l (r.erase a) else a :: exceptAll l r) = _
      exact ite_eq_right h
    rw [step, decide_eq_false h, List.erase_of_not_mem h]
    try rfl

/-- The rows of an index that can still answer, each with its flag in `rows`. -/
def standing (all : Bool) (rows : List (α × Bool)) : List α :=
  (rows.filter fun x => standsFor all x.2).map Prod.fst

/-- A search for `a`: the first equal row that stands is taken, and there is no answer without one. -/
def takeFirst (all : Bool) (a : α) : List (α × Bool) → Option (List (α × Bool))
  | [] => none
  | x :: rows =>
    if (standsFor all x.2 && decide (a = x.1)) = true then some ((x.1, takenAfter all x.2) :: rows)
    else (takeFirst all a rows).map fun rest => x :: rest

omit [DecidableEq α] in
private theorem standing_open {all : Bool} {x : α × Bool} (h : standsFor all x.2 = true) (rows : List (α × Bool)) :
    standing all (x :: rows) = x.1 :: standing all rows := by
  unfold standing
  rw [List.filter_cons_of_pos (p := fun x : α × Bool => standsFor all x.2) (a := x) (l := rows) h, List.map_cons]

omit [DecidableEq α] in
private theorem standing_taken {all : Bool} {x : α × Bool} (h : standsFor all x.2 = false) (rows : List (α × Bool)) :
    standing all (x :: rows) = standing all rows := by
  unfold standing
  rw [List.filter_cons_of_neg (p := fun x : α × Bool => standsFor all x.2) (a := x) (l := rows) (by simp [h])]

omit [DecidableEq α] in
private theorem found_behind (x : α × Bool) (found : Option (List (α × Bool))) :
    (found.map fun rest => x :: rest).isSome = found.isSome := by
  cases found <;> rfl

omit [DecidableEq α] in
private theorem rows_behind (x : α × Bool) (rows : List (α × Bool)) (found : Option (List (α × Bool))) :
    (found.map fun rest => x :: rest).getD (x :: rows) = x :: found.getD rows := by
  cases found <;> rfl

/-- A search answers exactly when an equal row stands. -/
theorem takeFirst_finds (all : Bool) (a : α) (rows : List (α × Bool)) :
    (takeFirst all a rows).isSome = decide (a ∈ standing all rows) := by
  induction rows with
  | nil => simp [takeFirst, standing]
  | cons x rows ih =>
    show (if (standsFor all x.2 && decide (a = x.1)) = true then some ((x.1, takenAfter all x.2) :: rows)
      else (takeFirst all a rows).map fun rest => x :: rest).isSome = _
    by_cases s : standsFor all x.2 = true
    · rw [standing_open s]
      by_cases e : a = x.1
      · have c : (standsFor all x.2 && decide (a = x.1)) = true := by simp [s, e]
        rw [ite_eq_left c]
        exact (decide_eq_true (List.mem_cons.mpr (Or.inl e))).symm
      · have c : ¬ (standsFor all x.2 && decide (a = x.1)) = true := by simp [e]
        rw [ite_eq_right c, found_behind, ih]
        exact decide_eq_decide.mpr
          ⟨fun h => List.mem_cons.mpr (Or.inr h), fun h => (List.mem_cons.mp h).resolve_left e⟩
    · have t : standsFor all x.2 = false := Bool.eq_false_iff.mpr s
      have c : ¬ (standsFor all x.2 && decide (a = x.1)) = true := by simp [t]
      rw [ite_eq_right c, standing_taken t, found_behind, ih]

/-- With `all`, a search takes one equal row from those that stand, and nothing when none is equal. -/
theorem takeFirst_erases (a : α) (rows : List (α × Bool)) :
    standing true ((takeFirst true a rows).getD rows) = (standing true rows).erase a := by
  induction rows with
  | nil => simp [takeFirst, standing]
  | cons x rows ih =>
    show standing true ((if (standsFor true x.2 && decide (a = x.1)) = true then
        some ((x.1, takenAfter true x.2) :: rows)
      else (takeFirst true a rows).map fun rest => x :: rest).getD (x :: rows)) = _
    by_cases s : standsFor true x.2 = true
    · by_cases e : a = x.1
      · have gone : standing true ((x.1, takenAfter true x.2) :: rows) = standing true rows :=
          standing_taken (x := (x.1, takenAfter true x.2)) rfl rows
        have c : (standsFor true x.2 && decide (a = x.1)) = true := by simp [s, e]
        rw [ite_eq_left c, standing_open s]
        exact gone.trans (by rw [e, List.erase_cons_head])
      · have c : ¬ (standsFor true x.2 && decide (a = x.1)) = true := by simp [e]
        rw [ite_eq_right c, rows_behind, standing_open s, standing_open s, ih,
          List.erase_cons_tail fun t => e (beq_iff_eq.mp t).symm]
    · have t : standsFor true x.2 = false := Bool.eq_false_iff.mpr s
      have c : ¬ (standsFor true x.2 && decide (a = x.1)) = true := by simp [t]
      rw [ite_eq_right c, rows_behind, standing_taken t, standing_taken t, ih]

/-- Without `all`, a search leaves every row as it was. -/
theorem takeFirst_keeps (a : α) (rows : List (α × Bool)) : (takeFirst false a rows).getD rows = rows := by
  induction rows with
  | nil => rfl
  | cons x rows ih =>
    show (if (standsFor false x.2 && decide (a = x.1)) = true then some ((x.1, takenAfter false x.2) :: rows)
      else (takeFirst false a rows).map fun rest => x :: rest).getD (x :: rows) = _
    by_cases e : a = x.1
    · have c : (standsFor false x.2 && decide (a = x.1)) = true := by simp [standsFor, e]
      rw [ite_eq_left c]
      try rfl
    · have c : ¬ (standsFor false x.2 && decide (a = x.1)) = true := by simp [e]
      rw [ite_eq_right c, rows_behind, ih]

/-- The scan of a set operation with `ALL`: each row of the first input searches the index of the second. -/
def scanAll (semi : Bool) : List α → List (α × Bool) → List α
  | [], _ => []
  | a :: l, rows =>
    if keepsMember semi (takeFirst true a rows).isSome = true then
      a :: scanAll semi l ((takeFirst true a rows).getD rows)
    else scanAll semi l ((takeFirst true a rows).getD rows)

private theorem scan_intersects : ∀ (l : List α) (rows : List (α × Bool)),
    scanAll true l rows = intersectAll l (standing true rows)
  | [], _ => rfl
  | a :: l, rows => by
    show (if keepsMember true (takeFirst true a rows).isSome = true then
        a :: scanAll true l ((takeFirst true a rows).getD rows)
      else scanAll true l ((takeFirst true a rows).getD rows)) = _
    rw [intersectAll_step, scan_intersects l, takeFirst_erases, takeFirst_finds]

private theorem scan_excepts : ∀ (l : List α) (rows : List (α × Bool)),
    scanAll false l rows = exceptAll l (standing true rows)
  | [], _ => rfl
  | a :: l, rows => by
    show (if keepsMember false (takeFirst true a rows).isSome = true then
        a :: scanAll false l ((takeFirst true a rows).getD rows)
      else scanAll false l ((takeFirst true a rows).getD rows)) = _
    rw [exceptAll_step, scan_excepts l, takeFirst_erases, takeFirst_finds]

omit [DecidableEq α] in
private theorem all_stand : ∀ r : List α, standing true (r.map fun b => (b, false)) = r
  | [] => rfl
  | b :: r => by
    rw [List.map_cons, standing_open (x := (b, false)) rfl, all_stand r]

theorem the_index_answers_intersectAll (l r : List α) :
    scanAll true l (r.map fun b => (b, false)) = intersectAll l r := by
  rw [scan_intersects, all_stand]

theorem the_index_answers_exceptAll (l r : List α) :
    scanAll false l (r.map fun b => (b, false)) = exceptAll l r := by
  rw [scan_excepts, all_stand]

/-- The rows of one hash hold every row equal to `a`, and taking one there takes it from the whole and from no other hash.
Equal rows have one hash because the hash is a function of the row. -/
theorem a_bucket_takes_for_all {η : Type} [DecidableEq η] (hash : α → η) (a : α) (r : List α) :
    (a ∈ r.filter (fun b => decide (hash b = hash a)) ↔ a ∈ r) ∧
      ∀ h, (r.erase a).filter (fun b => decide (hash b = h)) =
        if h = hash a then (r.filter fun b => decide (hash b = h)).erase a
        else r.filter fun b => decide (hash b = h) := by
  refine ⟨⟨fun m => (List.mem_filter.mp m).1, fun m => List.mem_filter.mpr ⟨m, decide_eq_true rfl⟩⟩, fun h => ?_⟩
  rw [← List.erase_filter]
  by_cases e : h = hash a
  · rw [ite_eq_left e]
  · rw [ite_eq_right e]
    exact List.erase_of_not_mem fun m => e (of_decide_eq_true (List.mem_filter.mp m).2).symm

/-- `INTERSECT ALL` keeps the smaller number of copies. -/
theorem count_intersectAll (x : α) : ∀ l r : List α, (intersectAll l r).count x = min (l.count x) (r.count x)
  | [], r => (Nat.zero_min (r.count x)).symm
  | a :: l, r => by
    by_cases h : a ∈ r
    · have step : intersectAll (a :: l) r = a :: intersectAll l (r.erase a) := by
        show (if a ∈ r then a :: intersectAll l (r.erase a) else intersectAll l r) = _
        exact ite_eq_left h
      have held : 0 < r.count a := List.count_pos_iff.mpr h
      rw [step, List.count_cons, List.count_cons, count_intersectAll x l (r.erase a), List.count_erase]
      by_cases e : a = x
      · rw [e] at held
        rw [ite_eq_left (beq_iff_eq.mpr e)]
        omega
      · rw [ite_eq_right fun t => e (beq_iff_eq.mp t)]
        omega
    · have step : intersectAll (a :: l) r = intersectAll l r := by
        show (if a ∈ r then a :: intersectAll l (r.erase a) else intersectAll l r) = _
        exact ite_eq_right h
      have missing : r.count a = 0 := List.count_eq_zero.mpr h
      rw [step, List.count_cons, count_intersectAll x l r]
      by_cases e : a = x
      · rw [e] at missing
        rw [ite_eq_left (beq_iff_eq.mpr e)]
        omega
      · rw [ite_eq_right fun t => e (beq_iff_eq.mp t)]
        omega

/-- `EXCEPT ALL` removes one copy for each copy in the second input. -/
theorem count_exceptAll (x : α) : ∀ l r : List α, (exceptAll l r).count x = l.count x - r.count x
  | [], r => (Nat.zero_sub (r.count x)).symm
  | a :: l, r => by
    by_cases h : a ∈ r
    · have step : exceptAll (a :: l) r = exceptAll l (r.erase a) := by
        show (if a ∈ r then exceptAll l (r.erase a) else a :: exceptAll l r) = _
        exact ite_eq_left h
      have held : 0 < r.count a := List.count_pos_iff.mpr h
      rw [step, List.count_cons, count_exceptAll x l (r.erase a), List.count_erase]
      by_cases e : a = x
      · rw [e] at held
        rw [ite_eq_left (beq_iff_eq.mpr e)]
        omega
      · rw [ite_eq_right fun t => e (beq_iff_eq.mp t)]
        omega
    · have step : exceptAll (a :: l) r = a :: exceptAll l r := by
        show (if a ∈ r then exceptAll l (r.erase a) else a :: exceptAll l r) = _
        exact ite_eq_right h
      have missing : r.count a = 0 := List.count_eq_zero.mpr h
      rw [step, List.count_cons, List.count_cons, count_exceptAll x l r]
      by_cases e : a = x
      · rw [e] at missing
        rw [ite_eq_left (beq_iff_eq.mpr e)]
        omega
      · rw [ite_eq_right fun t => e (beq_iff_eq.mp t)]
        omega

/-- `INTERSECT ALL` needs both inputs as bags. -/
theorem intersectAll_same {a a' b b' : List α} (left : Same .bag a a') (right : Same .bag b b') :
    Same .bag (intersectAll a b) (intersectAll a' b') := by
  have left : a.Perm a' := left
  have right : b.Perm b' := right
  exact List.perm_iff_count.mpr fun x => by
    rw [count_intersectAll, count_intersectAll, left.count_eq x, right.count_eq x]

/-- `EXCEPT ALL` needs both inputs as bags. -/
theorem exceptAll_same {a a' b b' : List α} (left : Same .bag a a') (right : Same .bag b b') :
    Same .bag (exceptAll a b) (exceptAll a' b') := by
  have left : a.Perm a' := left
  have right : b.Perm b' := right
  exact List.perm_iff_count.mpr fun x => by
    rw [count_exceptAll, count_exceptAll, left.count_eq x, right.count_eq x]

/-- `INTERSECT ALL` does not depend on which input comes first. -/
theorem intersectAll_comm (a b : List α) : Same .bag (intersectAll a b) (intersectAll b a) :=
  List.perm_iff_count.mpr fun x => by
    rw [count_intersectAll, count_intersectAll, Nat.min_comm]

/-- Every row of the first input is in exactly one of the two answers. -/
theorem intersectAll_exceptAll (a b : List α) : Same .bag (intersectAll a b ++ exceptAll a b) a :=
  List.perm_iff_count.mpr fun x => by
    rw [List.count_append, count_intersectAll, count_exceptAll]
    omega

/-- `INTERSECT` is `INTERSECT ALL` with one copy of each row. -/
theorem distinct_intersectAll (a b : List α) : Same .bag (distinct (intersectAll a b)) (intersect a b) := by
  refine nodup_bag (distinct_nodup _) (distinct_nodup _) fun x => ?_
  have both : 0 < (intersectAll a b).count x ↔ x ∈ intersectAll a b := List.count_pos_iff
  have first : 0 < a.count x ↔ x ∈ a := List.count_pos_iff
  have second : 0 < b.count x ↔ x ∈ b := List.count_pos_iff
  rw [mem_distinct, mem_intersect, ← both, ← first, ← second, count_intersectAll]
  omega

/-- `EXCEPT` is not `EXCEPT ALL` with one copy of each row: a copy may outlive its pairs. -/
theorem distinct_exceptAll_is_not_except : distinct (exceptAll [1, 1] [1]) = [1] ∧ except [1, 1] [1] = [] := by
  decide

private theorem count_where (p : α → Truth) (x : α) (rows : List α) :
    (select p rows).count x = if admits (p x) = true then rows.count x else 0 := by
  unfold select
  by_cases h : admits (p x) = true
  · rw [ite_eq_left h]
    exact List.count_filter h
  · rw [ite_eq_right h]
    exact List.count_eq_zero.mpr fun found => h (List.mem_filter.mp found).2

/-- A selection moves below `INTERSECT ALL` into either input; one is enough. -/
theorem intersectAll_where (p : α → Truth) (a b : List α) :
    Same .bag (select p (intersectAll a b)) (intersectAll (select p a) b) :=
  List.perm_iff_count.mpr fun x => by
    rw [count_where, count_intersectAll, count_intersectAll, count_where]
    by_cases h : admits (p x) = true <;> simp [h]

/-- A selection moves below `EXCEPT ALL` into the first input; the second may stay whole. -/
theorem exceptAll_where (p : α → Truth) (a b : List α) :
    Same .bag (select p (exceptAll a b)) (exceptAll (select p a) b) :=
  List.perm_iff_count.mpr fun x => by
    rw [count_where, count_exceptAll, count_exceptAll, count_where]
    by_cases h : admits (p x) = true <;> simp [h]

end Distinct

/-- Equal members are not equal bags: dropping a `DISTINCT` that something counts is wrong. -/
theorem members_lose_multiplicity : Same .members [1, 1] [1] ∧ ¬ Same .bag [1, 1] [1] := by
  constructor
  · show ∀ x, x ∈ [1, 1] ↔ x ∈ [1]
    intro x
    simp
  · intro h
    exact absurd (List.Perm.length_eq h) (by decide)

/-! ## Grouping and aggregates -/

/-- An aggregate that reads a bag: its answer does not depend on row order. -/
def RowOrderFree {α γ : Type} (agg : List α → γ) : Prop := ∀ a b, a.Perm b → agg a = agg b

theorem count_row_order_free {α : Type} : RowOrderFree (RTDB.Query.Aggregates.count (α := α)) :=
  fun _ _ h => RTDB.Query.Aggregates.count_perm h

theorem sum_row_order_free : RowOrderFree RTDB.Query.Aggregates.sum :=
  fun _ _ h => RTDB.Query.Aggregates.sum_perm h

theorem average_row_order_free : RowOrderFree RTDB.Query.Aggregates.average :=
  fun _ _ h => RTDB.Query.Aggregates.average_perm h

theorem junction_row_order_free (every : Bool) : RowOrderFree (RTDB.Query.Aggregates.junctionFold every) :=
  fun _ _ h => RTDB.Query.Aggregates.junctionFold_perm every h

/-- An aggregate over one input expression is as free of row order as the aggregate. -/
theorem RowOrderFree.over {α β γ : Type} {agg : List β → γ} (free : RowOrderFree agg) (input : α → β) :
    RowOrderFree fun rows => agg (rows.map input) :=
  fun _ _ h => free _ _ (h.map input)

section Groups

variable {α κ γ : Type} [DecidableEq κ]

/-- `GROUP BY`: one row per key, with the aggregate of the rows that have it. -/
def groups (key : α → κ) (agg : List α → γ) (rows : List α) : List (κ × γ) :=
  (distinct (rows.map key)).map fun k => (k, agg (rows.filter fun r => decide (key r = k)))

/-- The rows of one group, in their input order. -/
def rowsOf (key : α → κ) (rows : List α) (k : κ) : List α := rows.filter fun r => decide (key r = k)

/-- A selection on the key keeps the whole group of a key it admits. -/
theorem rowsOf_where (key : α → κ) (p : κ → Truth) (rows : List α) {k : κ} (admitted : admits (p k) = true) :
    rowsOf key (select (fun r => p (key r)) rows) k = rowsOf key rows k := by
  unfold rowsOf select
  rw [List.filter_filter]
  apply List.filter_congr
  intro r _
  show (decide (key r = k) && admits (p (key r))) = decide (key r = k)
  by_cases e : key r = k
  · rw [e, admitted, Bool.and_true]
  · rw [decide_eq_false e, Bool.false_and]

/-! `Operators.groupBy` folds the rows into groups one at a time, as a hash aggregate does.
Its groups are those of `groups`, so a law of `groups` is a law of the fold. -/

private theorem rowsOf_here (key : α → κ) (rows : List α) (r : α) :
    rowsOf key (rows ++ [r]) (key r) = rowsOf key rows (key r) ++ [r] := by
  simp [rowsOf]

private theorem rowsOf_other (key : α → κ) (rows : List α) (r : α) (k : κ) (other : ¬ key r = k) :
    rowsOf key (rows ++ [r]) k = rowsOf key rows k := by
  simp [rowsOf, other]

omit [DecidableEq κ] in
private theorem place_here (same : κ → κ → Bool) (key : α → κ) (r : α) (k : κ) (rs : List α)
    (gs : List (κ × List α)) (h : same k (key r) = true) :
    RTDB.Query.Operators.place same key r ((k, rs) :: gs) = (k, rs ++ [r]) :: gs := by
  show (if same k (key r) = true then (k, rs ++ [r]) :: gs
    else (k, rs) :: RTDB.Query.Operators.place same key r gs) = _
  exact ite_eq_left h

omit [DecidableEq κ] in
private theorem place_there (same : κ → κ → Bool) (key : α → κ) (r : α) (k : κ) (rs : List α)
    (gs : List (κ × List α)) (h : same k (key r) = false) :
    RTDB.Query.Operators.place same key r ((k, rs) :: gs) =
      (k, rs) :: RTDB.Query.Operators.place same key r gs := by
  have no : ¬ same k (key r) = true := by
    rw [h]
    exact Bool.false_ne_true
  show (if same k (key r) = true then (k, rs ++ [r]) :: gs
    else (k, rs) :: RTDB.Query.Operators.place same key r gs) = _
  exact ite_eq_right no

/-- One step of the fold: the row joins the group of its key, or opens it at the end. -/
private theorem place_rowsOf (key : α → κ) (seen : List α) (r : α) :
    ∀ ks : List κ, ks.Nodup → (¬ key r ∈ ks → rowsOf key seen (key r) = []) →
      RTDB.Query.Operators.place (fun a b => decide (a = b)) key r (ks.map fun k => (k, rowsOf key seen k)) =
        (if key r ∈ ks then ks else ks ++ [key r]).map fun k => (k, rowsOf key (seen ++ [r]) k)
  | [], _, fresh => by
    have empty := fresh List.not_mem_nil
    rw [ite_eq_right List.not_mem_nil]
    show [(key r, [r])] = [(key r, rowsOf key (seen ++ [r]) (key r))]
    rw [rowsOf_here, empty]
    try rfl
  | k :: ks, nodup, fresh => by
    have parts := List.nodup_cons.mp nodup
    by_cases e : k = key r
    · have kept : ks.map (fun k => (k, rowsOf key seen k)) = ks.map fun k => (k, rowsOf key (seen ++ [r]) k) := by
        apply List.map_congr_left
        intro k' hk'
        have other : ¬ key r = k' := by
          intro same
          apply parts.1
          rw [e, same]
          exact hk'
        show (k', rowsOf key seen k') = (k', rowsOf key (seen ++ [r]) k')
        rw [rowsOf_other key seen r k' other]
      have found : key r ∈ k :: ks := by
        rw [e]
        exact List.mem_cons_self
      rw [ite_eq_left found, List.map_cons, List.map_cons,
        place_here (fun a b => decide (a = b)) key r k _ _ (decide_eq_true e), kept, e, rowsOf_here]
    · have rest := place_rowsOf key seen r ks parts.2 fun absent => fresh fun h =>
        (List.mem_cons.mp h).elim (fun same => e same.symm) absent
      have other : rowsOf key (seen ++ [r]) k = rowsOf key seen k := rowsOf_other key seen r k fun same => e same.symm
      rw [List.map_cons, place_there (fun a b => decide (a = b)) key r k _ _ (decide_eq_false e), rest]
      by_cases h : key r ∈ ks
      · rw [ite_eq_left h, ite_eq_left (List.mem_cons_of_mem k h), List.map_cons, other]
      · have absent : ¬ key r ∈ k :: ks := fun found =>
          (List.mem_cons.mp found).elim (fun same => e same.symm) h
        rw [ite_eq_right h, ite_eq_right absent, List.cons_append, List.map_cons, other]

private theorem fold_rowsOf (key : α → κ) :
    ∀ (rows seen : List α) (ks : List κ), ks.Nodup → (∀ k, k ∈ ks ↔ k ∈ seen.map key) →
      ∃ ks' : List κ, ks'.Nodup ∧ (∀ k, k ∈ ks' ↔ k ∈ (seen ++ rows).map key) ∧
        rows.foldl (fun gs r => RTDB.Query.Operators.place (fun a b => decide (a = b)) key r gs)
          (ks.map fun k => (k, rowsOf key seen k)) = ks'.map fun k => (k, rowsOf key (seen ++ rows) k)
  | [], _, ks, nodup, keys => by
    rw [List.append_nil]
    exact ⟨ks, nodup, keys, rfl⟩
  | r :: rows, seen, ks, nodup, keys => by
    have fresh : ¬ key r ∈ ks → rowsOf key seen (key r) = [] := by
      intro absent
      unfold rowsOf
      rw [List.filter_eq_nil_iff]
      intro x hx t
      have t : key x = key r := of_decide_eq_true t
      apply absent
      rw [keys, ← t]
      exact List.mem_map.mpr ⟨x, hx, rfl⟩
    have step := place_rowsOf key seen r ks nodup fresh
    have nextNodup : (if key r ∈ ks then ks else ks ++ [key r]).Nodup := by
      by_cases h : key r ∈ ks
      · rw [ite_eq_left h]
        exact nodup
      · rw [ite_eq_right h]
        refine List.pairwise_append.mpr ⟨nodup, List.pairwise_singleton _ _, ?_⟩
        intro x hx y hy same
        apply h
        rw [← List.mem_singleton.mp hy, ← same]
        exact hx
    have nextKeys : ∀ k, k ∈ (if key r ∈ ks then ks else ks ++ [key r]) ↔ k ∈ (seen ++ [r]).map key := by
      intro k
      have last : k ∈ [r].map key ↔ k = key r := List.mem_singleton
      rw [List.map_append, List.mem_append, ← keys k, last]
      by_cases h : key r ∈ ks
      · rw [ite_eq_left h]
        constructor
        · exact Or.inl
        · rintro (found | same)
          · exact found
          · rw [same]
            exact h
      · rw [ite_eq_right h, List.mem_append, List.mem_singleton]
    obtain ⟨ks', nodup', keys', folded⟩ := fold_rowsOf key rows (seen ++ [r]) _ nextNodup nextKeys
    have whole : seen ++ [r] ++ rows = seen ++ r :: rows := List.append_assoc seen [r] rows
    rw [whole] at keys' folded
    refine ⟨ks', nodup', keys', ?_⟩
    rw [List.foldl_cons, step]
    exact folded

/-- The fold `Operators.groupBy`, aggregated group by group, is `GROUP BY`. Its groups come in the order of their
first rows, which `groups` does not promise, so the two are equal as bags. The rows of a group keep their input
order, so the aggregate may read it. -/
theorem groupBy_is_groups (key : α → κ) (agg : List α → γ) (rows : List α) :
    Same .bag ((RTDB.Query.Operators.groupBy (fun a b => decide (a = b)) key rows).map fun g => (g.1, agg g.2))
      (groups key agg rows) := by
  obtain ⟨ks, nodup, keys, folded⟩ := fold_rowsOf key rows [] [] List.nodup_nil fun _ => Iff.rfl
  have folded : RTDB.Query.Operators.groupBy (fun a b => decide (a = b)) key rows =
      ks.map fun k => (k, rowsOf key rows k) := folded
  rw [folded, List.map_map]
  show Same .bag (ks.map fun k => (k, agg (rows.filter fun r => decide (key r = k))))
    ((distinct (rows.map key)).map fun k => (k, agg (rows.filter fun r => decide (key r = k))))
  exact map_same _ (nodup_bag nodup (distinct_nodup (rows.map key)) fun k =>
    (keys k).trans (mem_distinct k (rows.map key)).symm)

/-- Equal bags have equal groups. -/
theorem groups_same (key : α → κ) {agg : List α → γ} (free : RowOrderFree agg) {a b : List α} (h : Same .bag a b) :
    Same .bag (groups key agg a) (groups key agg b) := by
  have perm : a.Perm b := h
  have e : (fun k => (k, agg (a.filter fun r => decide (key r = k)))) =
      fun k => (k, agg (b.filter fun r => decide (key r = k))) :=
    funext fun k => congrArg (Prod.mk k) (free _ _ (perm.filter _))
  unfold groups
  rw [e]
  exact map_same _ (distinct_same (map_same key h).toMembers)

/-- A `HAVING` on the key moves below the grouping, whatever the aggregate. -/
theorem having_key (key : α → κ) (agg : List α → γ) (p : κ → Truth) (rows : List α) :
    Same .bag (select (fun g => p g.1) (groups key agg rows)) (groups key agg (select (fun r => p (key r)) rows)) := by
  let whole : κ → κ × γ := fun k => (k, agg (rows.filter fun r => decide (key r = k)))
  let kept : κ → κ × γ := fun k =>
    (k, agg ((select (fun r => p (key r)) rows).filter fun r => decide (key r = k)))
  have above : select (fun g => p g.1) (groups key agg rows) = (select p (distinct (rows.map key))).map whole :=
    RTDB.Query.Operators.select_project (fun g : κ × γ => p g.1) whole (distinct (rows.map key))
  have keys : (select (fun r => p (key r)) rows).map key = select p (rows.map key) :=
    (RTDB.Query.Operators.select_project p key rows).symm
  have below : groups key agg (select (fun r => p (key r)) rows) =
      (distinct (select p (rows.map key))).map kept := by
    rw [← keys]
    rfl
  have agree : (select p (distinct (rows.map key))).map whole = (select p (distinct (rows.map key))).map kept := by
    apply List.map_congr_left
    intro k hk
    have admitted : admits (p k) = true := (List.mem_filter.mp hk).2
    have same : (select (fun r => p (key r)) rows).filter (fun r => decide (key r = k)) =
        rows.filter fun r => decide (key r = k) := rowsOf_where key p rows admitted
    show (k, agg _) = (k, agg _)
    rw [same]
  rw [above, below, agree]
  exact map_same kept (distinct_where p (rows.map key))

private theorem filter_one (a : κ) : ∀ l : List κ, l.Nodup → a ∈ l → l.filter (fun x => decide (x = a)) = [a]
  | [], _, h => absurd h List.not_mem_nil
  | b :: l, nodup, h => by
    have parts := List.nodup_cons.mp nodup
    by_cases e : b = a
    · have absent : l.filter (fun x => decide (x = a)) = [] := by
        rw [List.filter_eq_nil_iff]
        intro x hx t
        have t : x = a := of_decide_eq_true t
        apply parts.1
        rw [e, ← t]
        exact hx
      rw [List.filter_cons, decide_eq_true e, absent, e]
      try rfl
    · have rest : a ∈ l := by
        rcases List.mem_cons.mp h with same | rest
        · exact absurd same.symm e
        · exact rest
      rw [List.filter_cons, decide_eq_false e]
      exact filter_one a l parts.2 rest

/-- Rule 9 as a whole: an ungrouped aggregate applied to each input row is the left join grouped by the input row,
whose aggregate reads the matched rows. `distinctInput` is what numbering the input provides
(`decorrelate.rs` `ungrouped_aggregate`). `Decorrelate.rule9` is the law of one group. -/
theorem apply_aggregate {β : Type} (on : κ → β → Truth) (agg : List β → γ) (l : List κ) (r : List β)
    (distinctInput : l.Nodup) :
    Same .bag (groups Prod.fst (fun pairs => agg (pairs.filterMap Prod.snd)) (leftJoin on l r))
      (l.map fun a => (a, agg (r.filter fun b => admits (on a b)))) := by
  have keys : Same .bag (distinct ((leftJoin on l r).map Prod.fst)) l := by
    refine nodup_bag (distinct_nodup _) distinctInput fun a => ?_
    rw [mem_distinct, List.mem_map]
    constructor
    · rintro ⟨pair, found, e⟩
      obtain ⟨a', ha, carried⟩ := List.mem_flatMap.mp found
      have same := RTDB.Query.OuterJoin.left_join_carries on r a' pair carried
      rw [← e, same]
      exact ha
    · intro ha
      obtain ⟨b, found⟩ := RTDB.Query.OuterJoin.left_join_keeps_every_left_row on l r a ha
      exact ⟨(a, b), found, rfl⟩
  have group : ∀ a ∈ l, ((leftJoin on l r).filter fun x => decide (x.1 = a)).filterMap Prod.snd =
      r.filter fun b => admits (on a b) := by
    intro a ha
    have pushed : (leftJoin on l r).filter (fun x => decide (x.1 = a)) =
        leftJoin on (l.filter fun x => decide (x = a)) r :=
      RTDB.Query.OuterJoin.preserved_side_where_filters_before_left_join on (fun x => some (decide (x = a))) l r
    have single : leftJoin on [a] r = (matchFor on a r).map fun b => (a, b) := List.append_nil _
    rw [pushed, filter_one a l distinctInput ha, single, List.filterMap_map]
    exact RTDB.Query.Decorrelate.matched_of_left_join on a r
  have agree : (l.map fun a =>
      (a, agg (((leftJoin on l r).filter fun x => decide (x.1 = a)).filterMap Prod.snd))) =
      l.map fun a => (a, agg (r.filter fun b => admits (on a b))) := by
    apply List.map_congr_left
    intro a ha
    rw [group a ha]
  rw [← agree]
  exact map_same _ keys

/-! Rule 8 (`decorrelate.rs` `grouped_lateral`): a grouped subquery applied to each input row is the inner join with its
source, grouped by the input row and the subquery's key. -/

section GroupedLateral

variable {β σ : Type} [DecidableEq σ]

/-- Each input row beside each row of its source. -/
def applied (source : κ → List β) (l : List κ) : List (κ × β) := l.flatMap fun a => (source a).map fun b => (a, b)

omit [DecidableEq κ] in
private theorem mem_applied (source : κ → List β) (l : List κ) (x : κ × β) :
    x ∈ applied source l ↔ x.1 ∈ l ∧ x.2 ∈ source x.1 := by
  unfold applied
  rw [List.mem_flatMap]
  constructor
  · rintro ⟨a, ha, found⟩
    obtain ⟨b, hb, rfl⟩ := List.mem_map.mp found
    exact ⟨ha, hb⟩
  · rintro ⟨ha, hb⟩
    exact ⟨x.1, ha, List.mem_map.mpr ⟨x.2, hb, rfl⟩⟩

/-- The rows of one group are those of one input row's source that have the subquery's key. -/
private theorem group_of_applied (source : κ → List β) (key : κ → β → σ) (a : κ) (s : σ) :
    ∀ l : List κ, l.Nodup → a ∈ l →
      (applied source l).filter (fun x => decide ((x.1, key x.1 x.2) = (a, s))) =
        ((source a).filter fun b => decide (key a b = s)).map fun b => (a, b)
  | [], _, h => absurd h List.not_mem_nil
  | c :: l, nodup, h => by
    have parts := List.nodup_cons.mp nodup
    show (((source c).map fun b => (c, b)) ++ applied source l).filter _ = _
    rw [List.filter_append]
    by_cases e : c = a
    · have rest : (applied source l).filter (fun x => decide ((x.1, key x.1 x.2) = (a, s))) = [] := by
        rw [List.filter_eq_nil_iff]
        intro x found same
        have same : x.1 = a := (Prod.mk.inj (of_decide_eq_true same)).1
        apply parts.1
        rw [e, ← same]
        exact ((mem_applied source l x).mp found).1
      rw [rest, List.append_nil, e, List.filter_map]
      apply congrArg (List.map fun b => (a, b))
      apply List.filter_congr
      intro b _
      show decide ((a, key a b) = (a, s)) = decide (key a b = s)
      exact decide_eq_decide.mpr ⟨fun same => (Prod.mk.inj same).2, fun same => by rw [same]⟩
    · have head : ((source c).map fun b => (c, b)).filter (fun x => decide ((x.1, key x.1 x.2) = (a, s))) = [] := by
        rw [List.filter_eq_nil_iff]
        intro x found same
        obtain ⟨b, _, rfl⟩ := List.mem_map.mp found
        exact e (Prod.mk.inj (of_decide_eq_true same)).1
      have later : a ∈ l := (List.mem_cons.mp h).elim (fun same => absurd same.symm e) id
      rw [head, List.nil_append]
      exact group_of_applied source key a s l parts.2 later

omit [DecidableEq κ] [DecidableEq σ] in
private theorem paired_nodup (keys : κ → List σ) (each : ∀ a, (keys a).Nodup) :
    ∀ l : List κ, l.Nodup → (l.flatMap fun a => (keys a).map fun s => (a, s)).Nodup
  | [], _ => List.nodup_nil
  | a :: l, nodup => by
    have parts := List.nodup_cons.mp nodup
    show (((keys a).map fun s => (a, s)) ++ l.flatMap fun a => (keys a).map fun s => (a, s)).Nodup
    refine List.pairwise_append.mpr ⟨?_, paired_nodup keys each l parts.2, ?_⟩
    · exact List.pairwise_map.mpr (List.Pairwise.imp (fun differ same => differ (Prod.mk.inj same).2) (each a))
    · intro x hx y hy same
      obtain ⟨s, _, rfl⟩ := List.mem_map.mp hx
      obtain ⟨b, hb, found⟩ := List.mem_flatMap.mp hy
      obtain ⟨t, _, e⟩ := List.mem_map.mp found
      apply parts.1
      rw [← e] at same
      rw [(Prod.mk.inj same).1]
      exact hb

/-- `distinctInput` is what numbering the input provides. The aggregate may read the input row. -/
theorem apply_groups (source : κ → List β) (key : κ → β → σ) (agg : List (κ × β) → γ) (l : List κ)
    (distinctInput : l.Nodup) :
    Same .bag (groups (fun x : κ × β => (x.1, key x.1 x.2)) agg (applied source l))
      (l.flatMap fun a => (groups (key a) (fun rows => agg (rows.map fun b => (a, b))) (source a)).map
        fun g => ((a, g.1), g.2)) := by
  let whole : κ × σ → (κ × σ) × γ := fun k =>
    (k, agg ((applied source l).filter fun x => decide ((x.1, key x.1 x.2) = k)))
  let keys : List (κ × σ) := l.flatMap fun a => (distinct ((source a).map (key a))).map fun s => (a, s)
  have agree : (l.flatMap fun a => (groups (key a) (fun rows => agg (rows.map fun b => (a, b))) (source a)).map
      fun g => ((a, g.1), g.2)) = keys.map whole := by
    show _ = (l.flatMap fun a => (distinct ((source a).map (key a))).map fun s => (a, s)).map whole
    rw [List.map_flatMap, List.flatMap_def, List.flatMap_def]
    apply congrArg List.flatten
    apply List.map_congr_left
    intro a ha
    unfold groups
    rw [List.map_map, List.map_map]
    apply List.map_congr_left
    intro s _
    show ((a, s), agg (((source a).filter fun b => decide (key a b = s)).map fun b => (a, b))) =
      ((a, s), agg ((applied source l).filter fun x => decide ((x.1, key x.1 x.2) = (a, s))))
    rw [group_of_applied source key a s l distinctInput ha]
  have same : Same .bag (distinct ((applied source l).map fun x => (x.1, key x.1 x.2))) keys := by
    refine nodup_bag (distinct_nodup _)
      (paired_nodup (fun a => distinct ((source a).map (key a))) (fun _ => distinct_nodup _) l distinctInput) ?_
    intro k
    rw [mem_distinct, List.mem_map]
    show _ ↔ k ∈ l.flatMap fun a => (distinct ((source a).map (key a))).map fun s => (a, s)
    rw [List.mem_flatMap]
    constructor
    · rintro ⟨x, found, rfl⟩
      have found := (mem_applied source l x).mp found
      exact ⟨x.1, found.1, List.mem_map.mpr
        ⟨key x.1 x.2, (mem_distinct _ _).mpr (List.mem_map.mpr ⟨x.2, found.2, rfl⟩), rfl⟩⟩
    · rintro ⟨a, ha, found⟩
      obtain ⟨s, hs, rfl⟩ := List.mem_map.mp found
      obtain ⟨b, hb, rfl⟩ := List.mem_map.mp ((mem_distinct _ _).mp hs)
      exact ⟨(a, b), (mem_applied source l (a, b)).mpr ⟨ha, hb⟩, rfl⟩
  rw [agree]
  exact map_same whole same

end GroupedLateral

/-- Without a number, two equal input rows share one group and count its rows twice. -/
theorem equal_input_rows_need_a_number :
    groups (fun x : Nat × Nat => (x.1, x.2)) List.length (applied (fun _ => [7]) [0, 0]) = [((0, 7), 2)] ∧
      ([0, 0].flatMap fun a => (groups (fun b : Nat => b) List.length [7]).map fun g => ((a, g.1), g.2)) =
        [((0, 7), 1), ((0, 7), 1)] := by
  decide

end Groups

/-! ## An outer join applied to each input row

Rule (`decorrelate.rs` `singleton_outer_join`): the subquery left joins one preserved row `p` with the rows that its
correlation keeps for the input row. That is one left join of the input rows, each beside `p`, whose condition also
tests the correlation. The rows come in the order of the input and then of the source, which the rewrite sorts by. -/

section SingletonOuterJoin

variable {α β ρ : Type}

private theorem matches_under_correlation (on : ρ → β → Truth) (correlated : α → β → Truth) (a : α) (p : ρ)
    (r : List β) :
    matchFor (fun (x : α × ρ) b => conj (on x.2 b) (correlated x.1 b)) (a, p) r =
      matchFor on p (r.filter fun b => admits (correlated a b)) := by
  rw [matchFor_extend, matchFor_extend, List.filter_filter]
  apply congrArg extend
  apply List.filter_congr
  intro b _
  exact admits_conj _ _

theorem apply_singleton_outer_join (on : ρ → β → Truth) (correlated : α → β → Truth) (p : ρ) (r : List β) :
    ∀ l : List α, leftJoin (fun (x : α × ρ) b => conj (on x.2 b) (correlated x.1 b)) (cross l [p]) r =
      l.flatMap fun a => (leftJoin on [p] (r.filter fun b => admits (correlated a b))).map fun y => ((a, y.1), y.2)
  | [] => rfl
  | a :: l => by
    show ((matchFor (fun (x : α × ρ) b => conj (on x.2 b) (correlated x.1 b)) (a, p) r).map fun b => ((a, p), b)) ++
        leftJoin (fun (x : α × ρ) b => conj (on x.2 b) (correlated x.1 b)) (cross l [p]) r =
      (((matchFor on p (r.filter fun b => admits (correlated a b))).map fun b => (p, b)) ++ []).map
          (fun (y : ρ × Option β) => ((a, y.1), y.2)) ++
        l.flatMap fun a => (leftJoin on [p] (r.filter fun b => admits (correlated a b))).map fun y => ((a, y.1), y.2)
    rw [apply_singleton_outer_join on correlated p r l, matches_under_correlation on correlated a p r, List.append_nil, List.map_map]
    try rfl

end SingletonOuterJoin

/-! ## `OFFSET` and `FETCH` -/

section Slice

variable {α β : Type}

/-- The rows a bounded query keeps. -/
def slice (offset : Nat) (fetch : Option Nat) (rows : List α) : List α :=
  match fetch with
  | none => rows.drop offset
  | some count => (rows.drop offset).take count

/-- Where a slice of `length` rows starts. -/
def sliceStart (offset length : Nat) : Nat := min offset length

/-- How many of `length` rows a slice keeps. -/
def sliceLength (offset : Nat) (fetch : Option Nat) (length : Nat) : Nat :=
  match fetch with
  | none => length - offset
  | some count => min count (length - offset)

/-- What a page of `length` rows leaves of the rows to pass over. -/
def offsetAfter (offset length : Nat) : Nat := offset - length

/-- What a page of `length` rows leaves of the count. -/
def fetchAfter (offset : Nat) (fetch : Option Nat) (length : Nat) : Option Nat :=
  fetch.map fun count => count - (length - offset)

/-- A slice is one range of the rows. Rust `RowSlice::take` returns its start and length (link area `row_slice`). -/
theorem slice_is_a_range (offset : Nat) (fetch : Option Nat) (rows : List α) :
    slice offset fetch rows = (rows.drop (sliceStart offset rows.length)).take (sliceLength offset fetch rows.length) := by
  have start : rows.drop (min offset rows.length) = rows.drop offset := by
    cases Nat.le_total offset rows.length with
    | inl within => rw [Nat.min_eq_left within]
    | inr beyond => rw [Nat.min_eq_right beyond, List.drop_length, List.drop_eq_nil_of_le beyond]
  have all : (rows.drop offset).take (rows.length - offset) = rows.drop offset :=
    List.take_of_length_le (Nat.le_of_eq List.length_drop)
  cases fetch with
  | none =>
    show rows.drop offset = (rows.drop (min offset rows.length)).take (rows.length - offset)
    rw [start, all]
  | some count =>
    show (rows.drop offset).take count = (rows.drop (min offset rows.length)).take (min count (rows.length - offset))
    rw [start, ← List.take_take, all]

/-- The exclusive upper bound used by a list cursor, including its last short page. -/
def sliceEnd (offset width length : Nat) : Nat := min (offset + width) length

theorem slice_by_end (offset width : Nat) (rows : List α) :
    slice offset (some width) rows =
      (rows.drop (sliceStart offset rows.length)).take
        (sliceEnd offset width rows.length - sliceStart offset rows.length) := by
  have count : sliceLength offset (some width) rows.length =
      sliceEnd offset width rows.length - sliceStart offset rows.length := by
    simp only [sliceLength, sliceEnd, sliceStart]
    omega
  rw [slice_is_a_range, count]

/-- The slice of a page and the rows after it: the page's own slice, then the slice of the rest by what the page leaves of
the offset and the count. Rust `RowSlice::take` steps through its pages so (Verus area `row_slice`, whose spec states
the same law over sequences; link area `row_slice` proves the numbers equal). -/
theorem slice_append (offset : Nat) (fetch : Option Nat) (page rest : List α) :
    slice offset fetch (page ++ rest) =
      slice offset fetch page ++
        slice (offsetAfter offset page.length) (fetchAfter offset fetch page.length) rest := by
  cases fetch with
  | none =>
    show (page ++ rest).drop offset = page.drop offset ++ rest.drop (offset - page.length)
    rw [List.drop_append]
  | some count =>
    show ((page ++ rest).drop offset).take count =
      (page.drop offset).take count ++ (rest.drop (offset - page.length)).take (count - (page.length - offset))
    rw [List.drop_append, List.take_append, List.length_drop]

/-- Ask for a skip exactly when some positive prefix can be left unread. -/
def askToSkip (offset : Nat) : Bool := decide (0 < offset)

def mayPass (offset rows : Nat) : Bool := decide (rows ≤ offset)

theorem skip_can_progress (offset : Nat) :
    askToSkip offset = true ↔ ∃ rows, 0 < rows ∧ mayPass offset rows = true := by
  simp only [askToSkip, mayPass, decide_eq_true_eq]
  constructor
  · intro h
    exact ⟨offset, h, Nat.le_refl _⟩
  · rintro ⟨_, positive, bound⟩
    exact Nat.lt_of_lt_of_le positive bound

/-- Skipping complete pages leaves the original fetch and the exact suffix of the offset. -/
theorem passed_prefix_keeps_fetch (offset : Nat) (fetch : Option Nat) (passed rest : List α)
    (allowed : mayPass offset passed.length = true) :
    fetchAfter offset fetch passed.length = fetch ∧
      slice offset fetch (passed ++ rest) = slice (offsetAfter offset passed.length) fetch rest := by
  have bound : passed.length ≤ offset := by simpa [mayPass] using allowed
  have kept : fetchAfter offset fetch passed.length = fetch := by
    cases fetch <;> simp [fetchAfter, Nat.sub_eq_zero_of_le bound]
  refine ⟨kept, ?_⟩
  rw [slice_append, kept]
  have empty : slice offset fetch passed = [] := by
    cases fetch <;> simp [slice, List.drop_eq_nil_of_le bound]
  rw [empty, List.nil_append]

theorem skipping_one_too_many_loses_a_row :
    mayPass 1 2 = false ∧ slice 1 (some 1) [7, 8, 9] ≠ slice (offsetAfter 1 2) (some 1) [9] := by
  decide

/-- A projection moves past a slice, which is why a slice reaches a sort below one (`rules.rs` `bound_below_projection`). -/
theorem slice_map (f : α → β) (offset : Nat) (fetch : Option Nat) (rows : List α) :
    slice offset fetch (rows.map f) = (slice offset fetch rows).map f := by
  cases fetch with
  | none =>
    show (rows.map f).drop offset = (rows.drop offset).map f
    rw [List.map_drop]
  | some count =>
    show ((rows.map f).drop offset).take count = ((rows.drop offset).take count).map f
    rw [List.map_take, List.map_drop]

/-- Whether a bound over a bound is one bound: the inner one has no count, and one of the two at most has an offset.
Rust `row_need::bounds_fuse`. -/
def boundsFuse (outer inner counted : Bool) : Bool := !counted && !(outer && inner)

/-- Such bounds are the one bound with the offset that one of them has and the outer count, as `rules.rs`
`fuse_bounds` builds it. -/
theorem fused_bounds (outer inner fetch count : Option Nat)
    (allowed : boundsFuse outer.isSome inner.isSome count.isSome = true) (rows : List α) :
    slice (outer.getD 0) fetch (slice (inner.getD 0) count rows) = slice ((outer.or inner).getD 0) fetch rows := by
  cases count with
  | some _ => simp [boundsFuse] at allowed
  | none =>
    cases outer with
    | none => cases inner <;> cases fetch <;> simp [slice]
    | some _ =>
      cases inner with
      | none => cases fetch <;> simp [slice]
      | some _ => simp [boundsFuse] at allowed

/-- A bound with a count is not fused: the outer count would replace the smaller inner one. -/
theorem a_counted_bound_is_not_fused : slice 0 (some 2) (slice 0 (some 1) [1, 2]) ≠ slice 0 (some 2) [1, 2] := by
  decide

/-- A slice of equal bags need not have even one row in common. -/
theorem slice_needs_order : Same .bag [1, 2] [2, 1] ∧ ¬ Same .members (slice 0 (some 1) [1, 2]) (slice 0 (some 1) [2, 1]) := by
  constructor
  · exact List.Perm.swap 2 1 []
  · intro h
    have h : ∀ x, x ∈ [1] ↔ x ∈ [2] := h
    exact absurd ((h 1).mp List.mem_cons_self) (by decide)

end Slice

/-! ## What the reader of a subquery needs of its rows

`decorrelate.rs` `lift` drops an operator that changes nothing its reader needs (`Needed`). -/

section Needed

variable {α β : Type}

/-- Two lists that a reader with this need cannot tell apart. -/
def Enough : Needed → List α → List α → Prop
  | .existence, a, b => a = [] ↔ b = []
  | .rowSet, a, b => Same .members a b
  | .rows, a, b => a = b

theorem Enough.of_members {a b : List α} (h : Same .members a b) : ∀ need : Needed, need ≠ .rows → Enough need a b
  | .existence, _ => by
    have h : ∀ x, x ∈ a ↔ x ∈ b := h
    show a = [] ↔ b = []
    rw [List.eq_nil_iff_forall_not_mem, List.eq_nil_iff_forall_not_mem]
    exact forall_congr' fun x => not_congr (h x)
  | .rowSet, _ => h
  | .rows, refused => absurd rfl refused

/-- A `DISTINCT` is dropped unless the reader needs the rows themselves. -/
theorem distinct_is_dropped [DecidableEq α] (rows : List α) (need : Needed) (allowed : need ≠ .rows) :
    Enough need (distinct rows) rows := Enough.of_members (distinct_members rows) need allowed

/-- So is a sort. -/
theorem a_sort_is_dropped {sorted rows : List α} (permuted : sorted.Perm rows) (need : Needed)
    (allowed : need ≠ .rows) : Enough need sorted rows :=
  Enough.of_members (Same.toMembers (m := .bag) permuted) need allowed

/-- A limit without an offset that takes some row is dropped where only existence is needed. -/
theorem a_limit_is_dropped (fetch : Option Nat) (positive : fetch ≠ some 0) (rows : List α) :
    Enough .existence (slice 0 fetch rows) rows := by
  show slice 0 fetch rows = [] ↔ rows = []
  cases fetch with
  | none => exact Iff.rfl
  | some count =>
    cases count with
    | zero => exact absurd rfl positive
    | succ count =>
      cases rows with
      | nil => simp [slice]
      | cons _ _ => simp [slice]

/-- A limit that goes gave its reader what the rows beneath it give. -/
theorem a_dropped_limit_is_enough (need : Needed) (offset fetch : Option Nat) (takes : Bool)
    (positive : takes = true → fetch ≠ some 0) (allowed : need.dropsLimit offset.isSome takes = true) (rows : List α) :
    Enough need (slice (offset.getD 0) fetch rows) rows := by
  cases need with
  | existence =>
    cases offset with
    | some _ => simp [Needed.dropsLimit] at allowed
    | none =>
      have taken : takes = true := by simpa [Needed.dropsLimit] using allowed
      exact a_limit_is_dropped fetch (positive taken) rows
  | rowSet => simp [Needed.dropsLimit] at allowed
  | rows => simp [Needed.dropsLimit] at allowed

/-- A projection passes its reader's need on. -/
theorem Enough.map (f : α → β) {a b : List α} : ∀ need : Needed, Enough need a b → Enough need (a.map f) (b.map f)
  | .existence, h => by
    have h : a = [] ↔ b = [] := h
    show a.map f = [] ↔ b.map f = []
    rw [List.map_eq_nil_iff, List.map_eq_nil_iff]
    exact h
  | .rowSet, h => map_same (m := .members) f h
  | .rows, h => congrArg (List.map f) h

/-- A selection needs the set of rows for its reader to know whether one passes. -/
theorem Enough.select (p : α → Truth) {a b : List α} : ∀ need : Needed, Enough need.beneathSelection a b →
    Enough need (RTDB.Query.Relational.select p a) (RTDB.Query.Relational.select p b)
  | .existence, h => Enough.of_members (select_same (m := .members) p h) .existence (by intro same; cases same)
  | .rowSet, h => select_same (m := .members) p h
  | .rows, h => congrArg (RTDB.Query.Relational.select p) h

/-- Existence alone does not tell whether a selected row exists, so a limit beneath a selection stays. -/
theorem a_selection_needs_the_row_set :
    Enough .existence (slice 0 (some 1) [1, 2]) [1, 2] ∧
      ¬ Enough .existence (RTDB.Query.Relational.select (fun x => some (x == 2)) (slice 0 (some 1) [1, 2]))
        (RTDB.Query.Relational.select (fun x => some (x == 2)) [1, 2]) := by
  constructor
  · exact a_limit_is_dropped (some 1) (by decide) [1, 2]
  · intro h
    have h : RTDB.Query.Relational.select (fun x => some (x == 2)) (slice 0 (some 1) [1, 2]) = [] ↔
        RTDB.Query.Relational.select (fun x => some (x == 2)) [1, 2] = [] := h
    exact absurd (h.mp (by decide)) (by decide)

end Needed

/-! ## A key filter beneath an operator

A join's key filter leaves out rows that cannot meet the join's equality, and may keep any other row.
`keep` is such a filter, and `p` accepts a row whose key can meet the equality, so `keep` keeps each row of `p`.
It passes beneath an operator that a selection on the same columns crosses (`filter_beneath`): the rows that the
equality can still meet are the same with it and without it.
These are the arms of `rtdb-plan` `pushdown::filter_carry` that are no joins; `filter_on_left` and `filter_on_right`
are the joins. -/

section KeyFilter

variable {α β κ γ : Type}

/-- A selection that crosses an operator lets a filter pass beneath it. -/
theorem filter_beneath {m : Mode} (op : List α → List β) (q : β → Truth) (p : α → Truth)
    (crosses : ∀ rows, Same m (select q (op rows)) (op (select p rows))) (keep : α → Bool)
    (kept : ∀ a, admits (p a) = true → keep a = true) (rows : List α) :
    Same m (select q (op (rows.filter keep))) (select q (op rows)) := by
  have beneath := crosses (rows.filter keep)
  rw [select_kept p keep kept rows] at beneath
  exact beneath.trans (crosses rows).symm

theorem filter_beneath_selection (w p : α → Truth) (keep : α → Bool)
    (kept : ∀ a, admits (p a) = true → keep a = true) (rows : List α) :
    Same .sequence (select p (select w (rows.filter keep))) (select p (select w rows)) :=
  filter_beneath (m := .sequence) (select w) p p
    (fun rows => Same.of_eq .sequence (filter_comm (fun a => admits (w a)) (fun a => admits (p a)) rows)) keep kept rows

/-- A projection, a rename and an extension: `q` reads columns that `f` copies. -/
theorem filter_beneath_projection (f : α → β) (q : β → Truth) (keep : α → Bool)
    (kept : ∀ a, admits (q (f a)) = true → keep a = true) (rows : List α) :
    Same .sequence (select q ((rows.filter keep).map f)) (select q (rows.map f)) :=
  filter_beneath (m := .sequence) (List.map f) q (fun a => q (f a))
    (fun rows => Same.of_eq .sequence (RTDB.Query.Operators.select_project q f rows)) keep kept rows

/-- A sort puts the rows that it is given in some order. -/
theorem filter_beneath_sort (sort : List α → List α) (permutes : ∀ rows, (sort rows).Perm rows) (p : α → Truth)
    (keep : α → Bool) (kept : ∀ a, admits (p a) = true → keep a = true) (rows : List α) :
    Same .bag (select p (sort (rows.filter keep))) (select p (sort rows)) :=
  filter_beneath (m := .bag) sort p p
    (fun rows => (select_same p (m := .bag) (permutes rows)).trans (Same.symm (m := .bag) (permutes (select p rows))))
    keep kept rows

theorem filter_beneath_distinct [DecidableEq α] (p : α → Truth) (keep : α → Bool)
    (kept : ∀ a, admits (p a) = true → keep a = true) (rows : List α) :
    Same .bag (select p (distinct (rows.filter keep))) (select p (distinct rows)) :=
  filter_beneath (m := .bag) distinct p p (distinct_where p) keep kept rows

/-- `GROUP BY` by a key that `p` reads: a filter leaves out a whole group or none of a group that `p` accepts.
`κ` is the key up to the equality of groups. `kept` asks that `keep` answers for that key and not for one spelling of
it, as `a_filter_by_spelling_splits_a_group` shows. -/
theorem filter_beneath_groups [DecidableEq κ] (key : α → κ) (agg : List α → γ) (p : κ → Truth) (keep : α → Bool)
    (kept : ∀ a, admits (p (key a)) = true → keep a = true) (rows : List α) :
    Same .bag (select (fun g => p g.1) (groups key agg (rows.filter keep)))
      (select (fun g => p g.1) (groups key agg rows)) :=
  filter_beneath (m := .bag) (groups key agg) (fun g => p g.1) (fun a => p (key a)) (having_key key agg p) keep kept rows

/-- Two spellings of one key: a filter that keeps only one of them changes the total of the group. -/
theorem a_filter_by_spelling_splits_a_group :
    groups (fun _ : Bool => ()) List.length ([true, false].filter id) ≠
      groups (fun _ : Bool => ()) List.length [true, false] := by
  decide

/-- A selection on the input's columns crosses an unnest, whatever rows each input row gives. -/
theorem applied_where (source : κ → List β) (p : κ → Truth) (l : List κ) :
    select (fun x : κ × β => p x.1) (applied source l) = applied source (select p l) := by
  induction l with
  | nil => rfl
  | cons a rest ih =>
    have split : applied source (a :: rest) = ((source a).map fun b => (a, b)) ++ applied source rest := rfl
    have mine : select (fun x : κ × β => p x.1) ((source a).map fun b => (a, b)) =
        (select (fun _ : β => p a) (source a)).map fun b => (a, b) :=
      RTDB.Query.Operators.select_project (fun x : κ × β => p x.1) (fun b => (a, b)) (source a)
    rw [split, select_append, ih, mine]
    by_cases h : admits (p a) = true
    · have whole : select (fun _ : β => p a) (source a) = source a := List.filter_eq_self.mpr fun _ _ => h
      have kept : select p (a :: rest) = a :: select p rest := List.filter_cons_of_pos h
      rw [whole, kept] <;> rfl
    · have gone : select (fun _ : β => p a) (source a) = [] := List.filter_eq_nil_iff.mpr fun _ _ => h
      have dropped : select p (a :: rest) = select p rest := List.filter_cons_of_neg h
      rw [gone, dropped] <;> rfl

/-! ### The moves of a selection beneath an apply

`applyAnswer` is the answer of an apply of any kind, with the cells it does not emit absent. It is `none` where a kind
that takes one dependent row at most refuses a second one. -/

/-- What an input row's dependent rows give: a dependent row or none, and a truth. `truth` is the row's mark. -/
def applyCells (kind : ApplyKind) (rows : List β) (truth : Truth) : List (Option β × Truth) :=
  match kind with
  | .inner => rows.map fun b => (some b, none)
  | .semi => if rows.isEmpty then [] else [(none, none)]
  | .anti => if rows.isEmpty then [(none, none)] else []
  | .mark => [(none, truth)]
  | .present => [(none, some !rows.isEmpty)]
  | _ => if rows.isEmpty then [(none, none)] else rows.map fun b => (some b, none)

def applyAnswer (kind : ApplyKind) (source : κ → List β) (truth : κ → Truth) (l : List κ) :
    Option (List (κ × Option β × Truth)) :=
  if (kind.refuses && l.any fun a => decide (1 < (source a).length)) = true then none
  else some (applied (fun a => applyCells kind (source a) (truth a)) l)

theorem selection_on_apply_input (kind : ApplyKind) (moves : kind.selectionMoves true = true) (source : κ → List β)
    (truth : κ → Truth) (p : κ → Truth) (l : List κ) :
    (applyAnswer kind source truth l).map (select fun x => p x.1) = applyAnswer kind source truth (select p l) := by
  have takes_all : kind.refuses = false := by
    cases kind <;> first | rfl | simp [ApplyKind.selectionMoves] at moves
  unfold applyAnswer
  rw [takes_all]
  simp only [Bool.false_and, Bool.false_eq_true, ↓reduceIte, Option.map_some]
  exact congrArg some (applied_where _ p l)

/-- A predicate on the dependent's columns, which an absent row makes unknown. -/
def onDependent (p : β → Truth) (x : κ × Option β × Truth) : Truth := x.2.1.bind p

theorem selection_on_apply_dependent (kind : ApplyKind) (moves : kind.selectionMoves false = true) (source : κ → List β)
    (truth : κ → Truth) (p : β → Truth) (l : List κ) :
    (applyAnswer kind source truth l).map (select (onDependent p)) =
      applyAnswer kind (fun a => select p (source a)) truth l := by
  have inner : kind = .inner := by
    cases kind <;> first | rfl | simp [ApplyKind.selectionMoves] at moves
  subst inner
  have each : ∀ l : List κ, select (onDependent p) (applied (fun a => applyCells .inner (source a) (truth a)) l) =
      applied (fun a => applyCells .inner (select p (source a)) (truth a)) l := by
    intro l
    induction l with
    | nil => rfl
    | cons a rest ih =>
      have split : ∀ cells : κ → List (Option β × Truth),
          applied cells (a :: rest) = ((cells a).map fun cell => (a, cell)) ++ applied cells rest := fun _ => rfl
      have mine : select (onDependent p) (((source a).map fun b => (some b, (none : Truth))).map fun cell => (a, cell)) =
          ((select p (source a)).map fun b => (some b, (none : Truth))).map fun cell => (a, cell) :=
        (RTDB.Query.Operators.select_project (onDependent p) (fun cell => (a, cell)) _).trans
          (congrArg (List.map fun cell => (a, cell))
            (RTDB.Query.Operators.select_project (fun cell => onDependent p (a, cell)) (fun b => (some b, (none : Truth)))
              (source a)))
      rw [split, split, select_append, ih]
      exact congrArg (· ++ _) mine
  unfold applyAnswer
  simp only [ApplyKind.refuses, Bool.false_and, Bool.false_eq_true, ↓reduceIte, Option.map_some]
  exact congrArg some (each l)

/-- A selection beneath a scalar subquery can leave out the row that the subquery refuses. -/
theorem a_selection_hides_a_refusal :
    applyAnswer .scalar (fun _ : Bool => [(), ()]) (fun _ => none) [true] = none ∧
      applyAnswer .scalar (fun _ : Bool => [(), ()]) (fun _ => none) (select (fun a => some !a) [true]) = some [] :=
  ⟨rfl, rfl⟩

/-- A selection beneath the dependent of a left apply makes an input row without a dependent row. -/
theorem a_dependent_selection_makes_a_row :
    (applyAnswer .left (fun _ : Unit => [()]) (fun _ => none) [()]).map (select (onDependent fun _ => some false)) = some [] ∧
      applyAnswer .left (fun _ : Unit => select (fun _ => some false) [()]) (fun _ => none) [()] = some [((), none, none)] :=
  ⟨rfl, rfl⟩

theorem filter_beneath_unnest (source : κ → List β) (p : κ → Truth) (keep : κ → Bool)
    (kept : ∀ a, admits (p a) = true → keep a = true) (rows : List κ) :
    Same .sequence (select (fun x : κ × β => p x.1) (applied source (rows.filter keep)))
      (select (fun x : κ × β => p x.1) (applied source rows)) :=
  filter_beneath (m := .sequence) (applied source) (fun x : κ × β => p x.1) p
    (fun rows => Same.of_eq .sequence (applied_where source p rows)) keep kept rows

/-- `UNION ALL`: both inputs are filtered. -/
theorem filter_beneath_append (p : α → Truth) (keep : α → Bool) (kept : ∀ a, admits (p a) = true → keep a = true)
    (a b : List α) : select p (a.filter keep ++ b.filter keep) = select p (a ++ b) := by
  rw [select_append, select_append, select_kept p keep kept a, select_kept p keep kept b]

section Sets

variable [DecidableEq α]

theorem filter_beneath_union (p : α → Truth) (keep : α → Bool) (kept : ∀ a, admits (p a) = true → keep a = true)
    (a b : List α) :
    Same .bag (select p (distinct (a.filter keep ++ b.filter keep))) (select p (distinct (a ++ b))) := by
  rw [← List.filter_append]
  exact filter_beneath_distinct p keep kept (a ++ b)

theorem filter_beneath_intersectAll (p : α → Truth) (keep : α → Bool)
    (kept : ∀ a, admits (p a) = true → keep a = true) (a b : List α) :
    Same .bag (select p (intersectAll (a.filter keep) (b.filter keep))) (select p (intersectAll a b)) :=
  List.perm_iff_count.mpr fun x => by
    rw [count_where, count_where, count_intersectAll, count_intersectAll]
    by_cases h : admits (p x) = true
    · have counted : ∀ rows : List α, (rows.filter keep).count x = rows.count x := fun _ => List.count_filter (kept x h)
      rw [counted a, counted b]
    · simp [h]

theorem filter_beneath_exceptAll (p : α → Truth) (keep : α → Bool)
    (kept : ∀ a, admits (p a) = true → keep a = true) (a b : List α) :
    Same .bag (select p (exceptAll (a.filter keep) (b.filter keep))) (select p (exceptAll a b)) :=
  List.perm_iff_count.mpr fun x => by
    rw [count_where, count_where, count_exceptAll, count_exceptAll]
    by_cases h : admits (p x) = true
    · have counted : ∀ rows : List α, (rows.filter keep).count x = rows.count x := fun _ => List.count_filter (kept x h)
      rw [counted a, counted b]
    · simp [h]

theorem filter_beneath_intersect (p : α → Truth) (keep : α → Bool)
    (kept : ∀ a, admits (p a) = true → keep a = true) (a b : List α) :
    Same .bag (select p (intersect (a.filter keep) (b.filter keep))) (select p (intersect a b)) := by
  refine nodup_bag (List.Pairwise.filter _ (distinct_nodup _)) (List.Pairwise.filter _ (distinct_nodup _)) fun x => ?_
  unfold select
  simp only [List.mem_filter, mem_intersect]
  constructor
  · rintro ⟨⟨left, right⟩, accepted⟩
    exact ⟨⟨left.1, right.1⟩, accepted⟩
  · rintro ⟨⟨left, right⟩, accepted⟩
    exact ⟨⟨⟨left, kept x accepted⟩, ⟨right, kept x accepted⟩⟩, accepted⟩

/-- A row that the filter leaves out of the second input could have taken away only a row that `p` refuses. -/
theorem filter_beneath_except (p : α → Truth) (keep : α → Bool)
    (kept : ∀ a, admits (p a) = true → keep a = true) (a b : List α) :
    Same .bag (select p (except (a.filter keep) (b.filter keep))) (select p (except a b)) := by
  refine nodup_bag (List.Pairwise.filter _ (distinct_nodup _)) (List.Pairwise.filter _ (distinct_nodup _)) fun x => ?_
  unfold select
  simp only [List.mem_filter, mem_except]
  constructor
  · rintro ⟨⟨left, absent⟩, accepted⟩
    exact ⟨⟨left.1, fun right => absent ⟨right, kept x accepted⟩⟩, accepted⟩
  · rintro ⟨⟨left, absent⟩, accepted⟩
    exact ⟨⟨⟨left, kept x accepted⟩, fun right => absent right.1⟩, accepted⟩

end Sets

/-- A filter beneath a row bound lets in a row that the bound would have cut. -/
theorem a_row_bound_takes_no_filter :
    select (fun n : Nat => some (n == 2)) (slice 0 (some 1) ([1, 2].filter fun n => n == 2)) = [2] ∧
      select (fun n : Nat => some (n == 2)) (slice 0 (some 1) [1, 2]) = [] := by
  decide

end KeyFilter

#print axioms flatMap_same
#print axioms join_same
#print axioms leftJoin_same
#print axioms fullJoin_same
#print axioms semiJoin_same
#print axioms antiJoin_same
#print axioms markJoin_same
#print axioms inner_comm
#print axioms inner_assoc
#print axioms where_left_moves_iff
#print axioms where_right_moves_iff
#print axioms on_left_moves_iff
#print axioms on_right_moves_iff
#print axioms semi_on_left
#print axioms selection_on_left
#print axioms selection_on_right
#print axioms condition_on_left
#print axioms condition_on_right
#print axioms hash_join_is_kept
#print axioms hash_join_is_joined
#print axioms the_build_side_decides_who_is_kept
#print axioms own_filter_on_left
#print axioms own_filter_on_right
#print axioms filter_on_left
#print axioms filter_on_right
#print axioms mark_is_semi
#print axioms left_is_inner
#print axioms distinct_same
#print axioms distinct_where
#print axioms intersectAll_step
#print axioms exceptAll_step
#print axioms count_intersectAll
#print axioms count_exceptAll
#print axioms intersectAll_exceptAll
#print axioms distinct_intersectAll
#print axioms intersectAll_where
#print axioms exceptAll_where
#print axioms groupBy_is_groups
#print axioms groups_same
#print axioms having_key
#print axioms apply_aggregate
#print axioms apply_groups
#print axioms apply_singleton_outer_join
#print axioms distinct_is_dropped
#print axioms a_sort_is_dropped
#print axioms a_limit_is_dropped
#print axioms slice_is_a_range
#print axioms slice_by_end
#print axioms slice_append
#print axioms skip_can_progress
#print axioms passed_prefix_keeps_fetch
#print axioms skipping_one_too_many_loses_a_row
#print axioms fused_bounds
#print axioms a_dropped_limit_is_enough
#print axioms Enough.select
#print axioms filter_beneath
#print axioms filter_beneath_selection
#print axioms filter_beneath_projection
#print axioms filter_beneath_sort
#print axioms filter_beneath_distinct
#print axioms filter_beneath_groups
#print axioms a_filter_by_spelling_splits_a_group
#print axioms applied_where
#print axioms selection_on_apply_input
#print axioms selection_on_apply_dependent
#print axioms filter_beneath_unnest
#print axioms filter_beneath_append
#print axioms filter_beneath_union
#print axioms filter_beneath_intersectAll
#print axioms filter_beneath_exceptAll
#print axioms filter_beneath_intersect
#print axioms filter_beneath_except
#print axioms a_row_bound_takes_no_filter
#print axioms a_bucket_holds_the_matches
#print axioms pieces_are_the_join
#print axioms spilled_parts_are_the_join
#print axioms the_unmatched_are_told_once
#print axioms the_index_answers_intersectAll
#print axioms the_index_answers_exceptAll
#print axioms takeFirst_keeps
#print axioms a_bucket_takes_for_all

end RTDB.Query.Semantics
