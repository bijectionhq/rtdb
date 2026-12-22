import RTDB.Query.Relational
import RTDB.Query.OuterJoin

set_option autoImplicit false

/-!
# The relational operators over bags

Projection, joins on keys and grouping, over relations held as lists (`RTDB.Query.Relational`).

Projection keeps every row, duplicates included, and commutes with selection (`project_length`, `select_project`).
Two keys are equal by SQL equality when both are present. When either is absent, `absentEquality` decides:
join keys are unknown beside a NULL, while `IS NOT DISTINCT FROM` and groups put NULL with NULL, at any depth inside a
list or struct (`together`, an equivalence).
So an inner join on keys never pairs an absent key (`inner_join_keys_present`), and grouping keys are reflexive and
symmetric (`keyEq_refl`, `keyEq_symm`), NULL included. A left join keeps every left row
(`RTDB.Query.OuterJoin.left_join_keeps_every_left_row`) and extends an unmatched one with NULL
(`unmatched_left_row_is_null_extended`). Grouping partitions the rows: every row lands in exactly one group
(`groupBy_size`).

Rust refinement: `rtdb_value::truth::absent_equality` (Verus area `three_valued`, link `link_absent_equality`),
called by the key readers of `rtdb-query-operators` and by `OrderKey::same_sql_group`.
-/

namespace RTDB.Query.Operators

open RTDB.Query.Relational

/-! ## Projection -/

section Projection

variable {Row Out : Type}

/-- Projection keeps every row: SQL `SELECT` without `DISTINCT` is a bag map. -/
theorem project_length (f : Row → Out) (rows : List Row) : (rows.map f).length = rows.length :=
  List.length_map f

/-- A selection over projected rows is the selection, through the projection, before projecting. -/
theorem select_project (p : Out → Truth) (f : Row → Out) (rows : List Row) :
    select p (rows.map f) = (select (fun r => p (f r)) rows).map f := by
  induction rows with
  | nil => rfl
  | cons r rest ih =>
    simp only [select] at ih ⊢
    simp only [List.map_cons, List.filter_cons]
    cases h : admits (p (f r)) <;> simp [h, ih]

end Projection

/-! ## Key equality -/

/-- How two keys compare when either is absent (Rust `truth::NullEquality`). -/
inductive NullEquality where
  | unknown
  | grouped
  deriving DecidableEq

/-- The equality of two keys when either is absent: `none` when both are present. -/
def absentEquality (nulls : NullEquality) (leftAbsent rightAbsent : Bool) : Option Truth :=
  if !leftAbsent && !rightAbsent then none
  else match nulls with
    | .unknown => some none
    | _ => some (some (leftAbsent && rightAbsent))

section Keys

variable {α : Type} (order : α → α → Ordering)

/-- Key equality: the absent rule, then SQL equality of present keys. -/
def keyEq (nulls : NullEquality) (x y : Option α) : Truth :=
  match absentEquality nulls x.isNone y.isNone with
  | some t => t
  | none => compared order .eq x y

/-- Join keys are plain SQL equality. -/
theorem keyEq_unknown (x y : Option α) : keyEq order .unknown x y = compared order .eq x y := by
  cases x <;> cases y <;> rfl

/-- Keys that put NULL with NULL are reflexive over a reflexive order, NULL included. -/
theorem keyEq_refl (nulls : NullEquality) (together : nulls ≠ .unknown) (refl : ∀ a, order a a = .eq)
    (x : Option α) : keyEq order nulls x x = some true := by
  cases x with
  | none =>
    cases nulls with
    | unknown => exact absurd rfl together
    | grouped => rfl
  | some a => exact compared_eq_refl order refl a

/-- Key equality is symmetric over an antisymmetric order. -/
theorem keyEq_symm (nulls : NullEquality) (antisymm : ∀ a b, order b a = (order a b).swap) (x y : Option α) :
    keyEq order nulls y x = keyEq order nulls x y := by
  cases x with
  | none => cases y <;> cases nulls <;> rfl
  | some a =>
    cases y with
    | none => cases nulls <;> rfl
    | some b => exact compared_eq_symm order antisymm (some a) (some b)

/-- An inner join on join keys never pairs a row whose key is absent. -/
theorem inner_join_keys_present {L R : Type} (left : L → Option α) (right : R → Option α)
    (ls : List L) (rs : List R) (pair : L × R)
    (kept : pair ∈ join (fun p => keyEq order .unknown (left p.1) (right p.2)) ls rs) :
    (left pair.1).isSome ∧ (right pair.2).isSome := by
  have admitted : admits (keyEq order .unknown (left pair.1) (right pair.2)) = true := (List.mem_filter.mp kept).2
  rw [keyEq_unknown] at admitted
  cases hl : left pair.1 with
  | none => rw [hl] at admitted; cases admitted
  | some a =>
    cases hr : right pair.2 with
    | none => rw [hl, hr] at admitted; cases admitted
    | some b => exact ⟨rfl, rfl⟩

/-! ### Outer joins on keys

A join matches through its ON predicate's three-valued semantics, whatever its kind (spec `sql.allium`: NULL stays
apart). A key written `=` is `keyEq .unknown`, which never pairs NULL with NULL; only `IS NOT DISTINCT FROM` is
`keyEq .grouped`. So a left join on `=` keys extends a left row whose key is absent with NULL, once
(`left_join_absent_key_extended`). The rule that took NULL equal to NULL because the join preserves its probe side
pairs such a row with every right row whose key is absent instead (`null_safe_pairs_absent_keys`), so the kind of the
join cannot choose the null rule. Rust: every `BatchJoin` hash key is an `=` of the ON clause
(`join_key::project_keys`), compared under `NullEquality::Unknown` in every join kind, and a NULL probe key finds no
build row. -/

/-- A left join on `=` keys extends a row whose key is absent with NULL, once, whatever the right side holds. -/
theorem left_join_absent_key_extended {L R : Type} (left : L → Option α) (right : R → Option α) (row : L)
    (absent : left row = none) (rs : List R) :
    RTDB.Query.OuterJoin.matchFor (fun l r => keyEq order .unknown (left l) (right r)) row rs = [none] := by
  apply RTDB.Query.OuterJoin.unmatched_left_row_is_null_extended
  intro item _
  show RTDB.Query.OuterJoin.accepts (keyEq order .unknown (left row) (right item)) = false
  rw [keyEq_unknown, absent]
  rfl

/-- Taking NULL equal to NULL instead pairs an absent left key with an absent right key. -/
theorem null_safe_pairs_absent_keys {L R : Type} (left : L → Option α) (right : R → Option α) (row : L) (r : R)
    (absentLeft : left row = none) (absentRight : right r = none) :
    RTDB.Query.OuterJoin.matchFor (fun l r => keyEq order .grouped (left l) (right r)) row [r] = [some r] := by
  have pairs : RTDB.Query.OuterJoin.accepts (keyEq order .grouped (left row) (right r)) = true := by
    rw [absentLeft, absentRight]
    rfl
  simp [RTDB.Query.OuterJoin.matchFor, List.filter_cons, pairs]

end Keys

/-! ### Nested keys

A key can hold lists and structs, whose members can be absent (Rust `OrderKey::equality` under
`NullEquality::Grouped`). A struct is the list of its fields' values here: two structs with other field names are never
together. `nulls` says whether an absent member is together with another. With it the relation is an equivalence, so a
row is in one group with itself. Without it a list that holds a NULL is not (`apart_without_nested_nulls`), and an
operator that groups by such a value splits one row's group. -/

section Nested

variable {α : Type}

/-- A key: absent, a scalar, or the members of a list or struct. -/
inductive Nested (α : Type) where
  | absent
  | atom (a : α)
  | list (members : List (Nested α))

mutual
/-- Whether a grouping puts two keys together. -/
def together (nulls : Bool) (same : α → α → Bool) : Nested α → Nested α → Bool
  | .absent, .absent => nulls
  | .atom a, .atom b => same a b
  | .list xs, .list ys => togetherAll nulls same xs ys
  | .absent, .atom _ => false
  | .absent, .list _ => false
  | .atom _, .absent => false
  | .atom _, .list _ => false
  | .list _, .absent => false
  | .list _, .atom _ => false

/-- Member by member, with equal lengths. -/
def togetherAll (nulls : Bool) (same : α → α → Bool) : List (Nested α) → List (Nested α) → Bool
  | [], [] => true
  | x :: xs, y :: ys => together nulls same x y && togetherAll nulls same xs ys
  | [], _ :: _ => false
  | _ :: _, [] => false
end

variable {same : α → α → Bool}

mutual
/-- Every key is together with itself, whatever it holds. -/
theorem together_refl (refl : ∀ a, same a a = true) : ∀ x : Nested α, together true same x x = true
  | .absent => by simp [together]
  | .atom a => by simp [together, refl a]
  | .list xs => by simp [together, togetherAll_refl refl xs]

theorem togetherAll_refl (refl : ∀ a, same a a = true) :
    ∀ xs : List (Nested α), togetherAll true same xs xs = true
  | [] => by simp [togetherAll]
  | x :: xs => by simp [togetherAll, together_refl refl x, togetherAll_refl refl xs]
end

mutual
theorem together_symm (nulls : Bool) (symm : ∀ a b, same b a = same a b) :
    ∀ x y : Nested α, together nulls same y x = together nulls same x y
  | .absent, .absent => rfl
  | .atom a, .atom b => by simp [together, symm a b]
  | .list xs, .list ys => by simp [together, togetherAll_symm nulls symm xs ys]
  | .absent, .atom _ => by simp [together]
  | .absent, .list _ => by simp [together]
  | .atom _, .absent => by simp [together]
  | .atom _, .list _ => by simp [together]
  | .list _, .absent => by simp [together]
  | .list _, .atom _ => by simp [together]

theorem togetherAll_symm (nulls : Bool) (symm : ∀ a b, same b a = same a b) :
    ∀ xs ys : List (Nested α), togetherAll nulls same ys xs = togetherAll nulls same xs ys
  | [], [] => rfl
  | x :: xs, y :: ys => by simp [togetherAll, together_symm nulls symm x y, togetherAll_symm nulls symm xs ys]
  | [], _ :: _ => by simp [togetherAll]
  | _ :: _, [] => by simp [togetherAll]
end

mutual
theorem together_trans (nulls : Bool) (trans : ∀ a b c, same a b = true → same b c = true → same a c = true) :
    ∀ x y z : Nested α, together nulls same x y = true → together nulls same y z = true →
      together nulls same x z = true
  | .absent, .absent, _, _, q => q
  | .atom a, .atom b, .atom c, p, q => by
    simp only [together] at p q ⊢
    exact trans a b c p q
  | .list xs, .list ys, .list zs, p, q => by
    simp only [together] at p q ⊢
    exact togetherAll_trans nulls trans xs ys zs p q
  | .atom _, .atom _, .absent, _, q => by simp [together] at q
  | .atom _, .atom _, .list _, _, q => by simp [together] at q
  | .list _, .list _, .absent, _, q => by simp [together] at q
  | .list _, .list _, .atom _, _, q => by simp [together] at q
  | .absent, .atom _, _, p, _ => by simp [together] at p
  | .absent, .list _, _, p, _ => by simp [together] at p
  | .atom _, .absent, _, p, _ => by simp [together] at p
  | .atom _, .list _, _, p, _ => by simp [together] at p
  | .list _, .absent, _, p, _ => by simp [together] at p
  | .list _, .atom _, _, p, _ => by simp [together] at p

theorem togetherAll_trans (nulls : Bool) (trans : ∀ a b c, same a b = true → same b c = true → same a c = true) :
    ∀ xs ys zs : List (Nested α), togetherAll nulls same xs ys = true → togetherAll nulls same ys zs = true →
      togetherAll nulls same xs zs = true
  | [], [], _, _, q => q
  | x :: xs, y :: ys, z :: zs, p, q => by
    simp only [togetherAll, Bool.and_eq_true] at p q ⊢
    exact ⟨together_trans nulls trans x y z p.1 q.1, togetherAll_trans nulls trans xs ys zs p.2 q.2⟩
  | _ :: _, _ :: _, [], _, q => by simp [togetherAll] at q
  | [], _ :: _, _, p, _ => by simp [togetherAll] at p
  | _ :: _, [], _, p, _ => by simp [togetherAll] at p
end

/-- Leaving NULL apart from NULL inside a list leaves that list apart from itself. -/
theorem apart_without_nested_nulls (same : α → α → Bool) :
    together false same (.list [.absent]) (.list [.absent]) = false := by
  simp [together, togetherAll]

end Nested

/-! ## Grouping -/

section Grouping

variable {Row β : Type}

/-- Put a row in the first group whose key it shares, or open a group for it. -/
def place (same : β → β → Bool) (key : Row → β) (r : Row) : List (β × List Row) → List (β × List Row)
  | [] => [(key r, [r])]
  | (k, rs) :: gs => if same k (key r) then (k, rs ++ [r]) :: gs else (k, rs) :: place same key r gs

/-- `GROUP BY`: the groups in order of their first row. -/
def groupBy (same : β → β → Bool) (key : Row → β) (rows : List Row) : List (β × List Row) :=
  rows.foldl (fun gs r => place same key r gs) []

/-- The number of rows the groups hold. -/
def size (gs : List (β × List Row)) : Nat := (gs.map fun g => g.2.length).sum

theorem place_size (same : β → β → Bool) (key : Row → β) (r : Row) :
    ∀ gs : List (β × List Row), size (place same key r gs) = size gs + 1
  | [] => rfl
  | (k, rs) :: gs => by
    have ih := place_size same key r gs
    simp only [size] at ih ⊢
    simp only [place]
    cases same k (key r) <;> simp [ih] <;> omega

/-- Grouping keeps every row exactly once. -/
theorem groupBy_size (same : β → β → Bool) (key : Row → β) (rows : List Row) :
    size (groupBy same key rows) = rows.length := by
  suffices h : ∀ gs : List (β × List Row),
      size (rows.foldl (fun gs r => place same key r gs) gs) = size gs + rows.length by
    simpa [groupBy, size] using h []
  induction rows with
  | nil => intro gs; rfl
  | cons r rest ih =>
    intro gs
    rw [List.foldl_cons, ih, place_size, List.length_cons]
    omega

end Grouping

end RTDB.Query.Operators
