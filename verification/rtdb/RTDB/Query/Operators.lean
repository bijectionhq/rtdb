import RTDB.Query.Relational
import RTDB.Query.OuterJoin

set_option autoImplicit false

/-!
# The relational operators over bags

Projection, joins on keys and grouping, over relations held as lists (`RTDB.Query.Relational`).

Projection keeps every row, duplicates included, and commutes with selection (`project_length`, `select_project`).
Two keys are equal by SQL equality when both are present. When either is absent, `absentEquality` decides:
join keys are unknown beside a NULL, while `IS NOT DISTINCT FROM` keys and groups put NULL with NULL.
So an inner join on keys never pairs an absent key (`inner_join_keys_present`), and grouping keys are reflexive and
symmetric (`keyEq_refl`, `keyEq_symm`), NULL included. A left join keeps every left row
(`RTDB.Query.OuterJoin.left_join_keeps_every_left_row`) and extends an unmatched one with NULL
(`unmatched_left_row_is_null_extended`). Grouping partitions the rows: every row lands in exactly one group
(`groupBy_size`).

Rust refinement: `rtdb_value::truth::absent_equality` (Verus area `three_valued`, link `link_absent_equality`),
called by the key readers of `rtdb-query-operators` and by `OrderKey::same_group`.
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
  | equal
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
    | equal => rfl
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
`keyEq .equal`. So a left join on `=` keys extends a left row whose key is absent with NULL, once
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
    RTDB.Query.OuterJoin.matchFor (fun l r => keyEq order .equal (left l) (right r)) row [r] = [some r] := by
  have pairs : RTDB.Query.OuterJoin.accepts (keyEq order .equal (left row) (right r)) = true := by
    rw [absentLeft, absentRight]
    rfl
  simp [RTDB.Query.OuterJoin.matchFor, List.filter_cons, pairs]

end Keys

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
