import RTDB.Core.Temporal.Span

set_option autoImplicit false

/-!
# The relational core of RTDB's query stack

The meaning that SQL and XTQL evaluation refine, stated as laws.

A truth is SQL's three-valued truth: `none` is unknown.
Conjunction is the minimum and disjunction the maximum of `false < unknown < true`, and negation reflects that order.
`conj_exact`, `disj_exact` and `neg_exact` characterize these connectives as the strong Kleene ones.
A connective is known exactly when every completion of its unknown operands gives one value.

A relation is a bag of rows held as a list. Unless a law says otherwise, the order of the list carries no meaning.
`WHERE` keeps a row exactly when its predicate is true (`select`).
A comparison with an absent operand is unknown (`compared`), and `IN` is the disjunction of its equalities (`within`).
An index range answers a comparison exactly when it holds the values that compare as asked and no absent value (`index_scan_exact`).
The as-of read keeps the rows whose valid and system intervals meet the window (`RTDB.Core.Temporal.project`).
A predicate on identity and value commutes with it (`select_as_of`).

Rust refinement: `rtdb_value::truth` (Verus area `three_valued`, link area `three_valued`).
-/

namespace RTDB.Query.Relational

/-- SQL's three-valued truth. `none` is unknown. -/
abbrev Truth := Option Bool

instance forallTruth (P : Truth → Prop) [DecidablePred P] : Decidable (∀ t : Truth, P t) :=
  if h : P none ∧ P (some false) ∧ P (some true) then
    isTrue fun
      | none => h.1
      | some false => h.2.1
      | some true => h.2.2
  else
    isFalse fun all => h ⟨all none, all (some false), all (some true)⟩

instance forallBool (P : Bool → Prop) [DecidablePred P] : Decidable (∀ b : Bool, P b) :=
  if h : P false ∧ P true then
    isTrue fun
      | false => h.1
      | true => h.2
  else
    isFalse fun all => h ⟨all false, all true⟩

/-- The truth order: false below unknown below true. -/
def rank : Truth → Nat
  | some false => 0
  | none => 1
  | some true => 2

/-- Conjunction: the meet of the truth order. -/
def conj (a b : Truth) : Truth := if rank a ≤ rank b then a else b

/-- Disjunction: the join of the truth order. -/
def disj (a b : Truth) : Truth := if rank b ≤ rank a then a else b

/-- Negation: the reflection of the truth order. -/
def neg : Truth → Truth
  | none => none
  | some b => some (!b)

/-- `WHERE`, `ON` and `HAVING` keep a row exactly when its predicate is true. -/
def admits : Truth → Bool
  | some b => b
  | none => false

/-- An unknown truth is completed by every known value, a known one only by itself. -/
def Completes (t : Truth) (b : Bool) : Prop := t = none ∨ t = some b

instance (t : Truth) (b : Bool) : Decidable (Completes t b) :=
  inferInstanceAs (Decidable (_ ∨ _))

/-! ## The connectives -/

/-- Conjunction is the strong Kleene one: it is known exactly when every completion of its operands agrees. -/
theorem conj_exact : ∀ (a b : Truth) (v : Bool),
    conj a b = some v ↔ ∀ x y, Completes a x → Completes b y → (x && y) = v := by
  decide

theorem disj_exact : ∀ (a b : Truth) (v : Bool),
    disj a b = some v ↔ ∀ x y, Completes a x → Completes b y → (x || y) = v := by
  decide

theorem neg_exact : ∀ (a : Truth) (v : Bool), neg a = some v ↔ ∀ x, Completes a x → (!x) = v := by
  decide

/-- On known operands the connectives are Boolean. -/
theorem known_connectives : ∀ x y : Bool,
    conj (some x) (some y) = some (x && y) ∧ disj (some x) (some y) = some (x || y) ∧ neg (some x) = some (!x) := by
  decide

theorem conj_comm : ∀ a b : Truth, conj a b = conj b a := by decide
theorem conj_assoc : ∀ a b c : Truth, conj (conj a b) c = conj a (conj b c) := by decide
theorem disj_comm : ∀ a b : Truth, disj a b = disj b a := by decide
theorem disj_assoc : ∀ a b c : Truth, disj (disj a b) c = disj a (disj b c) := by decide
theorem conj_disj_distrib : ∀ a b c : Truth, conj a (disj b c) = disj (conj a b) (conj a c) := by decide
theorem neg_neg : ∀ a : Truth, neg (neg a) = a := by decide
theorem neg_conj : ∀ a b : Truth, neg (conj a b) = disj (neg a) (neg b) := by decide
theorem neg_disj : ∀ a b : Truth, neg (disj a b) = conj (neg a) (neg b) := by decide

theorem admits_conj : ∀ a b : Truth, admits (conj a b) = (admits a && admits b) := by decide
theorem admits_disj : ∀ a b : Truth, admits (disj a b) = (admits a || admits b) := by decide

theorem disj_true : ∀ a b : Truth, disj a b = some true ↔ a = some true ∨ b = some true := by decide
theorem disj_false : ∀ a b : Truth, disj a b = some false ↔ a = some false ∧ b = some false := by decide

/-- Exactly one of a truth, its negation and its unknownness admits. -/
theorem trichotomy : ∀ t : Truth, [admits t, admits (neg t), t.isNone].count true = 1 := by decide

/-- Two values cannot carry SQL truth: negation does not admit the rows its operand leaves out. -/
theorem negation_is_not_complement : ¬ ∀ t : Truth, admits (neg t) = !admits t := by decide

/-! ## Bags -/

section Bags

variable {Row : Type}

/-- `WHERE`: the rows whose predicate is true, in their order. -/
def select (p : Row → Truth) (rows : List Row) : List Row := rows.filter fun r => admits (p r)

/-- A conjunctive predicate filters in stages, in either order. -/
theorem select_conj (p q : Row → Truth) (rows : List Row) :
    select (fun r => conj (p r) (q r)) rows = select q (select p rows) := by
  induction rows with
  | nil => rfl
  | cons r rest ih =>
    have split := admits_conj (p r) (q r)
    cases hp : admits (p r) <;> cases hq : admits (q r) <;> simp_all [select, List.filter_cons]

theorem select_disj (p q : Row → Truth) (rows : List Row) :
    select (fun r => disj (p r) (q r)) rows = rows.filter fun r => admits (p r) || admits (q r) := by
  simp only [select, admits_disj]

theorem select_append (p : Row → Truth) (first second : List Row) :
    select p (first ++ second) = select p first ++ select p second := by
  simp only [select, List.filter_append]

/-- Every row is kept by a predicate, by its negation or by neither because it is unknown, exactly once. -/
theorem select_partition (p : Row → Truth) (rows : List Row) :
    (select p rows).length + (select (fun r => neg (p r)) rows).length +
      (rows.filter fun r => (p r).isNone).length = rows.length := by
  induction rows with
  | nil => rfl
  | cons r rest ih =>
    simp only [select, List.filter_cons] at ih ⊢
    cases h : p r with
    | none => simp [h, admits, neg]; omega
    | some b => cases b <;> simp [h, admits, neg] <;> omega

/-- A row with an unknown predicate is in neither `WHERE p` nor `WHERE NOT p`. -/
theorem unknown_row_is_lost : select (fun t : Truth => t) [none] ++ select neg [none] = [] := rfl

end Bags

/-! ## Comparison, `BETWEEN` and `IN` -/

/-- The comparisons a predicate and an index range share. -/
inductive Comparison where
  | eq
  | lt
  | le
  | gt
  | ge
  deriving DecidableEq

/-- Whether an order between the left and right operands satisfies the comparison. -/
def Comparison.holds : Comparison → Ordering → Bool
  | .eq, o => o == .eq
  | .lt, o => o == .lt
  | .le, o => o != .gt
  | .gt, o => o == .gt
  | .ge, o => o != .lt

/-- The same comparison read from the other operand. -/
def Comparison.mirror : Comparison → Comparison
  | .eq => .eq
  | .lt => .gt
  | .le => .ge
  | .gt => .lt
  | .ge => .le

theorem Comparison.mirror_holds (op : Comparison) (o : Ordering) : op.mirror.holds o = op.holds o.swap := by
  cases op <;> cases o <;> rfl

theorem Comparison.mirror_mirror (op : Comparison) : op.mirror.mirror = op := by
  cases op <;> rfl

section Compare

variable {α : Type} (order : α → α → Ordering)

/-- A comparison of two operands, either of which may be absent. -/
def compared (op : Comparison) : Option α → Option α → Truth
  | some a, some b => some (op.holds (order a b))
  | _, _ => none

/-- Swapping the operands of an antisymmetric order mirrors the comparison. -/
theorem compared_mirror (antisymm : ∀ a b, order b a = (order a b).swap) (op : Comparison) (x y : Option α) :
    compared order op.mirror y x = compared order op x y := by
  match x, y with
  | some a, some b =>
    simp only [compared, Comparison.mirror_holds]
    rw [antisymm a b, Ordering.swap_swap]
  | none, y => cases y <;> rfl
  | some _, none => rfl

/-- `x BETWEEN low AND high`. -/
def between (x low high : Option α) : Truth :=
  conj (compared order .ge x low) (compared order .le x high)

theorem between_absent (low high : Option α) : between order none low high = none := by
  cases low <;> cases high <;> rfl

/-- `x IN (values)`: the disjunction of its equalities, false when the list is empty. -/
def within (x : Option α) : List (Option α) → Truth
  | [] => some false
  | v :: rest => disj (compared order .eq x v) (within x rest)

theorem within_true (x : Option α) (values : List (Option α)) :
    within order x values = some true ↔ ∃ v ∈ values, compared order .eq x v = some true := by
  induction values with
  | nil => simp [within]
  | cons v rest ih => simp [within, disj_true, ih]

theorem within_false (x : Option α) (values : List (Option α)) :
    within order x values = some false ↔ ∀ v ∈ values, compared order .eq x v = some false := by
  induction values with
  | nil => simp [within]
  | cons v rest ih => simp [within, disj_false, ih]

/-- `x NOT IN (values)` never admits a row when a value is absent. -/
theorem not_within_absent (x : Option α) (values : List (Option α)) (absent : none ∈ values) :
    admits (neg (within order x values)) = false := by
  have known : within order x values ≠ some false := fun refuted => by
    have := (within_false order x values).mp refuted none absent
    cases x <;> simp [compared] at this
  cases h : within order x values with
  | none => rfl
  | some b => cases b <;> simp_all [neg, admits]

/-- An index range answers a comparison with a fixed bound exactly.
`exact` is the range's contract for present values (Verus `compared_range`, over an order-preserving key).
`absent` says no absent value lies in the range. -/
theorem index_scan_exact {Row : Type} (op : Comparison) (bound : α) (value : Row → Option α)
    (inRange : Option α → Bool) (exact : ∀ v, inRange (some v) = op.holds (order v bound))
    (absent : inRange none = false) (rows : List Row) :
    rows.filter (fun r => inRange (value r)) = select (fun r => compared order op (value r) (some bound)) rows := by
  unfold select
  congr 1
  funext r
  show inRange (value r) = admits (compared order op (value r) (some bound))
  cases h : value r <;> simp [compared, admits, exact, absent]

end Compare

/-! ## Products and joins -/

section Join

variable {L R : Type}

def cross : List L → List R → List (L × R)
  | [], _ => []
  | l :: rest, right => right.map (fun r => (l, r)) ++ cross rest right

/-- An inner join: the pairs whose condition is true. -/
def join (on : L × R → Truth) (left : List L) (right : List R) : List (L × R) := select on (cross left right)

private theorem select_pairs (p : L → Truth) (l : L) (right : List R) :
    select (fun lr : L × R => p lr.1) (right.map fun r => (l, r)) =
      if admits (p l) then right.map (fun r => (l, r)) else [] := by
  induction right with
  | nil => split <;> rfl
  | cons r rest ih =>
    simp only [select, List.map_cons, List.filter_cons] at ih ⊢
    rw [ih]
    cases admits (p l) <;> simp

theorem select_cross (p : L → Truth) (left : List L) (right : List R) :
    select (fun lr => p lr.1) (cross left right) = cross (select p left) right := by
  induction left with
  | nil => rfl
  | cons l rest ih =>
    simp only [cross, select_append, select_pairs, ih]
    simp only [select, List.filter_cons]
    cases admits (p l) <;> simp [cross, select]

/-- A conjunct on the left operand moves below an inner join. -/
theorem select_pushes_into_join (p : L → Truth) (on : L × R → Truth) (left : List L) (right : List R) :
    select (fun lr => conj (p lr.1) (on lr)) (cross left right) = join on (select p left) right := by
  rw [select_conj, select_cross]
  rfl

end Join

/-! ## The as-of read -/

section AsOf

open RTDB.Core.Temporal (Row Window project)

variable {K V : Type}

/-- The rows visible through a bitemporal window. -/
def asOf (w : Window) (rows : List (Row K V)) : List (Row K V) := rows.filterMap (project w)

theorem project_keeps_identity {w : Window} {r out : Row K V} (h : project w r = some out) :
    out.iid = r.iid ∧ out.value = r.value := by
  dsimp only [project] at h
  split at h
  · split at h <;> cases h <;> exact ⟨rfl, rfl⟩
  · contradiction

theorem filter_filterMap {α β : Type} {f : α → Option β} {q : β → Bool} {q' : α → Bool}
    (keeps : ∀ a b, f a = some b → q b = q' a) (l : List α) :
    (l.filterMap f).filter q = (l.filter q').filterMap f := by
  induction l with
  | nil => rfl
  | cons a rest ih =>
    cases h : f a with
    | none => cases hq : q' a <;> simp [List.filterMap, List.filter, h, hq, ih]
    | some b =>
      have kept := keeps a b h
      cases hq : q' a <;> simp [List.filterMap, List.filter, h, hq, kept, ih]

/-- A predicate on identity and value selects the same rows before or after the as-of read. -/
theorem select_as_of (p : K → V → Truth) (w : Window) (rows : List (Row K V)) :
    select (fun r => p r.iid r.value) (asOf w rows) = asOf w (select (fun r => p r.iid r.value) rows) :=
  filter_filterMap (fun _ _ h => by
    obtain ⟨iid, value⟩ := project_keeps_identity h
    simp only [iid, value]) rows

end AsOf

end RTDB.Query.Relational
