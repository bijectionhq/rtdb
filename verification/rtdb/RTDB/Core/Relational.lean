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
Equality is the comparison order's, so in SQL a NaN equals a NaN (`nan_equals_nan`).
One total order of binary64 serves every comparison site: the typed relation IR reads it as it is, SQL over numeric
forms, and `numeric_coarsens_key` relates the two (section "The order of binary64").
Every family has that one comparison semantics (`key_equality_is_order`): a normal form or a conversion orders too
(`via_eq`), and an equality of its own would break `=` as `<=` and `>=` (`own_equality_breaks_eq_le_ge`).
IEEE equality is the equality of no reflexive order (`ieee_equality_is_no_order`).
An index range answers a comparison exactly when it holds the values that compare as asked and no absent value (`index_scan_exact`).
The as-of read is not stated here: a scan resolves versions first and filters after, and the law it needs is page
pruning's, `RTDB.Read.FileReach.select_pages_reads_the_row` (a pruned page holds no match and supersedes none).

Rust refinement: `rtdb_scalar::truth` (Verus area `three_valued`, link area `three_valued`).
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

/-- The conjunction of a sequence of truths: SQL equality of two lists of equal length is that of their element
equalities (Rust `tree::agree`, by which `keys/batch.rs` and `OrderKey` compare the members of two lists). -/
def conjAll (xs : List Truth) : Truth := xs.foldl conj (some true)

/-- The fold Rust runs: it stops at the first false. -/
def conjUntilFalse : Truth → List Truth → Truth
  | acc, [] => acc
  | acc, x :: rest => if conj acc x = some false then some false else conjUntilFalse (conj acc x) rest

/-- False absorbs every later truth. -/
theorem foldl_conj_false (xs : List Truth) : xs.foldl conj (some false) = some false := by
  induction xs with
  | nil => rfl
  | cons x rest ih =>
    have absorbs : conj (some false) x = some false := by
      cases x with
      | none => rfl
      | some b => cases b <;> rfl
    show rest.foldl conj (conj (some false) x) = some false
    rw [absorbs]
    exact ih

/-- Stopping at the first false loses nothing: the short-circuit fold is the conjunction. -/
theorem conjUntilFalse_eq (acc : Truth) (xs : List Truth) : conjUntilFalse acc xs = xs.foldl conj acc := by
  induction xs generalizing acc with
  | nil => rfl
  | cons x rest ih =>
    show (if conj acc x = some false then some false else conjUntilFalse (conj acc x) rest)
      = rest.foldl conj (conj acc x)
    by_cases h : conj acc x = some false
    · rw [ite_eq_left h, h, foldl_conj_false]
    · rw [ite_eq_right h]
      exact ih _

theorem conjUntilFalse_conjAll (xs : List Truth) : conjUntilFalse (some true) xs = conjAll xs :=
  conjUntilFalse_eq (some true) xs

/-- `conjAll` is the conjunction element by element, so it is false when some element is false and true only when
every element is true. -/
theorem conjAll_cons (x : Truth) (xs : List Truth) : conjAll (x :: xs) = conj x (conjAll xs) := by
  have unit : ∀ y : Truth, conj (some true) y = y := by
    intro y
    cases y with
    | none => rfl
    | some b => cases b <;> rfl
  have shift : ∀ (a : Truth) (l : List Truth), l.foldl conj a = conj a (l.foldl conj (some true)) := by
    intro a l
    induction l generalizing a with
    | nil =>
      cases a with
      | none => rfl
      | some b => cases b <;> rfl
    | cons y rest ih =>
      show rest.foldl conj (conj a y) = conj a (rest.foldl conj (conj (some true) y))
      rw [unit, ih (conj a y), ih y, conj_assoc]
  show xs.foldl conj (conj (some true) x) = conj x (xs.foldl conj (some true))
  rw [unit, shift x xs]
theorem admits_disj : ∀ a b : Truth, admits (disj a b) = (admits a || admits b) := by decide

theorem disj_true : ∀ a b : Truth, disj a b = some true ↔ a = some true ∨ b = some true := by decide
theorem disj_false : ∀ a b : Truth, disj a b = some false ↔ a = some false ∧ b = some false := by decide

/-- Exactly one of a truth, its negation and its unknownness admits. -/
theorem trichotomy : ∀ t : Truth, [admits t, admits (neg t), t.isNone].count true = 1 := by decide

/-- Two values cannot carry SQL truth: negation does not admit the rows its operand leaves out. -/
theorem negation_is_not_complement : ¬ ∀ t : Truth, admits (neg t) = !admits t := by decide

/-! ## Short-circuit evaluation -/

/-- `AND` (`conjunctive`) or `OR`. -/
def connective (conjunctive : Bool) (a b : Truth) : Truth := if conjunctive then conj a b else disj a b

/-- Whether the left operand alone decides `AND` or `OR`: false absorbs a conjunction and true a disjunction. Rust
`truth::absorbs` (link `link_absorbs`), which `AND`, `OR`, `BETWEEN` and `IN` consult before reading their right
operand. -/
def absorbs (conjunctive : Bool) : Truth → Bool
  | some b => b != conjunctive
  | none => false

/-- The left operand absorbs exactly when the answer is the left operand whatever the right one is, so short-circuit
evaluation never changes an answer and reads the right operand only when the answer can depend on it. -/
theorem absorbs_iff : ∀ (conjunctive : Bool) (a : Truth),
    absorbs conjunctive a = true ↔ ∀ b, connective conjunctive a b = a := by decide

/-- An unknown left operand decides neither connective, so a rule that stopped at it would lose answers. -/
theorem unknown_absorbs_nothing : ∀ conjunctive : Bool, ¬ ∀ b, connective conjunctive none b = none := by decide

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
    cases hp : admits (p r) <;> cases hq : admits (q r) <;> simp_all [select]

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
    | none => simp [admits, neg] at ih ⊢; omega
    | some b => cases b <;> simp [admits, neg] at ih ⊢ <;> omega

/-- A row with an unknown predicate is in neither `WHERE p` nor `WHERE NOT p`. -/
theorem unknown_row_is_lost : select (fun t : Truth => t) [none] ++ select neg [none] = [] := rfl

end Bags

/-! ## Comparison, `BETWEEN` and `IN` -/

/-- The comparisons of a predicate. An index range answers all but `ne`. -/
inductive Comparison where
  | eq
  | ne
  | lt
  | le
  | gt
  | ge
  deriving DecidableEq

/-- Whether an order between the left and right operands satisfies the comparison. -/
def Comparison.holds : Comparison → Ordering → Bool
  | .eq, o => o == .eq
  | .ne, o => o != .eq
  | .lt, o => o == .lt
  | .le, o => o != .gt
  | .gt, o => o == .gt
  | .ge, o => o != .lt

/-- The same comparison read from the other operand. -/
def Comparison.mirror : Comparison → Comparison
  | .eq => .eq
  | .ne => .ne
  | .lt => .gt
  | .le => .ge
  | .gt => .lt
  | .ge => .le

theorem Comparison.mirror_holds (op : Comparison) (o : Ordering) : op.mirror.holds o = op.holds o.swap := by
  cases op <;> cases o <;> rfl

theorem Comparison.mirror_mirror (op : Comparison) : op.mirror.mirror = op := by
  cases op <;> rfl

/-- The comparisons an index range answers: all but `<>`. Rust `rtdb_storage_encoding::index_key::Comparison`. -/
inductive RangeComparison where
  | eq
  | lt
  | le
  | gt
  | ge
  deriving DecidableEq

/-- The predicate comparison a range answers. -/
def RangeComparison.toComparison : RangeComparison → Comparison
  | .eq => .eq
  | .lt => .lt
  | .le => .le
  | .gt => .gt
  | .ge => .ge

/-- The same range comparison read from the other operand. Rust `index_key::Comparison::mirrored` (link area
`ordered_selection`, `mirror_of`). -/
def RangeComparison.mirror : RangeComparison → RangeComparison
  | .eq => .eq
  | .lt => .gt
  | .le => .ge
  | .gt => .lt
  | .ge => .le

/-- The comparison's answer from where the stored value lies: in the compared value's family or not, and there equal to
it, before it or after it. Rust `index_key::comparison::answers` (link area `ordered_selection`). -/
def RangeComparison.answers (op : RangeComparison) (sameFamily : Bool) (o : Ordering) : Bool :=
  sameFamily && op.toComparison.holds o

/-- One end of a key range, against the entries of its bound. Rust `index_key::RangeCut`. -/
inductive RangeCut where
  | nowhere
  | before
  | after
  deriving DecidableEq

/-- Whether a value in this order to the bound lies above the cut. -/
def RangeCut.keepsAbove : RangeCut → Ordering → Bool
  | .nowhere, _ => true
  | .before, o => o != .lt
  | .after, o => o == .gt

/-- Whether a value in this order to the bound lies below the cut. -/
def RangeCut.keepsBelow : RangeCut → Ordering → Bool
  | .nowhere, _ => true
  | .before, o => o == .lt
  | .after, o => o != .gt

/-- Where the range of a comparison starts. Rust `index_key::lower_cut` (link area `range_cut`). -/
def Comparison.lowerCut : Comparison → RangeCut
  | .eq => .before
  | .ne => .nowhere
  | .lt => .nowhere
  | .le => .nowhere
  | .gt => .after
  | .ge => .before

/-- Where the range of a comparison stops. Rust `index_key::upper_cut`. -/
def Comparison.upperCut : Comparison → RangeCut
  | .eq => .after
  | .ne => .nowhere
  | .lt => .before
  | .le => .after
  | .gt => .nowhere
  | .ge => .nowhere

/-- Between its cuts lie exactly the values a comparison holds for. `<>` cuts nothing and stays a residual. -/
theorem Comparison.cuts_answer (op : Comparison) (o : Ordering) (cuts : op ≠ .ne) :
    (op.lowerCut.keepsAbove o && op.upperCut.keepsBelow o) = op.holds o := by
  cases op <;> cases o <;> first
    | rfl
    | exact absurd rfl cuts

/-- Mirroring a range comparison mirrors the predicate it answers. -/
theorem RangeComparison.mirror_toComparison (op : RangeComparison) :
    op.mirror.toComparison = op.toComparison.mirror := by
  cases op <;> rfl

/-- `<>` is the one predicate comparison no range answers. -/
theorem RangeComparison.toComparison_ne (op : RangeComparison) : op.toComparison ≠ .ne := by
  cases op <;> decide

/-- A comparison decided from the order of its operands, which is absent when either operand is.
Rust `rtdb_scalar::truth::compared` (link area `three_valued`). -/
def decided (op : Comparison) : Option Ordering → Truth
  | some o => some (op.holds o)
  | none => none

/-- `x IN (values)` over a non-empty list, from whether a value is absent, whether `x` is present and whether
it equals a present value (`within_membership`). Rust `rtdb_scalar::truth::within_words` row by row. -/
def membership (absent present matched : Bool) : Truth :=
  if !present then none else if matched then some true else if absent then none else some false

section Compare

variable {α : Type} (order : α → α → Ordering)

/-- A comparison of two operands, either of which may be absent. -/
def compared (op : Comparison) : Option α → Option α → Truth
  | some a, some b => some (op.holds (order a b))
  | _, _ => none

/-- The order of two operands, absent when either is. -/
def ordered : Option α → Option α → Option Ordering
  | some a, some b => some (order a b)
  | _, _ => none

/-- The null rule: a comparison is decided from its operands' order alone, and is unknown without one.
Production computes the order once (`compare_predicate_values`) and decides through `truth::compared`. -/
theorem compared_decided (op : Comparison) (x y : Option α) :
    compared order op x y = decided op (ordered order x y) := by
  match x, y with
  | some _, some _ => rfl
  | none, y => cases y <;> rfl
  | some _, none => rfl

/-- Swapping the operands of an antisymmetric order mirrors the comparison. -/
theorem compared_mirror (antisymm : ∀ a b, order b a = (order a b).swap) (op : Comparison) (x y : Option α) :
    compared order op.mirror y x = compared order op x y := by
  match x, y with
  | some a, some b =>
    simp only [compared, Comparison.mirror_holds]
    rw [antisymm a b, Ordering.swap_swap]
  | none, y => cases y <;> rfl
  | some _, none => rfl

/-! ### Equality is the order's

SQL equality is the equality of the comparison order, as in PostgreSQL: there is one comparison semantics.
Over a reflexive order every present value equals itself, so a NaN equals a NaN (`nan_equals_nan`).
IEEE equality, where a NaN equals nothing, is the equality of no reflexive order (`ieee_equality_is_no_order`),
so a sort, `MIN`/`MAX` or a grouping, which need one, would disagree with it. -/

/-- `<>` is the negation of `=`, unknown exactly when `=` is. -/
theorem compared_ne (x y : Option α) :
    compared order .ne x y = neg (compared order .eq x y) := by
  match x, y with
  | some a, some b =>
    show some (Comparison.holds .ne (order a b)) = neg (some (Comparison.holds .eq (order a b)))
    cases order a b <;> rfl
  | none, y => cases y <;> rfl
  | some _, none => rfl

/-- `=` holds exactly when `<=` and `>=` both do. -/
theorem compared_eq_le_ge (x y : Option α) :
    compared order .eq x y = conj (compared order .le x y) (compared order .ge x y) := by
  match x, y with
  | some a, some b =>
    show some (Comparison.holds .eq (order a b))
      = conj (some (Comparison.holds .le (order a b))) (some (Comparison.holds .ge (order a b)))
    cases order a b <;> rfl
  | none, y => cases y <;> rfl
  | some _, none => rfl

/-- Over a reflexive order a present value equals itself. -/
theorem compared_eq_refl (refl : ∀ a, order a a = .eq) (a : α) :
    compared order .eq (some a) (some a) = some true := by
  show some (order a a == .eq) = some true
  rw [refl a]
  rfl

/-- Equality is symmetric over an antisymmetric order. -/
theorem compared_eq_symm (antisymm : ∀ a b, order b a = (order a b).swap) (x y : Option α) :
    compared order .eq y x = compared order .eq x y :=
  compared_mirror order antisymm .eq x y

end Compare

/-! ### One comparison semantics for every family

A family compared through a normal form or a conversion orders by it (`via`), and its `=` is that order's (`via_eq`).
An `=` of its own that differs from the order's at any pair is not `<=` and `>=` (`own_equality_breaks_eq_le_ge`).
Rust: URIs order by their normal form (`UriParts::compare`), and a local time beside an instant by the place the
session zone gives it (`LocalTime::cmp_instant`), both inside `OrderKey::cmp`, by which `OrderKey::sql_eq` decides `=`.
A skipped local reading equals no instant: no order that keeps two readings apart can let both equal the instant they
resolve to (`shared_instant_is_no_order`). -/

/-- An order read through a key map: a normal form, or the place a conversion gives. -/
def via {α β : Type} (key : α → β) (order : β → β → Ordering) (a b : α) : Ordering := order (key a) (key b)

/-- Through an order that ties exactly equal keys, two values are `=` exactly when their keys agree. -/
theorem via_eq {α β : Type} [DecidableEq β] (key : α → β) (order : β → β → Ordering)
    (exact : ∀ x y, order x y = .eq ↔ x = y) (a b : α) :
    compared (via key order) .eq (some a) (some b) = some (decide (key a = key b)) := by
  show some (Comparison.holds .eq (order (key a) (key b))) = some (decide (key a = key b))
  cases h : order (key a) (key b) with
  | eq => rw [decide_eq_true ((exact _ _).mp h)]; rfl
  | lt => rw [decide_eq_false (fun e => by rw [(exact _ _).mpr e] at h; cases h)]; rfl
  | gt => rw [decide_eq_false (fun e => by rw [(exact _ _).mpr e] at h; cases h)]; rfl

/-- Lower bound: an `=` of its own, which differs from the order's at a pair, is not `<=` and `>=` there. -/
theorem own_equality_breaks_eq_le_ge {α : Type} (order : α → α → Ordering) (own : α → α → Bool) (a b : α)
    (differs : own a b ≠ (order a b == .eq)) :
    some (own a b) ≠ conj (compared order .le (some a) (some b)) (compared order .ge (some a) (some b)) := by
  rw [← compared_eq_le_ge]
  intro h
  exact differs (Option.some.inj h)

/-- A present `=` that holds reads a tie in the order. -/
theorem compared_eq_true {α : Type} (order : α → α → Ordering) {a b : α}
    (h : compared order .eq (some a) (some b) = some true) : order a b = .eq := by
  have known : (order a b == .eq) = true := Option.some.inj h
  cases e : order a b with
  | eq => rfl
  | lt => rw [e] at known; exact absurd known (by decide)
  | gt => rw [e] at known; exact absurd known (by decide)

/-- Lower bound: an order whose ties are transitive cannot let two values it keeps apart both equal a third.
Two readings a zone skipped can resolve to one instant, so an order that keeps readings apart gives a skipped
reading a place of its own among instants. -/
theorem shared_instant_is_no_order {α : Type} (order : α → α → Ordering)
    (antisymm : ∀ a b, order b a = (order a b).swap)
    (trans_eq : ∀ a b c, order a b = .eq → order b c = .eq → order a c = .eq)
    (a b i : α) (apart : order a b ≠ .eq) :
    ¬ (compared order .eq (some a) (some i) = some true ∧ compared order .eq (some b) (some i) = some true) := by
  rintro ⟨ha, hb⟩
  have back : order i b = .eq := by rw [antisymm b i, compared_eq_true order hb]; rfl
  exact apart (trans_eq a i b (compared_eq_true order ha) back)

/-- Binary64 as SQL orders it (`rtdb_value::order::TotalF64`, Rust `float_order::cmp_f64`):
`-inf < finite < +inf < NaN`. Finite values are ordered by `inner`, under which `-0.0` and `0.0` tie. -/
inductive Extended (α : Type) where
  | negInf
  | finite (value : α)
  | posInf
  | nan

/-- The position of a value's class in the order. -/
def Extended.rank {α : Type} : Extended α → Nat
  | .negInf => 0
  | .finite _ => 1
  | .posInf => 2
  | .nan => 3

/-- The SQL order of extended values: classes by rank, finite values by `inner`. Every NaN is one greatest value. -/
def extended {α : Type} (inner : α → α → Ordering) : Extended α → Extended α → Ordering
  | .finite a, .finite b => inner a b
  | x, y => compare x.rank y.rank

theorem extended_refl {α : Type} (inner : α → α → Ordering) (refl : ∀ a, inner a a = .eq) :
    ∀ x, extended inner x x = .eq := by
  intro x
  cases x with
  | finite a => exact refl a
  | negInf => rfl
  | posInf => rfl
  | nan => rfl

/-- NaN is above every other value. -/
theorem nan_greatest {α : Type} (inner : α → α → Ordering) (x : Extended α) (other : x ≠ .nan) :
    extended inner x .nan = .lt := by
  cases x with
  | negInf => rfl
  | finite _ => rfl
  | posInf => rfl
  | nan => exact absurd rfl other

/-- `'NaN' = 'NaN'` is true. -/
theorem nan_equals_nan {α : Type} (inner : α → α → Ordering) (refl : ∀ a, inner a a = .eq) :
    compared (extended inner) .eq (some (Extended.nan : Extended α)) (some .nan) = some true :=
  compared_eq_refl (extended inner) (extended_refl inner refl) .nan

/-- IEEE equality: a NaN equals nothing, and other values are compared by the order. -/
def ieeeEq {α : Type} (inner : α → α → Ordering) : Extended α → Extended α → Bool
  | .nan, _ => false
  | _, .nan => false
  | x, y => extended inner x y == .eq

/-- Lower bound: no reflexive order has IEEE equality as its `=`. A NaN is the witness. -/
theorem ieee_equality_is_no_order {α : Type} (inner : α → α → Ordering)
    (order : Extended α → Extended α → Ordering) (refl : ∀ a, order a a = .eq) :
    ∃ x y, compared order .eq (some x) (some y) ≠ some (ieeeEq inner x y) := by
  refine ⟨.nan, .nan, ?_⟩
  show some (order .nan .nan == .eq) ≠ some false
  rw [refl]
  decide

/-! ### The order of binary64

Every comparison site reads one total order (spec `read.allium`, `sql.allium`), the key relation (`keyRelation`). Its
finite values are ordered by `key`, under which negative zero precedes positive zero, and every NaN is one greatest value.
The typed relation IR reads it for predicates, row filters, keys, groups, sorts, extrema and measures alike, so a typed
predicate is `compared` over it.
SQL reads the key relation over numeric forms (`num`, which identifies the zeros; `sqlRelation`; `sql.allium`: NaN is the
greatest number and equals itself, the zeros are equal), so a SQL predicate is `compared` over that.

The law relating them (`numeric_coarsens_key`): where SQL orders two values strictly, the key relation orders them the
same way, because identifying the zeros moves no strict decision (`NumericAdjacent`; Verus `float_bits::numeric_key`
proves it of the binary64 order words). They differ on the zeros only, apart as keys and equal in SQL
(`zeros_sql_equal`). Neither is IEEE equality, which no total order has (`ieee_equality_is_no_order`).
Rust: `rtdb_scalar::scalar_order::floats` over `float_bits::{key, numeric}` (Verus area `scalar_order`,
`numeric_coarsens_key`); `float_order::cmp_f64` and `order::TotalF64` call it.
`RTDB.Query.Binary64` instantiates both on the 64 bits and discharges `NumericAdjacent` there. -/

section Relations

variable {α : Type} (key : α → α → Ordering) (num : α → α)

/-- The key relation of binary64. Rust `scalar_order::floats`. -/
def keyRelation : Extended α → Extended α → Ordering := extended key

/-- The one order SQL reads: the key relation over numeric forms. Rust `order::TotalF64`. -/
def sqlRelation : Extended α → Extended α → Ordering := extended (via num key)

/-- Identifying values through `num` moves no strict decision of `key`. Over binary64 the order words of the two
zeros are adjacent, so this holds (Verus `float_bits::numeric_key`). -/
def NumericAdjacent : Prop := ∀ a b, key (num a) (num b) ≠ .eq → key a b = key (num a) (num b)

/-- The law relating the two: a strict SQL decision is the key relation's. -/
theorem numeric_coarsens_key (adjacent : NumericAdjacent key num) :
    ∀ x y : Extended α, sqlRelation key num x y ≠ .eq → keyRelation key x y = sqlRelation key num x y
  | .finite a, .finite b, strict => adjacent a b strict
  | .finite _, .nan, _ => rfl
  | .finite _, .negInf, _ => rfl
  | .finite _, .posInf, _ => rfl
  | .nan, .finite _, _ => rfl
  | .nan, .nan, _ => rfl
  | .nan, .negInf, _ => rfl
  | .nan, .posInf, _ => rfl
  | .negInf, .finite _, _ => rfl
  | .negInf, .nan, _ => rfl
  | .negInf, .negInf, _ => rfl
  | .negInf, .posInf, _ => rfl
  | .posInf, .finite _, _ => rfl
  | .posInf, .nan, _ => rfl
  | .posInf, .negInf, _ => rfl
  | .posInf, .posInf, _ => rfl

/-- Values with one numeric form, such as the two zeros, are equal in SQL whatever the key relation says. -/
theorem zeros_sql_equal (refl : ∀ a, key a a = .eq) (a b : α) (same : num a = num b) :
    compared (sqlRelation key num) .eq (some (.finite a)) (some (.finite b)) = some true := by
  show some (key (num a) (num b) == .eq) = some true
  have h : key (num a) (num b) = .eq := by rw [same]; exact refl (num b)
  exact congrArg (fun o => some (o == Ordering.eq)) h

end Relations

section Compare

variable {α : Type} (order : α → α → Ordering)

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

/-- `IN` read value by value: each equality joins the truth so far. A reader may therefore take the values page by page
(Rust `mark::compare_page`). -/
theorem fold_within (x : Option α) : ∀ (values : List (Option α)) (mark : Truth),
    values.foldl (fun held v => disj held (compared order .eq x v)) mark = disj mark (within order x values)
  | [], mark => (by decide : ∀ a : Truth, a = disj a (some false)) mark
  | v :: rest, mark => by
    simp only [List.foldl_cons, within]
    rw [fold_within x rest, disj_assoc]

/-- An empty `IN` is false, so a reader starts from false. -/
theorem fold_is_within (x : Option α) (values : List (Option α)) :
    values.foldl (fun held v => disj held (compared order .eq x v)) (some false) = within order x values := by
  rw [fold_within]
  exact (by decide : ∀ a : Truth, disj (some false) a = a) _

/-- A true equality settles `IN`, so a reader may stop there. -/
theorem true_settles (x : Option α) (values : List (Option α)) :
    values.foldl (fun held v => disj held (compared order .eq x v)) (some true) = some true := by
  rw [fold_within]
  exact (by decide : ∀ a : Truth, disj (some true) a = some true) _

/-- `x NOT IN (values)` never admits a row when a value is absent. -/
theorem not_within_absent (x : Option α) (values : List (Option α)) (absent : none ∈ values) :
    admits (neg (within order x values)) = false := by
  have known : within order x values ≠ some false := fun refuted => by
    have := (within_false order x values).mp refuted none absent
    cases x <;> simp [compared] at this
  cases h : within order x values with
  | none => rfl
  | some b => cases b <;> simp_all [neg, admits]

/-- `IN` with an absent left operand: false over the empty list, unknown otherwise. -/
theorem within_absent : ∀ values : List (Option α),
    within order none values = if values.isEmpty then some false else none
  | [] => rfl
  | v :: rest => by
    show disj (compared order .eq none v) (within order none rest) = none
    rw [within_absent rest]
    cases v <;> cases rest <;> rfl

/-- `IN` with a present left operand: true when it equals a value, else unknown when a value is absent, else false. -/
theorem within_present (a : α) : ∀ values : List (Option α),
    within order (some a) values =
      if values.any (fun v => compared order .eq (some a) v == some true) then some true
      else if values.any Option.isNone then none else some false
  | [] => rfl
  | none :: rest => by
    show disj none (within order (some a) rest) =
      if (false || rest.any (fun v => compared order .eq (some a) v == some true)) then some true
      else if (true || rest.any Option.isNone) then none else some false
    rw [within_present a rest]
    cases rest.any (fun v => compared order .eq (some a) v == some true) <;>
      cases rest.any Option.isNone <;> rfl
  | some b :: rest => by
    show disj (some (Comparison.holds .eq (order a b))) (within order (some a) rest) =
      if ((some (Comparison.holds .eq (order a b)) == some true)
          || rest.any (fun v => compared order .eq (some a) v == some true)) then some true
      else if (false || rest.any Option.isNone) then none else some false
    rw [within_present a rest]
    cases Comparison.holds .eq (order a b) <;>
      cases rest.any (fun v => compared order .eq (some a) v == some true) <;>
      cases rest.any Option.isNone <;> rfl

/-- `x IN (v :: rest)` from three bits per row: whether `x` is present, whether it equals a present value,
and whether a value is absent. This is what the word evaluator computes (`truth::within_words`). -/
theorem within_membership (x : Option α) (v : Option α) (rest : List (Option α)) :
    within order x (v :: rest) =
      membership ((v :: rest).any Option.isNone) x.isSome
        ((v :: rest).any (fun w => compared order .eq x w == some true)) := by
  cases x with
  | none =>
    rw [within_absent]
    rfl
  | some a =>
    rw [within_present]
    rfl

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

/-- An ordered index claim for a bound written first, `bound op column`: the range of the mirrored comparison
answers it exactly. Rust: `rtdb_sql_indexes` `extract_ordered_predicate` takes `Comparison::mirrored`
(`mirror_of`, link area `ordered_selection`), and `compared_range` (Verus `ordered_selection`) is `exact` for the
column's family once the claim requires it to equal the bound's. -/
theorem index_scan_exact_mirrored (antisymm : ∀ a b, order b a = (order a b).swap) {Row : Type}
    (op : RangeComparison) (bound : α) (value : Row → Option α) (inRange : Option α → Bool)
    (exact : ∀ v, inRange (some v) = op.mirror.toComparison.holds (order v bound))
    (absent : inRange none = false) (rows : List Row) :
    rows.filter (fun r => inRange (value r)) =
      select (fun r => compared order op.toComparison (some bound) (value r)) rows := by
  rw [index_scan_exact order op.mirror.toComparison bound value inRange exact absent rows]
  unfold select
  congr 1
  funext r
  dsimp only
  rw [RangeComparison.mirror_toComparison, compared_mirror order antisymm]

end Compare

/-! ## The sort order

`ORDER BY`, `MIN`/`MAX` and the predicate order share one order over keys.
Keys of different families order by family rank, and keys of one family by that family's order (`ranked`).
Absent keys sort first or last, and present keys reverse for `DESC` (`sorted`).
Both keep reflexivity and antisymmetry (`ranked_refl`, `ranked_swap`, `sorted_refl`, `sorted_swap`), the premises
of `compared_eq_refl` and `compared_eq_symm`. The predicate order is the ascending one (`sorted_ascending`).
Rust refinement: `rtdb_scalar::key_order` (Verus area `key_order`, link area `key_order`). -/

/-- How two keys order by family rank alone: `none` when they share a family. -/
def byRank (left right : Nat) : Option Ordering :=
  if left < right then some .lt else if right < left then some .gt else none

/-- Where absent keys sort: `none` when both keys are present. -/
def byAbsence (nullsFirst : Bool) : Bool → Bool → Option Ordering
  | true, true => some .eq
  | true, false => some (if nullsFirst then .lt else .gt)
  | false, true => some (if nullsFirst then .gt else .lt)
  | false, false => none

/-- The order of present keys in a direction: reversed for `DESC`. -/
def directed (descending : Bool) (o : Ordering) : Ordering := if descending then o.swap else o

/-- Keys ranked into families: by rank, then by the family's own order. -/
def ranked {β : Type} (rank : β → Nat) (within : β → β → Ordering) (a b : β) : Ordering :=
  match byRank (rank a) (rank b) with
  | some o => o
  | none => within a b

/-- A sort key's order under a direction and a null placement. -/
def sorted {α : Type} (descending nullsFirst : Bool) (order : α → α → Ordering) (x y : Option α) : Ordering :=
  match byAbsence nullsFirst x.isNone y.isNone, x, y with
  | some o, _, _ => o
  | none, some a, some b => directed descending (order a b)
  | none, _, _ => .eq

theorem ranked_refl {β : Type} (rank : β → Nat) (within : β → β → Ordering) (refl : ∀ a, within a a = .eq) (a : β) :
    ranked rank within a a = .eq := by
  simp [ranked, byRank, Nat.lt_irrefl, refl a]

theorem ranked_swap {β : Type} (rank : β → Nat) (within : β → β → Ordering)
    (antisymm : ∀ a b, within b a = (within a b).swap) (a b : β) :
    ranked rank within b a = (ranked rank within a b).swap := by
  rcases Nat.lt_trichotomy (rank a) (rank b) with h | h | h
  · simp [ranked, byRank, h, Nat.lt_asymm h, Ordering.swap]
  · simp [ranked, byRank, h, Nat.lt_irrefl, antisymm a b]
  · simp [ranked, byRank, h, Nat.lt_asymm h, Ordering.swap]

theorem sorted_refl {α : Type} (descending nullsFirst : Bool) (order : α → α → Ordering)
    (refl : ∀ a, order a a = .eq) (x : Option α) : sorted descending nullsFirst order x x = .eq := by
  cases x with
  | none => rfl
  | some a =>
    show directed descending (order a a) = .eq
    rw [refl a]
    cases descending <;> rfl

theorem sorted_swap {α : Type} (descending nullsFirst : Bool) (order : α → α → Ordering)
    (antisymm : ∀ a b, order b a = (order a b).swap) (x y : Option α) :
    sorted descending nullsFirst order y x = (sorted descending nullsFirst order x y).swap := by
  match x, y with
  | none, none => rfl
  | none, some _ => cases nullsFirst <;> rfl
  | some _, none => cases nullsFirst <;> rfl
  | some a, some b =>
    show directed descending (order b a) = (directed descending (order a b)).swap
    rw [antisymm a b]
    cases descending <;> rfl

/-! ### The order within each family

Each family orders its keys by one of three orders, and each is reflexive and antisymmetric, the premises of
`compared_eq_refl` and `compared_eq_symm` and of `ranked_refl` and `ranked_swap`:
- integers of every width, references, days and nanosecond lengths of time by value (`byValue`);
- booleans with false first (`boolOrder`);
- pairs such as an instant's seconds and nanoseconds, and intervals, lexicographically (`Ordering.then`);
- text, keywords, binary values and UUIDs by the byte order, whose Verus contract (`lex::compare`) has the form of
  `contracted_refl` and `contracted_swap`.
Rust refinement: `rtdb_scalar::scalar_order` (Verus area `scalar_order`, link area `scalar_order`). -/

/-- The order a strict order reads: below, above, or tied. -/
def byValue {α : Type} [LT α] [DecidableRel (α := α) (· < ·)] (a b : α) : Ordering :=
  if a < b then .lt else if b < a then .gt else .eq

theorem byValue_refl {α : Type} [LT α] [DecidableRel (α := α) (· < ·)] (irrefl : ∀ a : α, ¬ a < a) (a : α) :
    byValue a a = .eq := by
  simp [byValue, irrefl a]

theorem byValue_swap {α : Type} [LT α] [DecidableRel (α := α) (· < ·)] (asymm : ∀ a b : α, a < b → ¬ b < a)
    (a b : α) : byValue b a = (byValue a b).swap := by
  by_cases ab : a < b
  · simp [byValue, ab, asymm a b ab, Ordering.swap]
  · by_cases ba : b < a
    · simp [byValue, ab, ba, Ordering.swap]
    · simp [byValue, ab, ba, Ordering.swap]

theorem int_refl (a : Int) : byValue a a = .eq := byValue_refl (fun a => Int.lt_irrefl a) a

theorem int_swap (a b : Int) : byValue b a = (byValue a b).swap :=
  byValue_swap (fun _ _ h h' => by omega) a b

/-- Booleans: false before true. -/
def boolOrder (a b : Bool) : Ordering := byValue (if a then (1 : Int) else 0) (if b then 1 else 0)

theorem bool_refl (a : Bool) : boolOrder a a = .eq := int_refl _

theorem bool_swap (a b : Bool) : boolOrder b a = (boolOrder a b).swap := int_swap _ _

theorem then_refl (first second : Ordering) (h₁ : first = .eq) (h₂ : second = .eq) : first.then second = .eq := by
  subst h₁; subst h₂; rfl

/-- A lexicographic pair of antisymmetric orders is antisymmetric. -/
theorem then_swap (first second : Ordering) : first.swap.then second.swap = (first.then second).swap := by
  cases first <;> cases second <;> rfl

/-- An order given by a contract over a relation `before` is reflexive and antisymmetric: `.lt` exactly when
`before a b`, `.gt` exactly when `before b a`, `.eq` exactly when the values are equal. This is the contract of the
byte order (`lex::compare`, carried by `lex_native::compare`) with `before` its lexicographic `lex::before`. -/
theorem contracted_refl {α : Type} (order : α → α → Ordering) (eq : ∀ a b, order a b = .eq ↔ a = b) (a : α) :
    order a a = .eq :=
  (eq a a).mpr rfl

theorem contracted_swap {α : Type} (order : α → α → Ordering) (before : α → α → Prop)
    (lt : ∀ a b, order a b = .lt ↔ before a b) (gt : ∀ a b, order a b = .gt ↔ before b a)
    (eq : ∀ a b, order a b = .eq ↔ a = b) (a b : α) : order b a = (order a b).swap := by
  cases h : order a b with
  | lt => exact (gt b a).mpr ((lt a b).mp h)
  | gt => exact (lt b a).mpr ((gt a b).mp h)
  | eq => exact (eq b a).mpr ((eq a b).mp h).symm

/-- Over keys ranked into families, `=` is `<=` and `>=` for every family: no family has an equality of its own
(Rust `OrderKey::sql_eq` decides by `OrderKey::cmp`). -/
theorem key_equality_is_order {β : Type} (rank : β → Nat) (within : β → β → Ordering) (x y : Option β) :
    compared (ranked rank within) .eq x y =
      conj (compared (ranked rank within) .le x y) (compared (ranked rank within) .ge x y) :=
  compared_eq_le_ge (ranked rank within) x y

/-- The order of a predicate's present operands is the ascending one. -/
theorem sorted_ascending {α : Type} (nullsFirst : Bool) (order : α → α → Ordering) (a b : α) :
    sorted false nullsFirst order (some a) (some b) = order a b := rfl

/-! ### Decimals

A decimal is `coefficient * 10^-scale`. Two decimals order as their coefficients do once both are written at the
larger scale (`decimalOrder`), so a spelling with more trailing zeros orders as the same value
(`decimalOrder_rescale`), it is the order of the values (`decimalOrder_value`, `decimalOrder_eq_iff`), while the
unscaled coefficients would misorder (`coefficients_misorder`) and a double key ties distinct values
(`grid_key_ties`). Rust refinement:
`rtdb_scalar::decimal_order::decimals` (Verus area `decimal_order`, link area `decimal_order`), called by
`order.rs` `compare_decimals`. -/

/-- The order of `left * 10^-leftScale` and `right * 10^-rightScale`. -/
def decimalOrder (left leftScale right rightScale : Int) : Ordering :=
  if rightScale ≤ leftScale then byValue left (right * 10 ^ (leftScale - rightScale).toNat)
  else byValue (left * 10 ^ (rightScale - leftScale).toNat) right

/-- A positive factor on both sides leaves the order. -/
theorem byValue_mul_pos (a b c : Int) (positive : 0 < c) : byValue (a * c) (b * c) = byValue a b := by
  unfold byValue
  simp only [Int.mul_lt_mul_right positive]

theorem decimalOrder_same (left right scale : Int) : decimalOrder left scale right scale = byValue left right := by
  simp [decimalOrder]

/-- Trailing zeros never move a decimal: `left * 10^k` at scale `leftScale + k` is the same value. -/
theorem decimalOrder_rescale (left leftScale right rightScale : Int) (k : Nat) :
    decimalOrder (left * 10 ^ k) (leftScale + k) right rightScale = decimalOrder left leftScale right rightScale := by
  have ten : ∀ n : Nat, (0 : Int) < 10 ^ n := fun _ => Int.pow_pos (by decide)
  unfold decimalOrder
  by_cases h : rightScale ≤ leftScale
  · have h' : rightScale ≤ leftScale + k := by omega
    rw [ite_eq_left h', ite_eq_left h]
    have split : (10 : Int) ^ (leftScale + k - rightScale).toNat = 10 ^ (leftScale - rightScale).toNat * 10 ^ k := by
      rw [← Int.pow_add]
      congr 1
      omega
    rw [split, ← Int.mul_assoc, byValue_mul_pos _ _ _ (ten k)]
  · rw [ite_eq_right h]
    by_cases h' : rightScale ≤ leftScale + k
    · rw [ite_eq_left h']
      have split : (10 : Int) ^ k =
          10 ^ (rightScale - leftScale).toNat * 10 ^ (leftScale + k - rightScale).toNat := by
        rw [← Int.pow_add]
        congr 1
        omega
      rw [split, ← Int.mul_assoc, byValue_mul_pos _ _ _ (ten _)]
    · rw [ite_eq_right h']
      have split : (10 : Int) ^ (rightScale - leftScale).toNat =
          10 ^ k * 10 ^ (rightScale - (leftScale + k)).toNat := by
        rw [← Int.pow_add]
        congr 1
        omega
      rw [split, Int.mul_assoc]

/-- Shifting both scales by the same amount leaves the order: a common power of ten scales both values. -/
theorem decimalOrder_shift (left leftScale right rightScale d : Int) :
    decimalOrder left (leftScale + d) right (rightScale + d) = decimalOrder left leftScale right rightScale := by
  unfold decimalOrder
  have e1 : leftScale + d - (rightScale + d) = leftScale - rightScale := by omega
  have e2 : rightScale + d - (leftScale + d) = rightScale - leftScale := by omega
  rw [e1, e2]
  by_cases h : rightScale ≤ leftScale
  · rw [ite_eq_left (show rightScale + d ≤ leftScale + d by omega), ite_eq_left h]
  · rw [ite_eq_right (show ¬ rightScale + d ≤ leftScale + d by omega), ite_eq_right h]

/-- The sort order of decimals is their value order: `left / 10^leftScale` against `right / 10^rightScale` is
`left * 10^rightScale` against `right * 10^leftScale` (both denominators are positive). Negative scales reduce to
these by `decimalOrder_shift`. SQL `ORDER BY` sorts a decimal by itself (`sql_order_key` adds no key), compared by
`OrderKey::cmp` through `compare_decimals`. -/
theorem decimalOrder_value (left right : Int) (leftScale rightScale : Nat) :
    decimalOrder left leftScale right rightScale = byValue (left * 10 ^ rightScale) (right * 10 ^ leftScale) := by
  have ten : ∀ n : Nat, (0 : Int) < 10 ^ n := fun _ => Int.pow_pos (by decide)
  unfold decimalOrder
  by_cases h : (rightScale : Int) ≤ leftScale
  · rw [ite_eq_left h]
    have split : (10 : Int) ^ leftScale = 10 ^ ((leftScale : Int) - rightScale).toNat * 10 ^ rightScale := by
      rw [← Int.pow_add]
      congr 1
      omega
    rw [split, ← Int.mul_assoc, byValue_mul_pos _ _ _ (ten rightScale)]
  · rw [ite_eq_right h]
    have split : (10 : Int) ^ rightScale = 10 ^ ((rightScale : Int) - leftScale).toNat * 10 ^ leftScale := by
      rw [← Int.pow_add]
      congr 1
      omega
    rw [split, ← Int.mul_assoc, byValue_mul_pos _ _ _ (ten leftScale)]

theorem byValue_eq_iff (a b : Int) : byValue a b = .eq ↔ a = b := by
  unfold byValue
  by_cases ab : a < b
  · simp [ab] <;> omega
  · by_cases ba : b < a
    · simp [ab, ba] <;> omega
    · simp [ab, ba] <;> omega

/-- Two decimals tie exactly when they are the same value. -/
theorem decimalOrder_eq_iff (left right : Int) (leftScale rightScale : Nat) :
    decimalOrder left leftScale right rightScale = .eq ↔ left * 10 ^ rightScale = right * 10 ^ leftScale := by
  rw [decimalOrder_value, byValue_eq_iff]

/-- Lower bound for a double sort key. Between `2^53` and `2^54` binary64 holds exactly the even integers, so a key
that is exact on that grid, monotone and lands on it (the F64 cast the SQL binder used to apply to decimal sort keys)
ties `2^53 + 1` with a neighbour, while `decimalOrder` separates both pairs. -/
theorem grid_key_ties (key : Int → Int)
    (exact : key 9007199254740992 = 9007199254740992 ∧ key 9007199254740994 = 9007199254740994)
    (monotone : key 9007199254740992 ≤ key 9007199254740993 ∧ key 9007199254740993 ≤ key 9007199254740994)
    (onGrid : key 9007199254740993 % 2 = 0) :
    (key 9007199254740992 = key 9007199254740993 ∨ key 9007199254740993 = key 9007199254740994) ∧
      decimalOrder 9007199254740992 0 9007199254740993 0 = .lt ∧
      decimalOrder 9007199254740993 0 9007199254740994 0 = .lt :=
  ⟨by omega, by decide, by decide⟩

/-- Control: unscaled, the coefficients misorder. `1.0` (coefficient 10, scale 1) lies below `2`, yet `10 > 2`. -/
theorem coefficients_misorder : decimalOrder 10 1 2 0 = .lt ∧ byValue (10 : Int) 2 = .gt := by
  decide

/-! ### XTDB's byte comparator

`compare` over text, keywords, UUIDs and binary values answers a number whose sign is the byte order: the first
nonzero difference of big-endian two-byte words, then of a last byte both operands have, then of the lengths
(`chunkDifference`). Its sign is the lexicographic byte order (`chunkDifference_sign`), and reading each word low byte
first would misorder (`little_endian_misorders`). Rust refinement: `rtdb_scalar::byte_difference::difference` (Verus
area `byte_difference`, link area `byte_difference`). -/

/-- Lexicographic byte order: a proper prefix comes first, otherwise the first differing byte decides. -/
def bytesBefore : List UInt8 → List UInt8 → Prop
  | [], right => right ≠ []
  | _ :: _, [] => False
  | first :: left, second :: right => first.toNat < second.toNat ∨ (first = second ∧ bytesBefore left right)

/-- The big-endian word of two bytes. -/
def chunkWord (high low : UInt8) : Int := (high.toNat : Int) * 256 + low.toNat

/-- XTDB's comparison number of two byte strings. -/
def chunkDifference : List UInt8 → List UInt8 → Int
  | a₀ :: a₁ :: left, b₀ :: b₁ :: right =>
    if chunkWord a₀ a₁ ≠ chunkWord b₀ b₁ then chunkWord a₀ a₁ - chunkWord b₀ b₁ else chunkDifference left right
  | a :: left, b :: right => if a ≠ b then (a.toNat : Int) - b.toNat else (left.length : Int) - right.length
  | left, right => (left.length : Int) - right.length

/-- The comparator's sign is the byte order: negative exactly when the left string comes first, zero exactly when
the strings are equal, positive exactly when the right one comes first. -/
theorem chunkDifference_sign : ∀ left right : List UInt8,
    (chunkDifference left right < 0 ↔ bytesBefore left right) ∧
      (chunkDifference left right = 0 ↔ left = right) ∧
      (0 < chunkDifference left right ↔ bytesBefore right left)
  | a₀ :: a₁ :: left, b₀ :: b₁ :: right => by
    obtain ⟨below, equal, above⟩ := chunkDifference_sign left right
    have h₀ : a₀.toNat < 256 := UInt8.toNat_lt a₀
    have h₁ : a₁.toNat < 256 := UInt8.toNat_lt a₁
    have h₂ : b₀.toNat < 256 := UInt8.toNat_lt b₀
    have h₃ : b₁.toNat < 256 := UInt8.toNat_lt b₁
    by_cases same : chunkWord a₀ a₁ = chunkWord b₀ b₁ <;>
      simp only [chunkDifference, same, ne_eq, not_true_eq_false, not_false_eq_true, ite_true, ite_false,
        bytesBefore, List.cons.injEq, ← UInt8.toNat_inj, ← below, ← equal, ← above] <;>
      simp only [chunkWord] at same ⊢ <;>
      omega
  | [a], [b] => by
    by_cases same : a.toNat = b.toNat <;>
      simp [chunkDifference, bytesBefore, ← UInt8.toNat_inj, same] <;> omega
  | [a], b₀ :: b₁ :: right => by
    by_cases same : a.toNat = b₀.toNat <;>
      simp [chunkDifference, bytesBefore, ← UInt8.toNat_inj, same] <;> omega
  | a₀ :: a₁ :: left, [b] => by
    by_cases same : a₀.toNat = b.toNat <;>
      simp [chunkDifference, bytesBefore, ← UInt8.toNat_inj, same] <;> omega
  | [], right => by
    cases right <;> simp [chunkDifference, bytesBefore] <;> omega
  | _ :: _, [] => by
    simp [chunkDifference, bytesBefore] <;> omega

/-- Control: read low byte first, the words misorder. `[0, 1]` comes before `[1, 0]`, yet its little-endian word
(`chunkWord 1 0`, 256) lies above theirs (`chunkWord 0 1`, 1). -/
theorem little_endian_misorders : bytesBefore [0, 1] [1, 0] ∧ chunkWord 0 1 < chunkWord 1 0 := by
  constructor
  · simp only [bytesBefore]
    first | done | exact Or.inl (by decide)
  · decide

/-! ### Decimals of any size

A coefficient beyond `i128` is compared through its numeral: an optional `-` (byte 45), then ASCII digits, most
significant first (`numeralValue`, `numeralText`). Rescaling a coefficient is padding its digits with zeros
(`numeralValue_append_zeros`), so the big-integer path compares the places of the leading digits, then the padded
digits lexicographically, and never builds a power of ten. Its contract is `decimalOrder` of the numerals' values, so
it is the value order too (`numeralOrder_value`), while comparing the unpadded digits would misorder
(`unpadded_digits_misorder`). Rust refinement: `rtdb_scalar::decimal_order::numerals` (Verus area `decimal_order`,
link area `decimal_order`: `link_numeral_value`, `link_text_value`), called by `order.rs` `compare_bigint_decimals`
over `num-bigint`'s radix-10 text (trusted to be a numeral writing the integer). -/

/-- The value of ASCII decimal digits, most significant first. -/
def numeralValue : List UInt8 → Int
  | [] => 0
  | digit :: rest => ((digit.toNat : Int) - 48) * 10 ^ rest.length + numeralValue rest

/-- The integer a numeral writes: digits, negated after a leading `-` (byte 45). -/
def numeralText : List UInt8 → Int
  | [] => 0
  | first :: rest => if first = 45 then - numeralValue rest else numeralValue (first :: rest)

theorem numeralValue_zeros : ∀ count : Nat, numeralValue (List.replicate count 48) = 0
  | 0 => rfl
  | count + 1 => by
    rw [List.replicate_succ, numeralValue, numeralValue_zeros count]
    have zero : ((48 : UInt8).toNat : Int) - 48 = 0 := by decide
    rw [zero, Int.zero_mul, Int.add_zero]

/-- Appending zero digits multiplies a numeral's value by a power of ten: rescaling is padding. -/
theorem numeralValue_append_zeros (digits : List UInt8) (count : Nat) :
    numeralValue (digits ++ List.replicate count 48) = numeralValue digits * 10 ^ count := by
  induction digits with
  | nil => rw [List.nil_append, numeralValue_zeros, numeralValue, Int.zero_mul]
  | cons digit rest ih =>
    rw [List.cons_append, numeralValue, numeralValue, ih, List.length_append, List.length_replicate, Int.pow_add,
      Int.add_mul, Int.mul_assoc]

/-- The big-integer path decides the value order: its contract is `decimalOrder` of the numerals' values, which
`decimalOrder_value` makes the order of `left / 10^leftScale` and `right / 10^rightScale`. -/
theorem numeralOrder_value (left right : List UInt8) (leftScale rightScale : Nat) :
    decimalOrder (numeralText left) leftScale (numeralText right) rightScale =
      byValue (numeralText left * 10 ^ rightScale) (numeralText right * 10 ^ leftScale) :=
  decimalOrder_value _ _ _ _

/-- Control: unpadded, digits misorder. `"9"` lies below `"10"`, yet it comes after it byte by byte. -/
theorem unpadded_digits_misorder :
    decimalOrder (numeralText [57]) 0 (numeralText [49, 48]) 0 = .lt ∧ bytesBefore [49, 48] [57] := by
  constructor
  · decide
  · simp only [bytesBefore]
    first | done | exact Or.inl (by decide)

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
    cases admits (p l) <;> simp [cross]

/-- A conjunct on the left operand moves below an inner join. -/
theorem select_pushes_into_join (p : L → Truth) (on : L × R → Truth) (left : List L) (right : List R) :
    select (fun lr => conj (p lr.1) (on lr)) (cross left right) = join on (select p left) right := by
  rw [select_conj, select_cross]
  rfl

end Join

/-! ### Constants that follow from equations

`a = b AND b = 5` lets a scan of `a` filter by `a = 5`. Rust `equal_columns::classes` finds the columns, and
`optimize::equality_constants` writes the filters. -/

/-- Rust `equal_columns::relabel`: the class `source` becomes part of the class `target`. -/
def relabel (label source target : Int) : Int := if label = source then target else label

/-- Two columns that the equations join. -/
inductive Joined (equations : List (Nat × Nat)) : Nat → Nat → Prop where
  | equation {a b : Nat} : (a, b) ∈ equations → Joined equations a b
  | refl (a : Nat) : Joined equations a a
  | symm {a b : Nat} : Joined equations a b → Joined equations b a
  | trans {a b c : Nat} : Joined equations a b → Joined equations b c → Joined equations a c

/-- A merge along an equation puts together only columns that the equations join. -/
theorem relabel_joined (equations : List (Nat × Nat)) (labels : Nat → Int)
    (sound : ∀ i j, labels i = labels j → Joined equations i j) (a b : Nat) (given : (a, b) ∈ equations) (i j : Nat)
    (same : relabel (labels i) (labels b) (labels a) = relabel (labels j) (labels b) (labels a)) :
    Joined equations i j := by
  unfold relabel at same
  by_cases hi : labels i = labels b <;> by_cases hj : labels j = labels b
  · exact sound i j (hi.trans hj.symm)
  · simp only [hi, hj, ↓reduceIte] at same
    exact (sound i b hi).trans ((Joined.equation given).symm.trans (sound a j same))
  · simp only [hi, hj, ↓reduceIte] at same
    exact (sound i a same).trans ((Joined.equation given).trans (sound j b hj).symm)
  · simp only [hi, hj, ↓reduceIte] at same
    exact sound i j same

section Constants

variable {α : Type} (order : α → α → Ordering)

/-- An equality with a constant passes along an equation that holds. -/
private theorem equation_carries (antisymm : ∀ a b, order b a = (order a b).swap)
    (trans_eq : ∀ a b c, order a b = .eq → order b c = .eq → order a c = .eq) {x y : Option α} (c : α)
    (holds : compared order .eq x y = some true) (known : compared order .eq x (some c) = some true) :
    compared order .eq y (some c) = some true := by
  cases x with
  | none => simp [compared] at known
  | some a =>
    cases y with
    | none => simp [compared] at holds
    | some b =>
      have back : order b a = .eq := by rw [antisymm a b, compared_eq_true order holds]; rfl
      show some (Comparison.holds .eq (order b c)) = some true
      rw [trans_eq b a c back (compared_eq_true order known)]
      rfl

/-- A reflexive path through the classes says nothing about a nullable cell. -/
def impliesEquality (sameColumn sameClass : Bool) : Prop :=
  sameClass = true ∧ sameColumn = false

private theorem joined_or_identical (antisymm : ∀ a b, order b a = (order a b).swap)
    (trans_eq : ∀ a b c, order a b = .eq → order b c = .eq → order a c = .eq)
    (equations : List (Nat × Nat)) (row : Nat → Option α)
    (hold : ∀ e ∈ equations, compared order .eq (row e.1) (row e.2) = some true)
    {a b : Nat} (joined : Joined equations a b) :
    a = b ∨ compared order .eq (row a) (row b) = some true := by
  induction joined with
  | equation given => exact .inr (hold _ given)
  | refl => exact .inl rfl
  | symm _ ih =>
    rcases ih with same | equal
    · exact .inl same.symm
    · exact .inr ((compared_eq_symm order antisymm _ _).trans equal)
  | @trans a b c _ _ ab bc =>
    rcases ab with rfl | first
    · exact bc
    rcases bc with rfl | second
    · exact .inr first
    right
    have back : compared order .eq (row b) (row a) = some true :=
      (compared_eq_symm order antisymm _ _).trans first
    cases last : row c with
    | none =>
      rw [last] at second
      cases middle : row b <;> simp [middle, compared] at second
    | some value =>
      rw [last] at second
      exact equation_carries order antisymm trans_eq value back second

/-- Every comparison eliminated by the class test is true on rows satisfying the input equations. -/
theorem implied_equality_holds (antisymm : ∀ a b, order b a = (order a b).swap)
    (trans_eq : ∀ a b c, order a b = .eq → order b c = .eq → order a c = .eq)
    (equations : List (Nat × Nat)) (row : Nat → Option α)
    (hold : ∀ e ∈ equations, compared order .eq (row e.1) (row e.2) = some true)
    (a b : Nat) (sameClass : Bool) (sound : sameClass = true → Joined equations a b)
    (chosen : impliesEquality (decide (a = b)) sameClass) :
    compared order .eq (row a) (row b) = some true := by
  rcases chosen with ⟨shared, distinct⟩
  rcases joined_or_identical order antisymm trans_eq equations row hold (sound shared) with same | equal
  · simp [same] at distinct
  · exact equal

/-- In a row where the equations hold, joined columns equal the same constants. The equality may tie values that
differ: `-0.0` with `0.0`, `1.0` with `1.00`. -/
theorem joined_constants (antisymm : ∀ a b, order b a = (order a b).swap)
    (trans_eq : ∀ a b c, order a b = .eq → order b c = .eq → order a c = .eq)
    (equations : List (Nat × Nat)) (row : Nat → Option α)
    (hold : ∀ e ∈ equations, compared order .eq (row e.1) (row e.2) = some true) (c : α) {a b : Nat}
    (joined : Joined equations a b) :
    compared order .eq (row a) (some c) = some true ↔ compared order .eq (row b) (some c) = some true := by
  induction joined with
  | @equation a b given =>
    have forth := hold _ given
    have back : compared order .eq (row b) (row a) = some true := by
      rw [compared_eq_symm order antisymm]; exact forth
    exact ⟨equation_carries order antisymm trans_eq c forth, equation_carries order antisymm trans_eq c back⟩
  | refl => exact Iff.rfl
  | symm _ ih => exact ih.symm
  | trans _ _ first second => exact first.trans second

/-- The derived filter changes no row of a selection that has the equations and the constant. -/
theorem a_derived_constant_changes_no_row (antisymm : ∀ a b, order b a = (order a b).swap)
    (trans_eq : ∀ a b c, order a b = .eq → order b c = .eq → order a c = .eq)
    (equations : List (Nat × Nat)) (c : α) {a b : Nat} (joined : Joined equations a b) (p : (Nat → Option α) → Truth)
    (hold : ∀ row, admits (p row) = true → ∀ e ∈ equations, compared order .eq (row e.1) (row e.2) = some true)
    (known : ∀ row, admits (p row) = true → compared order .eq (row a) (some c) = some true)
    (rows : List (Nat → Option α)) :
    select (fun row => conj (p row) (compared order .eq (row b) (some c))) rows = select p rows := by
  unfold select
  apply List.filter_congr
  intro row _
  show admits (conj (p row) (compared order .eq (row b) (some c))) = admits (p row)
  rw [admits_conj]
  cases passes : admits (p row) with
  | false => rfl
  | true =>
    have held := (joined_constants order antisymm trans_eq equations row (hold row passes) c joined).mp (known row passes)
    simp [held, admits]

end Constants

/-- An equality that ties neighbours, as an integer compared with a rounded `DOUBLE` does past 2^53. -/
private def loose (a b : Nat) : Ordering := if a + 1 < b then .lt else if b + 1 < a then .gt else .eq

/-- Lower bound: under an equality that is not transitive, a derived constant loses a row. -/
theorem a_loose_equality_loses_a_row :
    compared loose .eq (some 1) (some 2) = some true ∧ compared loose .eq (some 1) (some 0) = some true ∧
      compared loose .eq (some 2) (some 0) = some false := by decide

#print axioms relabel_joined
#print axioms joined_constants
#print axioms a_derived_constant_changes_no_row
#print axioms a_loose_equality_loses_a_row

end RTDB.Query.Relational
