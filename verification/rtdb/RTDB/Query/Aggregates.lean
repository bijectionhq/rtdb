import RTDB.Query.Arithmetic

/-!
# Aggregates and window functions

The aggregates RTDB executes, over a bag of nullable inputs (a list, `none` is NULL), and the window functions it
executes over a sorted partition (spec `sql.allium`, Aggregates, Window functions, Equality and order).

* Every aggregate reads only the present inputs (`present`); `COUNT(*)` alone counts NULLs.
* `SUM` of integers is the exact sum of the present inputs and NULL when none is present (`sum_none_iff`). It
  depends neither on row order (`sum_perm`) nor on how the inputs are split into batches, groups or spill runs
  (`sum_append`, partial sums `combine`). An INTEGER or BIGINT `SUM` narrows the exact sum once, so its overflow
  refusal depends on the final sum alone (`sumNarrowed_perm`, `sumNarrowed_empty`), as `reduction::linear_value` does
  over `exact_sum::LinearSum`. The two rules are Rust's (`measured`, `fits`; `sum_total::integer_total`/`narrow`,
  link area `sum_total`): `SUM` is `measured` over the present count and exact total (`sum_measured`).
  `AVG` is the exact sum over the present count, NULL over none (`average_none_iff`, `average_perm`). Over durations
  it truncates toward zero (`averageQuotient`, Rust `division::quotient`) and lies within its inputs' bounds
  (`averageQuotient_between`), so narrowing it refuses nothing the inputs did not.
* The variance numerator `n * squares - total * total` (`spread`) is the sum of squared differences of the inputs,
  one value at a time (`spread_cons`), so it is never negative (`spread_nonneg`) and depends on the bag only
  (`spread_perm`). Rust `variance_double` computes it from the two exact sums and rounds the quotient once.
* `MIN` and `MAX` fold one rule (`replaces`, Rust `extremum::replaces`, link area `extremum`): the first value is taken,
  and a later one only when it is strictly below (MIN) or above (MAX) the candidate. The answer is NULL exactly when
  no input is present (`extremum_none_iff`), is one of the inputs (`extremum_mem`), and is at or below every input for
  MIN (`extremum_least`), at or above it for MAX (`extremum_greatest`), under any order that is antisymmetric and
  transitive, the one order of values included. A tie keeps the earlier value. Of the two zeros -0.0 is the smaller: Rust reads
  floats by `scalar_order::floats` in MIN and MAX and adds `extremum::by_zero` in GREATEST and LEAST.
* `GREATEST` and `LEAST` are the same fold over a row's arguments (`scalarExtremum`, Rust `eval_extremum`): a NULL
  argument is skipped, so the answer is MAX's or MIN's over the arguments (`scalarExtremum_eq`), NULL exactly when
  every argument is NULL (`scalarExtremum_none_iff`). `Controls.nullBeside_breaks_presence`: the rule that answered
  NULL beside any NULL argument breaks that law.
* `EVERY` and `ANY` fold one step (`junction`, Rust `junction::joins`, link area `junction`) over the present
  booleans: NULL exactly when none is present (`junctionFold_none_iff`), else their conjunction (`every_all`) or
  disjunction (`any_any`), independent of row order (`junctionFold_perm`). A non-boolean, non-null input is refused
  wherever it appears (`reduceTyped_refuses_iff`), never counted (`Controls.firstOnly_breaks_refusal`: the rule that
  refused only a first non-boolean answers `ANY` true over false and a later non-boolean).
* A `DISTINCT` aggregate reads the present inputs with SQL-equal values put together (`distinct`), so it counts no
  more than its plain form (`countDistinct_le_count`) and every value it reads is an input (`mem_distinct`).
* `ROW_NUMBER`, `LEAD` and `LAG` read a partition `[lower, upper)` of the sorted input (`rowNumber`, `leadTarget`,
  `lagTarget`, decided by `leadReads`/`lagReads`, Rust `window_target::lead`/`lag`, link area `window_target`, called
  by `window.rs` per row and for whole spans). A target stays within its partition (`leadTarget_within`,
  `lagTarget_within`) and `LAG` undoes `LEAD` (`lag_undoes_lead`). A `LEAD` past the signed 64-bit range is refused
  (`leadRefused`, `leadRefused_mono`), and a run of rows reads as one span exactly when its ends do (`runReads_iff`).
* `PERCENTILE_DISC` and `PERCENTILE_CONT` read rows of the sorted group fixed by the exact fraction
  (`discreteRanks`, `continuousRanks`, Rust `percentile::discrete`/`continuous`, link area `percentile`): the rank
  exists (`discreteRank_ranks`, `continuous_ranks`), is unique (`discreteRanks_unique`, `continuousRanks_unique`)
  and lies within the rows (`discreteRank_within`, `continuousHigh_within`). `Controls.floored_discrete_misses` and
  `Controls.flat_continuous_misses` show the floored rank and a high row equal to the low one break the contracts.
-/

namespace RTDB.Query.Aggregates

/-! ### Complete group pages -/

/-- A consolidated signed change must leave a representable multiplicity. -/
def countFits (prior delta : Int) : Prop :=
  -prior ≤ delta ∧ delta ≤ 9223372036854775807 - prior

theorem a_count_can_be_reversed (prior delta : Int)
    (held : 0 ≤ prior ∧ prior ≤ 9223372036854775807) (fits : countFits prior delta) :
    0 ≤ prior + delta ∧ prior + delta ≤ 9223372036854775807 ∧
      countFits (prior + delta) (-delta) := by
  unfold countFits at *
  omega

inductive GroupIssue where
  | unknownTerm
  | arity

def groupIssue (known shared : Bool) : Option GroupIssue :=
  if known then (if shared then none else some .arity) else some .unknownTerm

theorem group_admission (known shared : Bool) :
    groupIssue known shared = none ↔ known = true ∧ shared = true := by
  cases known <;> cases shared <;> simp [groupIssue]

theorem bad_term_precedes_width (shared : Bool) : groupIssue false shared = some .unknownTerm := by
  rfl

def groupCharge (bytes : Option Nat) : Nat := bytes.getD 18446744073709551615

theorem a_smaller_budget_needs_a_size (bytes : Option Nat) (budget : Nat)
    (small : budget < 18446744073709551615) :
    groupCharge bytes ≤ budget ↔ ∃ n, bytes = some n ∧ n ≤ budget := by
  cases bytes <;> simp [groupCharge, Nat.not_le_of_lt small]

inductive GroupResumption where
  | forbidden
  | recompute

def groupPaged (pending : Bool) : Bool := !pending

def groupResumption (paged : Bool) : GroupResumption :=
  if paged then .recompute else .forbidden

theorem pending_blocks_group_pages (pending : Bool) :
    groupResumption (groupPaged pending) = .forbidden ↔ pending = true := by
  cases pending <;> simp [groupResumption, groupPaged]

section Bags

variable {α : Type}

/-- The present (non-null) inputs, in input order. -/
def present (xs : List (Option α)) : List α := xs.filterMap id

theorem present_append (xs ys : List (Option α)) : present (xs ++ ys) = present xs ++ present ys := by
  simp only [present, List.filterMap_append]

theorem present_length_le (xs : List (Option α)) : (present xs).length ≤ xs.length := by
  induction xs with
  | nil => exact Nat.le_refl 0
  | cons x xs ih =>
    cases x with
    | none =>
      show (present xs).length ≤ xs.length + 1
      omega
    | some a =>
      show (present xs).length + 1 ≤ xs.length + 1
      omega

theorem present_perm {xs ys : List (Option α)} (h : xs.Perm ys) : (present xs).Perm (present ys) := by
  induction h with
  | nil => exact List.Perm.nil
  | cons x _ ih =>
    cases x with
    | none => exact ih
    | some a => exact ih.cons a
  | swap x y l =>
    cases x <;> cases y <;> first | exact List.Perm.refl _ | exact List.Perm.swap _ _ _
  | trans _ _ ih1 ih2 => exact ih1.trans ih2

/-- `COUNT(*)`. -/
def countStar (xs : List (Option α)) : Nat := xs.length

/-- `COUNT(x)`: the present inputs. -/
def count (xs : List (Option α)) : Nat := (present xs).length

theorem count_le_countStar (xs : List (Option α)) : count xs ≤ countStar xs := present_length_le xs

/-- Rust `row_need::presence_serves`: a scan gives only the presence of a column that is counted and not read. -/
def presenceServes (counted valued : Bool) : Bool := counted && !valued

/-- A count is the same whatever stands for each present value. -/
theorem count_reads_presence {β : Type} (shown : α → β) (xs : List (Option α)) :
    count (xs.map (Option.map shown)) = count xs := by
  induction xs with
  | nil => rfl
  | cons x xs ih =>
    cases x with
    | none => exact ih
    | some a => exact congrArg Nat.succ ih

def countsPresence (isCount distinct : Bool) : Bool := isCount && !distinct

/-- A requested copy preserves its source identity through a projection. -/
def presenceSource (requested : Bool) (direct : Option α) : Option α :=
  if requested then direct else none

def countSource (isCount distinct : Bool) (direct : Option α) : Option α :=
  presenceSource (countsPresence isCount distinct) direct

/-- A count can request presence through a projection exactly for the direct source it names. -/
theorem projected_count_source [DecidableEq α] (isCount distinct : Bool)
    (argument direct : Option α) (projected column : α) :
    presenceSource (decide (countSource isCount distinct argument = some projected)) direct = some column ↔
      argument = some projected ∧ isCount = true ∧ distinct = false ∧ direct = some column := by
  by_cases h : argument = some projected <;> cases isCount <;> cases distinct <;>
    simp [presenceSource, countSource, countsPresence, h]

def storedPayload (declared internal metadata : Bool) : Bool :=
  declared && !(internal || metadata)

def scanPresence (requested predicate declared internal metadata : Bool) : Bool :=
  presenceServes requested predicate && storedPayload declared internal metadata

theorem scan_presence_iff (requested predicate declared internal metadata : Bool) :
    scanPresence requested predicate declared internal metadata = true ↔
      requested = true ∧ predicate = false ∧ storedPayload declared internal metadata = true := by
  simp [scanPresence, presenceServes, and_assoc]

/-- Lowering a stored column preserves COUNT and leaves no consumer of its original values. -/
theorem lowered_count (xs : List (Option α)) (isCount distinct valued declared internal metadata : Bool)
    (needed : presenceServes (countsPresence isCount distinct) valued = true)
    (stored : storedPayload declared internal metadata = true) :
    isCount = true ∧ distinct = false ∧ valued = false ∧ declared = true ∧
      internal = false ∧ metadata = false ∧ count (xs.map (Option.map fun _ => true)) = count xs := by
  simp only [presenceServes, countsPresence, Bool.and_eq_true, Bool.not_eq_true'] at needed
  simp only [storedPayload, Bool.and_eq_true, Bool.not_eq_true', Bool.or_eq_false_iff] at stored
  exact ⟨needed.1.1, needed.1.2, needed.2, stored.1, stored.2.1, stored.2.2, count_reads_presence (fun _ => true) xs⟩

/-- A scan honors the demand only if neither the reader nor its own predicates use the payload. -/
theorem scanned_count (xs : List (Option α)) (isCount distinct valued predicate declared internal metadata : Bool)
    (accepted : scanPresence (presenceServes (countsPresence isCount distinct) valued)
      predicate declared internal metadata = true) :
    predicate = false ∧ isCount = true ∧ distinct = false ∧ valued = false ∧ declared = true ∧
      internal = false ∧ metadata = false ∧ count (xs.map (Option.map fun _ => true)) = count xs := by
  obtain ⟨needed, unread, stored⟩ := (scan_presence_iff _ _ _ _ _).mp accepted
  exact ⟨unread, lowered_count xs isCount distinct valued declared internal metadata needed stored⟩

#print axioms scanned_count
#print axioms projected_count_source

theorem count_perm {xs ys : List (Option α)} (h : xs.Perm ys) : count xs = count ys :=
  (present_perm h).length_eq

end Bags

/-! ### SUM and AVG over integers -/

/-- The exact sum of integers. -/
def total : List Int → Int
  | [] => 0
  | x :: xs => x + total xs

theorem total_append (xs ys : List Int) : total (xs ++ ys) = total xs + total ys := by
  induction xs with
  | nil => simp [total]
  | cons x xs ih =>
    show x + total (xs ++ ys) = x + total xs + total ys
    rw [ih]
    omega

theorem total_perm {xs ys : List Int} (h : xs.Perm ys) : total xs = total ys := by
  induction h with
  | nil => rfl
  | cons x _ ih =>
    show x + total _ = x + total _
    rw [ih]
  | swap x y l =>
    show y + (x + total l) = x + (y + total l)
    omega
  | trans _ _ ih1 ih2 => exact ih1.trans ih2

theorem total_of_length_zero {l : List Int} (h : l.length = 0) : total l = 0 := by
  cases l with
  | nil => rfl
  | cons x xs => simp at h

/-- `SUM(x)` of integers: the exact sum of the present inputs, NULL when none is present. -/
def sum (xs : List (Option Int)) : Option Int :=
  if (present xs).length = 0 then none else some (total (present xs))

/-- An integer measure's value from its net contributor count and exact sum: NULL with no contributor. Rust
`sum_total::measured`, the rule of `sum_total::integer_total` that `exact_sum::LinearSum::total` and the vectorized
SUM apply. -/
def measured (contributors s : Int) : Option Int := if contributors = 0 then none else some s

/-- `SUM` is `measured` over the count and the exact total of the present inputs. -/
theorem sum_measured (xs : List (Option Int)) : sum xs = measured (count xs) (total (present xs)) := by
  unfold sum measured count
  by_cases e : (present xs).length = 0 <;> simp [e]

/-- An exact sum fits the result range `[low, high]`. Rust `sum_total::fits`, the rule of `sum_total::narrow`. -/
def fits (s low high : Int) : Bool := decide (low ≤ s ∧ s ≤ high)

theorem sum_none_iff (xs : List (Option Int)) : sum xs = none ↔ count xs = 0 := by
  unfold sum count
  by_cases e : (present xs).length = 0
  · rw [ite_eq_left e]
    exact ⟨fun _ => e, fun _ => rfl⟩
  · rw [ite_eq_right e]
    exact ⟨(fun h => nomatch h), fun h => absurd h e⟩

theorem sum_perm {xs ys : List (Option Int)} (h : xs.Perm ys) : sum xs = sum ys := by
  have p := present_perm h
  unfold sum
  rw [p.length_eq, total_perm p]

/-- Two partial sums of disjoint inputs, as batches, groups and spill runs merge them. -/
def combine : Option Int → Option Int → Option Int
  | none, b => b
  | some a, none => some a
  | some a, some b => some (a + b)

/-- Splitting the inputs changes no sum. -/
theorem sum_append (xs ys : List (Option Int)) : sum (xs ++ ys) = combine (sum xs) (sum ys) := by
  unfold sum
  rw [present_append, List.length_append, total_append]
  by_cases ex : (present xs).length = 0 <;> by_cases ey : (present ys).length = 0
  · have e : (present xs).length + (present ys).length = 0 := by omega
    rw [ite_eq_left e, ite_eq_left ex, ite_eq_left ey] <;> rfl
  · have e : ¬ (present xs).length + (present ys).length = 0 := by omega
    rw [ite_eq_right e, ite_eq_left ex, ite_eq_right ey, total_of_length_zero ex, Int.zero_add] <;> rfl
  · have e : ¬ (present xs).length + (present ys).length = 0 := by omega
    rw [ite_eq_right e, ite_eq_right ex, ite_eq_left ey, total_of_length_zero ey, Int.add_zero] <;> rfl
  · have e : ¬ (present xs).length + (present ys).length = 0 := by omega
    rw [ite_eq_right e, ite_eq_right ex, ite_eq_right ey] <;> rfl

/-- An INTEGER or BIGINT `SUM` narrows its exact sum once to `[low, high]`; `.error` is the overflow refusal. -/
def sumNarrowed (low high : Int) (xs : List (Option Int)) : Except Unit (Option Int) :=
  match sum xs with
  | none => .ok none
  | some s => if fits s low high then .ok (some s) else .error ()

/-- The refusal and the answer depend on the final exact sum only, never on row order. -/
theorem sumNarrowed_perm (low high : Int) {xs ys : List (Option Int)} (h : xs.Perm ys) :
    sumNarrowed low high xs = sumNarrowed low high ys := by
  unfold sumNarrowed
  rw [sum_perm h]

/-- A group with no present input answers NULL and refuses nothing. -/
theorem sumNarrowed_empty (low high : Int) {xs : List (Option Int)} (h : count xs = 0) :
    sumNarrowed low high xs = .ok none := by
  have s : sum xs = none := (sum_none_iff xs).mpr h
  unfold sumNarrowed
  rw [s] <;> rfl

/-- `AVG(x)`: the exact sum over the count of present inputs, NULL when none is present. The engine rounds the sum
once and divides. -/
def average (xs : List (Option Int)) : Option (Int × Nat) :=
  if count xs = 0 then none else some (total (present xs), count xs)

theorem average_none_iff (xs : List (Option Int)) : average xs = none ↔ count xs = 0 := by
  unfold average
  by_cases e : count xs = 0
  · rw [ite_eq_left e]
    exact ⟨fun _ => e, fun _ => rfl⟩
  · rw [ite_eq_right e]
    exact ⟨(fun h => nomatch h), fun h => absurd h e⟩

theorem average_perm {xs ys : List (Option Int)} (h : xs.Perm ys) : average xs = average ys := by
  unfold average
  rw [count_perm h, total_perm (present_perm h)]

/-- The inputs' bounds bound their exact total: `n` values in `[low, high]` total within `[n * low, n * high]`. -/
theorem total_between (low high : Int) : ∀ xs : List Int, (∀ x ∈ xs, low ≤ x ∧ x ≤ high) →
    (xs.length : Int) * low ≤ total xs ∧ total xs ≤ (xs.length : Int) * high
  | [], _ => by simp [total]
  | x :: xs, h => by
    have ih := total_between low high xs (fun y m => h y (by simp [m]))
    have hx := h x (by simp)
    have e : ((xs.length + 1 : Nat) : Int) = (xs.length : Int) + 1 := by omega
    show ((xs.length + 1 : Nat) : Int) * low ≤ x + total xs ∧ x + total xs ≤ ((xs.length + 1 : Nat) : Int) * high
    rw [e, Int.add_mul, Int.add_mul, Int.one_mul, Int.one_mul]
    omega

/-- `AVG` of integers counted in one unit (durations): the exact sum over the count of present inputs, truncated
toward zero, NULL when none is present. Rust `reduction::ScalarAccumulator::finish` through `division::quotient`. -/
def averageQuotient (xs : List (Option Int)) : Option Int :=
  if count xs = 0 then none else some (Arithmetic.quotient (total (present xs)) (count xs))

/-- A truncated `AVG` lies within the bounds of its present inputs, so narrowing it to their width never refuses. -/
theorem averageQuotient_between (low high : Int) (xs : List (Option Int)) {q : Int}
    (h : ∀ x ∈ present xs, low ≤ x ∧ x ≤ high) (m : averageQuotient xs = some q) : low ≤ q ∧ q ≤ high := by
  unfold averageQuotient at m
  by_cases e : count xs = 0
  · rw [ite_eq_left e] at m
    exact nomatch m
  · rw [ite_eq_right e] at m
    cases m
    have pos : (0 : Int) < (count xs : Int) := by omega
    have b : (count xs : Int) * low ≤ total (present xs) ∧ total (present xs) ≤ (count xs : Int) * high :=
      total_between low high (present xs) h
    exact Arithmetic.quotient_between _ _ low high pos b.1 b.2

/-! ### Variance -/

/-- The exact sum of squares. -/
def squares : List Int → Int
  | [] => 0
  | x :: xs => x * x + squares xs

theorem squares_perm {xs ys : List Int} (h : xs.Perm ys) : squares xs = squares ys := by
  induction h with
  | nil => rfl
  | cons x _ ih =>
    show x * x + squares _ = x * x + squares _
    rw [ih]
  | swap x y l =>
    show y * y + (x * x + squares l) = x * x + (y * y + squares l)
    omega
  | trans _ _ ih1 ih2 => exact ih1.trans ih2

/-- `n · Σx² − (Σx)²`: `n²` times the population variance of `n` values, `n · (n − 1)` times the sample variance. -/
def spread (xs : List Int) : Int := (xs.length : Int) * squares xs - total xs * total xs

/-- The squared deviations from `c`: `Σ (x − c)²`. -/
def deviations (c : Int) : List Int → Int
  | [] => 0
  | x :: xs => (x - c) * (x - c) + deviations c xs

theorem square_nonneg (d : Int) : 0 ≤ d * d := by
  by_cases h : 0 ≤ d
  · exact Int.mul_nonneg h h
  · have n := Int.mul_nonneg (a := -d) (b := -d) (by omega) (by omega)
    rw [Int.neg_mul_neg] at n
    exact n

theorem deviations_nonneg (c : Int) : ∀ xs : List Int, 0 ≤ deviations c xs
  | [] => by simp [deviations]
  | x :: xs => Int.add_nonneg (square_nonneg (x - c)) (deviations_nonneg c xs)

theorem deviations_expand (c : Int) : ∀ xs : List Int,
    deviations c xs = squares xs - 2 * c * total xs + (xs.length : Int) * (c * c)
  | [] => by simp [deviations, squares, total]
  | x :: xs => by
    have ih := deviations_expand c xs
    have e : ((xs.length + 1 : Nat) : Int) = (xs.length : Int) + 1 := by omega
    show (x - c) * (x - c) + deviations c xs =
      (x * x + squares xs) - 2 * c * (x + total xs) + ((xs.length + 1 : Nat) : Int) * (c * c)
    rw [ih, e]
    grind

/-- One more value adds its squared deviations from every earlier value: the Lagrange identity, one value at a time. -/
theorem spread_cons (x : Int) (xs : List Int) : spread (x :: xs) = spread xs + deviations x xs := by
  rw [deviations_expand]
  have e : ((xs.length + 1 : Nat) : Int) = (xs.length : Int) + 1 := by omega
  show ((xs.length + 1 : Nat) : Int) * (x * x + squares xs) - (x + total xs) * (x + total xs) =
    ((xs.length : Int) * squares xs - total xs * total xs) +
      (squares xs - 2 * x * total xs + (xs.length : Int) * (x * x))
  rw [e]
  grind

/-- The variance numerator is never negative, so a variance is at least zero and a standard deviation exists. Rust
`ScalarAccumulator::variance_double` answers zero where an underflowing square leaves the exact numerator below zero. -/
theorem spread_nonneg : ∀ xs : List Int, 0 ≤ spread xs
  | [] => by simp [spread, squares, total]
  | x :: xs => by
    rw [spread_cons]
    exact Int.add_nonneg (spread_nonneg xs) (deviations_nonneg x xs)

/-- The variance numerator depends on the bag of inputs only. -/
theorem spread_perm {xs ys : List Int} (h : xs.Perm ys) : spread xs = spread ys := by
  unfold spread
  rw [h.length_eq, squares_perm h, total_perm h]

/-- Inputs that count units of `k` total `k` times as much. -/
theorem total_scaled (k : Int) : ∀ xs : List Int, total (xs.map (k * ·)) = k * total xs
  | [] => by simp [total]
  | x :: xs => by
    show k * x + total (xs.map (k * ·)) = k * (x + total xs)
    rw [total_scaled k xs, Int.mul_add]

theorem squares_scaled (k : Int) : ∀ xs : List Int, squares (xs.map (k * ·)) = k * k * squares xs
  | [] => by simp [squares]
  | x :: xs => by
    show (k * x) * (k * x) + squares (xs.map (k * ·)) = k * k * (x * x + squares xs)
    rw [squares_scaled k xs]
    grind

/-- A finite double is an integer times a power of two, so the numerator over doubles is the numerator over integers
times the square of their common unit. Rust `variance_places::places` shifts by it. -/
theorem spread_scaled (k : Int) (xs : List Int) : spread (xs.map (k * ·)) = k * k * spread xs := by
  unfold spread
  rw [List.length_map, squares_scaled, total_scaled]
  grind

/-! ### MIN and MAX -/

/-- Whether MIN (`minimum`) or MAX replaces its candidate, given the new value's order against it (`none`: no
candidate yet). Rust `extremum::replaces`. -/
def replaces (order : Option Ordering) (minimum : Bool) : Bool :=
  match order with
  | none => true
  | some o => if minimum then o == .lt else o == .gt

section Extremum

variable {α : Type} (order : α → α → Ordering)

/-- One step of MIN or MAX. -/
def step (minimum : Bool) (candidate : Option α) (v : α) : Option α :=
  if replaces (candidate.map (order v)) minimum then some v else candidate

/-- `MIN(x)` (`minimum`) or `MAX(x)`: the fold of `step` over the present inputs. -/
def extremum (minimum : Bool) (xs : List (Option α)) : Option α :=
  (present xs).foldl (step order minimum) none

theorem step_none (minimum : Bool) (v : α) : step order minimum none v = some v := by
  have taken : replaces (Option.map (order v) none) minimum = true := rfl
  unfold step
  rw [ite_eq_left taken]

theorem step_cases (minimum : Bool) (c : Option α) (v : α) :
    step order minimum c v = some v ∨ step order minimum c v = c := by
  unfold step
  by_cases w : replaces (c.map (order v)) minimum = true
  · exact Or.inl (ite_eq_left w)
  · exact Or.inr (ite_eq_right w)

theorem fold_from_some (minimum : Bool) :
    ∀ (l : List α) (c : α), ∃ r, l.foldl (step order minimum) (some c) = some r := by
  intro l
  induction l with
  | nil => intro c; exact ⟨c, rfl⟩
  | cons v l ih =>
    intro c
    rw [List.foldl_cons]
    rcases step_cases order minimum (some c) v with s | s
    · rw [s]; exact ih v
    · rw [s]; exact ih c

theorem fold_mem (minimum : Bool) :
    ∀ (l : List α) (c : Option α) (r : α), l.foldl (step order minimum) c = some r → c = some r ∨ r ∈ l := by
  intro l
  induction l with
  | nil => intro c r h; exact Or.inl h
  | cons v l ih =>
    intro c r h
    rw [List.foldl_cons] at h
    rcases ih _ _ h with e | m
    · rcases step_cases order minimum c v with s | s
      · rw [s] at e
        right
        rw [Option.some.inj e]
        exact List.mem_cons_self ..
      · rw [s] at e
        exact Or.inl e
    · exact Or.inr (List.mem_cons_of_mem v m)

/-- NULL exactly when no input is present. -/
theorem extremum_none_iff (minimum : Bool) (xs : List (Option α)) :
    extremum order minimum xs = none ↔ (present xs).length = 0 := by
  unfold extremum
  cases hp : present xs with
  | nil => simp
  | cons v l =>
    rw [List.foldl_cons, step_none]
    obtain ⟨r, hr⟩ := fold_from_some order minimum l v
    rw [hr]
    simp

/-- The answer is one of the inputs. -/
theorem extremum_mem (minimum : Bool) (xs : List (Option α)) (r : α)
    (h : extremum order minimum xs = some r) : r ∈ present xs := by
  unfold extremum at h
  rcases fold_mem order minimum (present xs) none r h with e | m
  · exact nomatch e
  · exact m

theorem not_gt_refl (antisymm : ∀ a b, order b a = (order a b).swap) (a : α) : order a a ≠ .gt := by
  intro g
  have s := antisymm a a
  rw [g] at s
  exact absurd s (by decide)

/-- A MIN fold keeps a candidate at or below its start and every value it read. -/
theorem fold_least (antisymm : ∀ a b, order b a = (order a b).swap)
    (trans : ∀ a b c, order a b ≠ .gt → order b c ≠ .gt → order a c ≠ .gt) :
    ∀ (l : List α) (c r : α), l.foldl (step order true) (some c) = some r →
      order r c ≠ .gt ∧ ∀ v ∈ l, order r v ≠ .gt := by
  intro l
  induction l with
  | nil =>
    intro c r h
    have e : c = r := Option.some.inj h
    subst e
    exact ⟨not_gt_refl order antisymm c, fun v m => by simp at m⟩
  | cons v l ih =>
    intro c r h
    rw [List.foldl_cons] at h
    by_cases w : replaces (some (order v c)) true = true
    · have s : step order true (some c) v = some v := by
        unfold step
        exact ite_eq_left w
      rw [s] at h
      obtain ⟨rv, rl⟩ := ih v r h
      have lt : order v c = .lt := by
        cases o : order v c with
        | lt => rfl
        | eq => simp [replaces, o] at w
        | gt => simp [replaces, o] at w
      have vc : order v c ≠ .gt := by
        rw [lt]
        decide
      refine ⟨trans r v c rv vc, ?_⟩
      intro u m
      rcases List.mem_cons.mp m with e | m
      · rw [e]; exact rv
      · exact rl u m
    · have s : step order true (some c) v = some c := by
        unfold step
        exact ite_eq_right w
      rw [s] at h
      obtain ⟨rc, rl⟩ := ih c r h
      have cv : order c v ≠ .gt := by
        rw [antisymm v c]
        cases o : order v c with
        | lt => exact absurd (show replaces (some (order v c)) true = true by simp [replaces, o]) w
        | eq => decide
        | gt => decide
      refine ⟨rc, ?_⟩
      intro u m
      rcases List.mem_cons.mp m with e | m
      · rw [e]; exact trans r c v rc cv
      · exact rl u m

/-- `MIN` is at or below every present input, under an antisymmetric, transitive order. -/
theorem extremum_least (antisymm : ∀ a b, order b a = (order a b).swap)
    (trans : ∀ a b c, order a b ≠ .gt → order b c ≠ .gt → order a c ≠ .gt)
    (xs : List (Option α)) (r : α) (h : extremum order true xs = some r) :
    ∀ v ∈ present xs, order r v ≠ .gt := by
  unfold extremum at h
  cases hp : present xs with
  | nil =>
    rw [hp] at h
    simp at h
  | cons v l =>
    rw [hp, List.foldl_cons, step_none] at h
    obtain ⟨rv, rl⟩ := fold_least order antisymm trans l v r h
    intro u m
    rcases List.mem_cons.mp m with e | m
    · rw [e]; exact rv
    · exact rl u m

/-- `MAX` under an order is `MIN` under the reversed order. -/
theorem step_max_is_min_flip (antisymm : ∀ a b, order b a = (order a b).swap) :
    step order false = step (fun a b => order b a) true := by
  funext c v
  have e : replaces (c.map (order v)) false = replaces (c.map (fun x => order x v)) true := by
    cases c with
    | none => rfl
    | some c =>
      show replaces (some (order v c)) false = replaces (some (order c v)) true
      rw [antisymm v c]
      cases order v c <;> rfl
  unfold step
  rw [e]

theorem extremum_max_is_flipped_min (antisymm : ∀ a b, order b a = (order a b).swap) (xs : List (Option α)) :
    extremum order false xs = extremum (fun a b => order b a) true xs := by
  unfold extremum
  rw [step_max_is_min_flip order antisymm]

/-- `MAX` is at or above every present input. -/
theorem extremum_greatest (antisymm : ∀ a b, order b a = (order a b).swap)
    (trans : ∀ a b c, order a b ≠ .gt → order b c ≠ .gt → order a c ≠ .gt)
    (xs : List (Option α)) (r : α) (h : extremum order false xs = some r) :
    ∀ v ∈ present xs, order v r ≠ .gt := by
  rw [extremum_max_is_flipped_min order antisymm] at h
  exact extremum_least (fun a b => order b a) (fun a b => antisymm b a) (fun a b c ab bc => trans c b a bc ab)
    xs r h

/-! #### GREATEST and LEAST -/

/-- One argument of `GREATEST` (`minimum = false`) or `LEAST`: a NULL argument leaves the candidate, a present one
takes MAX's or MIN's step. -/
def scalarStep (minimum : Bool) (candidate : Option α) : Option α → Option α
  | none => candidate
  | some v => step order minimum candidate v

/-- `GREATEST(args)` or `LEAST(args)`: the arguments read in order (Rust `eval_extremum`). -/
def scalarExtremum (minimum : Bool) (args : List (Option α)) : Option α :=
  args.foldl (scalarStep order minimum) none

theorem scalarFold_present (minimum : Bool) :
    ∀ (args : List (Option α)) (c : Option α),
      args.foldl (scalarStep order minimum) c = (present args).foldl (step order minimum) c := by
  intro args
  induction args with
  | nil => intro c; rfl
  | cons x args ih =>
    intro c
    cases x with
    | none => exact ih c
    | some v => exact ih (step order minimum c v)

/-- `GREATEST` and `LEAST` are `MAX` and `MIN` over the present arguments. -/
theorem scalarExtremum_eq (minimum : Bool) (args : List (Option α)) :
    scalarExtremum order minimum args = extremum order minimum args :=
  scalarFold_present order minimum args none

/-- NULL exactly when every argument is NULL. -/
theorem scalarExtremum_none_iff (minimum : Bool) (args : List (Option α)) :
    scalarExtremum order minimum args = none ↔ ∀ x ∈ args, x = none := by
  rw [scalarExtremum_eq, extremum_none_iff, List.length_eq_zero_iff]
  exact List.filterMap_eq_nil_iff

/-- The answer is a present argument. -/
theorem scalarExtremum_mem (minimum : Bool) (args : List (Option α)) (r : α)
    (h : scalarExtremum order minimum args = some r) : some r ∈ args := by
  rw [scalarExtremum_eq] at h
  obtain ⟨x, mx, e⟩ := List.mem_filterMap.mp (extremum_mem order minimum args r h)
  have e' : x = some r := e
  rw [← e']
  exact mx

/-- `LEAST` is at or below every present argument. -/
theorem scalarExtremum_least (antisymm : ∀ a b, order b a = (order a b).swap)
    (trans : ∀ a b c, order a b ≠ .gt → order b c ≠ .gt → order a c ≠ .gt)
    (args : List (Option α)) (r : α) (h : scalarExtremum order true args = some r) :
    ∀ v, some v ∈ args → order r v ≠ .gt := by
  rw [scalarExtremum_eq] at h
  intro v m
  exact extremum_least order antisymm trans args r h v (List.mem_filterMap.mpr ⟨some v, m, rfl⟩)

/-- `GREATEST` is at or above every present argument. -/
theorem scalarExtremum_greatest (antisymm : ∀ a b, order b a = (order a b).swap)
    (trans : ∀ a b c, order a b ≠ .gt → order b c ≠ .gt → order a c ≠ .gt)
    (args : List (Option α)) (r : α) (h : scalarExtremum order false args = some r) :
    ∀ v, some v ∈ args → order v r ≠ .gt := by
  rw [scalarExtremum_eq] at h
  intro v m
  exact extremum_greatest order antisymm trans args r h v (List.mem_filterMap.mpr ⟨some v, m, rfl⟩)

end Extremum

namespace Controls

/-- The rule `GREATEST` replaced: NULL beside any NULL argument. -/
def nullBeside (args : List (Option Nat)) : Option Nat :=
  if args.contains none then none else scalarExtremum compare false args

/-- It answers NULL beside a present argument, so it breaks `scalarExtremum_none_iff`, which therefore constrains
the rule. -/
theorem nullBeside_breaks_presence :
    ¬ ∀ args : List (Option Nat), nullBeside args = none ↔ ∀ x ∈ args, x = none := by
  intro law
  have all := (law [none, some 1]).mp (by decide)
  exact nomatch all (some 1) (by simp)

end Controls

/-! ### EVERY and ANY -/

/-- One step of `EVERY` (`every`) or `ANY` over a boolean, given the reduction so far (`none` before the first).
Rust `junction::joins`. -/
def junction (every : Bool) (previous : Option Bool) (value : Bool) : Bool :=
  match previous with
  | none => value
  | some p => if every then p && value else p || value

/-- The accumulator step. -/
def junctionStep (every : Bool) (previous : Option Bool) (value : Bool) : Option Bool :=
  some (junction every previous value)

/-- `EVERY(x)` (`every`) or `ANY(x)` over booleans: the fold of `junction` over the present inputs. -/
def junctionFold (every : Bool) (xs : List (Option Bool)) : Option Bool :=
  (present xs).foldl (junctionStep every) none

theorem fold_every : ∀ (l : List Bool) (c : Bool),
    l.foldl (junctionStep true) (some c) = some (c && l.all id)
  | [], c => by simp
  | v :: l, c => by
    have s : junctionStep true (some c) v = some (c && v) := by simp [junctionStep, junction]
    rw [List.foldl_cons, s, fold_every l (c && v)]
    simp [List.all_cons, Bool.and_assoc]

theorem fold_any : ∀ (l : List Bool) (c : Bool),
    l.foldl (junctionStep false) (some c) = some (c || l.any id)
  | [], c => by simp
  | v :: l, c => by
    have s : junctionStep false (some c) v = some (c || v) := by simp [junctionStep, junction]
    rw [List.foldl_cons, s, fold_any l (c || v)]
    simp [List.any_cons, Bool.or_assoc]

/-- NULL exactly when no input is present. -/
theorem junctionFold_none_iff (every : Bool) (xs : List (Option Bool)) :
    junctionFold every xs = none ↔ count xs = 0 := by
  unfold junctionFold count
  cases hp : present xs with
  | nil => simp
  | cons v l =>
    have first : junctionStep every none v = some v := rfl
    rw [List.foldl_cons, first]
    cases every
    · rw [fold_any]; simp
    · rw [fold_every]; simp

/-- `EVERY` over some present input is their conjunction. -/
theorem every_all (xs : List (Option Bool)) (some_present : count xs ≠ 0) :
    junctionFold true xs = some ((present xs).all id) := by
  unfold count at some_present
  unfold junctionFold
  cases hp : present xs with
  | nil => rw [hp] at some_present; exact (some_present rfl).elim
  | cons v l =>
    have first : junctionStep true none v = some v := rfl
    rw [List.foldl_cons, first, fold_every]
    simp [List.all_cons]

/-- `ANY` over some present input is their disjunction. -/
theorem any_any (xs : List (Option Bool)) (some_present : count xs ≠ 0) :
    junctionFold false xs = some ((present xs).any id) := by
  unfold count at some_present
  unfold junctionFold
  cases hp : present xs with
  | nil => rw [hp] at some_present; exact (some_present rfl).elim
  | cons v l =>
    have first : junctionStep false none v = some v := rfl
    rw [List.foldl_cons, first, fold_any]
    simp [List.any_cons]

theorem all_perm {l m : List Bool} (p : l.Perm m) : l.all id = m.all id := by
  apply Bool.eq_iff_iff.mpr
  simp only [List.all_eq_true]
  exact ⟨fun h x hx => h x (p.mem_iff.mpr hx), fun h x hx => h x (p.mem_iff.mp hx)⟩

theorem any_perm {l m : List Bool} (p : l.Perm m) : l.any id = m.any id := by
  apply Bool.eq_iff_iff.mpr
  simp only [List.any_eq_true]
  exact ⟨fun ⟨x, hx, t⟩ => ⟨x, p.mem_iff.mp hx, t⟩, fun ⟨x, hx, t⟩ => ⟨x, p.mem_iff.mpr hx, t⟩⟩

/-- Row order, batching and grouping change no `EVERY` or `ANY`. -/
theorem junctionFold_perm (every : Bool) {xs ys : List (Option Bool)} (h : xs.Perm ys) :
    junctionFold every xs = junctionFold every ys := by
  have c := count_perm h
  by_cases e : count xs = 0
  · rw [(junctionFold_none_iff every xs).mpr e, (junctionFold_none_iff every ys).mpr (c ▸ e)]
  · have e' : count ys ≠ 0 := c ▸ e
    have p := present_perm h
    cases every
    · rw [any_any xs e, any_any ys e', any_perm p]
    · rw [every_all xs e, every_all ys e', all_perm p]

/-- An input of `EVERY` or `ANY` as an executor meets it: a boolean, or a value of another type. -/
inductive Cell where
  | bool (b : Bool)
  | other

def Cell.boolean : Cell → Option Bool
  | .bool b => some b
  | .other => none

/-- `EVERY` or `ANY` over typed inputs: refused (`.error`) when some present input is not a boolean, else the fold of
the booleans. -/
def reduceTyped (every : Bool) (xs : List (Option Cell)) : Except Unit (Option Bool) :=
  if (present xs).all (fun c => c.boolean.isSome) then .ok (junctionFold every (xs.map (·.bind Cell.boolean)))
  else .error ()

/-- The refusal is exactly a non-boolean present input, wherever it appears: no such input is ever counted. -/
theorem reduceTyped_refuses_iff (every : Bool) (xs : List (Option Cell)) :
    reduceTyped every xs = .error () ↔ ∃ c ∈ present xs, c = Cell.other := by
  unfold reduceTyped
  by_cases a : (present xs).all (fun c => c.boolean.isSome) = true
  · rw [ite_eq_left a]
    refine ⟨(fun h => by cases h), ?_⟩
    rintro ⟨c, m, rfl⟩
    have t := List.all_eq_true.mp a Cell.other m
    simp [Cell.boolean] at t
  · rw [ite_eq_right a]
    refine ⟨fun _ => ?_, fun _ => rfl⟩
    apply Classical.byContradiction
    intro none_other
    apply a
    apply List.all_eq_true.mpr
    intro c m
    cases c with
    | bool b => rfl
    | other => exact (none_other ⟨Cell.other, m, rfl⟩).elim

theorem booleans_admitted : ∀ ys : List (Option Bool),
    (present (ys.map (·.map Cell.bool))).all (fun c => c.boolean.isSome) = true
  | [] => rfl
  | none :: ys => booleans_admitted ys
  | some b :: ys => by
    show (Cell.bool b :: present (ys.map (·.map Cell.bool))).all (fun c => c.boolean.isSome) = true
    rw [List.all_cons, booleans_admitted ys]
    rfl

theorem booleans_recovered : ∀ ys : List (Option Bool),
    (ys.map (·.map Cell.bool)).map (·.bind Cell.boolean) = ys
  | [] => rfl
  | none :: ys => by
    simp only [List.map_cons]
    rw [booleans_recovered ys]
    rfl
  | some b :: ys => by
    simp only [List.map_cons]
    rw [booleans_recovered ys]
    rfl

/-- Inputs that are booleans and NULLs are answered by the three-valued fold. -/
theorem reduceTyped_booleans (every : Bool) (ys : List (Option Bool)) :
    reduceTyped every (ys.map (·.map Cell.bool)) = .ok (junctionFold every ys) := by
  unfold reduceTyped
  rw [ite_eq_left (booleans_admitted ys), booleans_recovered ys]

namespace Controls

/-- The executor rule this replaced: the first present input refused when not a boolean, a later one counted as
true. -/
def firstOnly (every : Bool) (xs : List (Option Cell)) : Except Unit (Option Bool) :=
  (present xs).foldl (fun acc c => match acc, c with
    | .error e, _ => .error e
    | .ok none, .bool b => .ok (some b)
    | .ok none, .other => .error ()
    | .ok (some p), .bool b => .ok (some (junction every (some p) b))
    | .ok (some p), .other => .ok (some (junction every (some p) true))) (.ok none)

/-- It answers `ANY` true over a false boolean and a later non-boolean. -/
theorem firstOnly_counts_true : firstOnly false [some (Cell.bool false), some Cell.other] = .ok (some true) := rfl

/-- So it breaks the refusal law, which therefore constrains the rule. -/
theorem firstOnly_breaks_refusal :
    ¬ ∀ xs, firstOnly false xs = .error () ↔ ∃ c ∈ present xs, c = Cell.other := by
  intro law
  have m : Cell.other ∈ present [some (Cell.bool false), some Cell.other] := by
    show Cell.other ∈ [Cell.bool false, Cell.other]
    simp
  have refused := (law [some (Cell.bool false), some Cell.other]).mpr ⟨Cell.other, m, rfl⟩
  rw [firstOnly_counts_true] at refused
  cases refused

end Controls

/-! ### DISTINCT aggregates -/

section Distinct

variable {α : Type} (eq : α → α → Bool)

/-- The values with SQL-equal ones put together: one representative of each class. -/
def dedup : List α → List α
  | [] => []
  | x :: xs => if (dedup xs).any (eq x) then dedup xs else x :: dedup xs

/-- The present inputs a `DISTINCT` aggregate reads. -/
def distinct (xs : List (Option α)) : List α := dedup eq (present xs)

/-- `COUNT(DISTINCT x)`. -/
def countDistinct (xs : List (Option α)) : Nat := (distinct eq xs).length

theorem dedup_length_le : ∀ l : List α, (dedup eq l).length ≤ l.length
  | [] => Nat.le_refl 0
  | x :: xs => by
    have ih := dedup_length_le xs
    show (if (dedup eq xs).any (eq x) then dedup eq xs else x :: dedup eq xs).length ≤ xs.length + 1
    by_cases w : (dedup eq xs).any (eq x) = true
    · rw [ite_eq_left w]
      omega
    · rw [ite_eq_right w]
      show (dedup eq xs).length + 1 ≤ xs.length + 1
      omega

theorem mem_dedup : ∀ (l : List α) (v : α), v ∈ dedup eq l → v ∈ l
  | [], _, m => by simp [dedup] at m
  | x :: xs, v, m => by
    have m : v ∈ (if (dedup eq xs).any (eq x) then dedup eq xs else x :: dedup eq xs) := m
    by_cases w : (dedup eq xs).any (eq x) = true
    · rw [ite_eq_left w] at m
      exact List.mem_cons_of_mem x (mem_dedup xs v m)
    · rw [ite_eq_right w] at m
      rcases List.mem_cons.mp m with e | m
      · rw [e]; exact List.mem_cons_self ..
      · exact List.mem_cons_of_mem x (mem_dedup xs v m)

theorem countDistinct_le_count (xs : List (Option α)) : countDistinct eq xs ≤ count xs :=
  dedup_length_le eq (present xs)

theorem mem_distinct (xs : List (Option α)) (v : α) (m : v ∈ distinct eq xs) : v ∈ present xs :=
  mem_dedup eq (present xs) v m

end Distinct

/-! ### Window functions over a sorted partition `[lower, upper)` -/

/-- `LEAD` reads a row of the partition: the row `offset` places after `index` lies before `upper`. Rust
`window_target::lead_reads`, the decision of `window_target::lead`. -/
def leadReads (upper index offset : Nat) : Bool := decide (index + offset < upper)

/-- `LAG` reads a row of the partition: the row `offset` places before `index` lies at or after `lower`. Rust
`window_target::lag_reads`, the decision of `window_target::lag`. -/
def lagReads (lower index offset : Nat) : Bool := decide (lower + offset ≤ index)

/-- `ROW_NUMBER()` of the row at `index`. -/
def rowNumber (lower index : Nat) : Nat := index - lower + 1

/-- The row `LEAD(x, offset)` reads, if it lies in the partition. -/
def leadTarget (upper index offset : Nat) : Option Nat :=
  if index + offset < upper then some (index + offset) else none

/-- The row `LAG(x, offset)` reads, if it lies in the partition. -/
def lagTarget (lower index offset : Nat) : Option Nat :=
  if lower + offset ≤ index then some (index - offset) else none

theorem rowNumber_counts (lower index : Nat) (within : lower ≤ index) : rowNumber lower index - 1 = index - lower := by
  unfold rowNumber
  omega

theorem leadTarget_within (lower upper index offset t : Nat) (start : lower ≤ index)
    (h : leadTarget upper index offset = some t) : lower ≤ t ∧ t < upper ∧ t = index + offset := by
  unfold leadTarget at h
  by_cases c : index + offset < upper
  · rw [ite_eq_left c] at h
    have e : index + offset = t := Option.some.inj h
    omega
  · rw [ite_eq_right c] at h
    exact nomatch h

theorem lagTarget_within (lower upper index offset t : Nat) (stop : index < upper)
    (h : lagTarget lower index offset = some t) : lower ≤ t ∧ t < upper ∧ t + offset = index := by
  unfold lagTarget at h
  by_cases c : lower + offset ≤ index
  · rw [ite_eq_left c] at h
    have e : index - offset = t := Option.some.inj h
    omega
  · rw [ite_eq_right c] at h
    exact nomatch h

/-- `LEAD` reads exactly when its decision holds, and then the row `offset` places after. -/
theorem leadTarget_reads (upper index offset : Nat) :
    leadTarget upper index offset = if leadReads upper index offset then some (index + offset) else none := by
  unfold leadTarget leadReads
  by_cases c : index + offset < upper <;> simp [c]

/-- `LAG` reads exactly when its decision holds, and then the row `offset` places before. -/
theorem lagTarget_reads (lower index offset : Nat) :
    lagTarget lower index offset = if lagReads lower index offset then some (index - offset) else none := by
  unfold lagTarget lagReads
  by_cases c : lower + offset ≤ index <;> simp [c]

/-- `LAG` by the same offset undoes `LEAD`. -/
theorem lag_undoes_lead (lower upper index offset t : Nat) (start : lower ≤ index)
    (h : leadTarget upper index offset = some t) : lagTarget lower t offset = some index := by
  obtain ⟨_, _, e⟩ := leadTarget_within lower upper index offset t start h
  unfold lagTarget
  have c : lower + offset ≤ t := by omega
  rw [ite_eq_left c]
  congr 1
  omega

/-- A `LEAD` whose target position passes the signed 64-bit range is refused, not read as NULL. Rust
`window_target::lead_refused`, the decision of `window_target::lead_refuses`. -/
def leadRefused (index offset : Nat) : Bool := decide (9223372036854775808 ≤ index + offset)

/-- The SQL binder accepts a written offset exactly when it fits a signed row position. -/
def offsetFits (offset : Nat) : Bool := decide (offset < 9223372036854775808)

/-- Every rejected offset overflows at every row.
An accepted offset can still overflow later in the partition. -/
theorem offsetFits_iff_safe_row (offset : Nat) :
    offsetFits offset = true ↔ ∃ index : Nat, leadRefused index offset = false := by
  simp only [offsetFits, leadRefused, decide_eq_true_eq, decide_eq_false_iff_not]
  constructor
  · intro h
    exact ⟨0, by omega⟩
  · rintro ⟨index, h⟩
    omega

theorem Controls.last_offset_crosses_on_second_row :
    offsetFits 9223372036854775807 = true ∧
    leadRefused 1 9223372036854775807 = true ∧
    offsetFits 9223372036854775808 = false := by decide

/-- Refusal grows with the row: a row after a refused one is refused too. -/
theorem leadRefused_mono (index later offset : Nat) (h : index ≤ later)
    (refused : leadRefused index offset = true) : leadRefused later offset = true := by
  unfold leadRefused at *
  rw [decide_eq_true_eq] at *
  omega

/-- A run of `len` rows from `start` of the partition `[lower, upper)` reads as one span: decided at its ends, by its
last row for `LEAD` (which reads and is not refused) and by its first row for `LAG`. Rust
`window_target::run_reads`, the decision of `window_target::run_span`. -/
def runReads (lead : Bool) (lower upper start len offset : Nat) : Bool :=
  decide (1 ≤ len ∧ lower ≤ start ∧ start + len ≤ upper) &&
    (if lead then leadReads upper (start + len - 1) offset && !leadRefused (start + len - 1) offset
     else lagReads lower start offset)

/-- The ends decide the whole run: a nonempty run inside its partition reads as one span exactly when every row of it
reads, and no `LEAD` row is refused. Its targets are then consecutive (`index ± offset`), so `window.rs` reads them as
one slice. -/
theorem runReads_iff (lead : Bool) (lower upper start len offset : Nat) (nonempty : 1 ≤ len)
    (inside : lower ≤ start) (within : start + len ≤ upper) :
    runReads lead lower upper start len offset = true ↔
      ∀ k, k < len → if lead then leadReads upper (start + k) offset = true ∧ leadRefused (start + k) offset = false
        else lagReads lower (start + k) offset = true := by
  cases lead
  · simp only [runReads, lagReads, Bool.false_eq_true, ite_false, Bool.and_eq_true, decide_eq_true_eq]
    constructor
    · intro h k _
      omega
    · intro h
      have first := h 0 nonempty
      omega
  · simp only [runReads, leadReads, leadRefused, ite_true, Bool.and_eq_true, Bool.not_eq_true',
      decide_eq_true_eq, decide_eq_false_iff_not]
    constructor
    · intro h k _
      omega
    · intro h
      have last := h (len - 1) (by omega)
      omega


/-! ### Percentiles over `count` sorted rows

A fraction is `numerator / whole` exactly (Rust reads a binary64 fraction as `significand / 2^shift`,
`percentile::fraction`). -/

/-- `PERCENTILE_DISC` reads the row at `rank` (from 0): its cumulative share `(rank + 1) / count` reaches the fraction
and no earlier row's does. Rust `percentile::discrete_ranks`, the contract of `percentile::discrete`. -/
def discreteRanks (count numerator whole rank : Nat) : Prop :=
  numerator * count ≤ rank * whole + whole ∧ (rank = 0 ∨ rank * whole < numerator * count)

/-- The discrete rank: `ceil(fraction * count) - 1`, and row 0 for a zero fraction. -/
def discreteRank (count numerator whole : Nat) : Nat :=
  if numerator * count = 0 then 0 else (numerator * count - 1) / whole

/-- `PERCENTILE_CONT` reads position `numerator / whole * positions` of `positions + 1` rows: it lies in the row `low`
or less than one row past it, and `high` is the next row unless the position is `low` itself. Rust
`percentile::continuous_ranks`, the contract of `percentile::continuous`. -/
def continuousRanks (positions numerator whole low high : Nat) : Prop :=
  low * whole ≤ numerator * positions ∧ numerator * positions < low * whole + whole ∧ low ≤ high ∧
    high ≤ low + 1 ∧ (high = low → low * whole = numerator * positions) ∧
    (low * whole = numerator * positions → high = low)

def continuousLow (positions numerator whole : Nat) : Nat := numerator * positions / whole

def continuousHigh (positions numerator whole : Nat) : Nat :=
  if numerator * positions % whole = 0 then continuousLow positions numerator whole
  else continuousLow positions numerator whole + 1

private theorem le_of_mul_lt_succ {whole a b : Nat} (h : b * whole < a * whole + whole) : b ≤ a := by
  have lt : b < a + 1 := Nat.lt_of_mul_lt_mul_right (a := whole) (by rw [Nat.add_mul, Nat.one_mul]; exact h)
  omega

theorem discreteRank_ranks {count numerator whole : Nat} (positive : 0 < whole) :
    discreteRanks count numerator whole (discreteRank count numerator whole) := by
  unfold discreteRanks discreteRank
  by_cases zero : numerator * count = 0
  · rw [ite_eq_left zero, zero]
    exact ⟨Nat.zero_le _, Or.inl rfl⟩
  · rw [ite_eq_right zero]
    have h := Nat.div_add_mod' (numerator * count - 1) whole
    have m := Nat.mod_lt (numerator * count - 1) positive
    generalize (numerator * count - 1) / whole = r at h ⊢
    generalize (numerator * count - 1) % whole = rest at h m
    exact ⟨by omega, Or.inr (by omega)⟩

/-- One rank meets the contract: the row `PERCENTILE_DISC` reads is determined by the fraction and the count. -/
theorem discreteRanks_unique {count numerator whole r s : Nat} (hr : discreteRanks count numerator whole r)
    (hs : discreteRanks count numerator whole s) : r = s := by
  have below : ∀ {a b : Nat}, discreteRanks count numerator whole a → discreteRanks count numerator whole b →
      b ≤ a := by
    intro a b ha hb
    rcases hb.2 with z | lt
    · omega
    · have covers := ha.1
      exact le_of_mul_lt_succ (whole := whole) (by omega)
  have := below hr hs
  have := below hs hr
  omega

/-- A fraction of at most one reads one of the rows. -/
theorem discreteRank_within {count numerator whole : Nat} (_positive : 0 < whole) (fraction : numerator ≤ whole)
    (rows : 0 < count) : discreteRank count numerator whole < count := by
  unfold discreteRank
  have bound : numerator * count ≤ count * whole := by
    rw [Nat.mul_comm count whole]
    exact Nat.mul_le_mul_right count fraction
  by_cases zero : numerator * count = 0
  · rw [ite_eq_left zero]
    exact rows
  · rw [ite_eq_right zero]
    have h := Nat.div_mul_le_self (numerator * count - 1) whole
    apply Nat.lt_of_mul_lt_mul_right (a := whole)
    omega

theorem continuous_ranks {positions numerator whole : Nat} (positive : 0 < whole) :
    continuousRanks positions numerator whole (continuousLow positions numerator whole)
      (continuousHigh positions numerator whole) := by
  unfold continuousRanks continuousHigh continuousLow
  have h := Nat.div_add_mod' (numerator * positions) whole
  have m := Nat.mod_lt (numerator * positions) positive
  generalize numerator * positions / whole = low at h ⊢
  generalize numerator * positions % whole = rest at h m ⊢
  by_cases whole_row : rest = 0
  · rw [ite_eq_left whole_row]
    exact ⟨by omega, by omega, by omega, by omega, fun _ => by omega, fun _ => rfl⟩
  · rw [ite_eq_right whole_row]
    exact ⟨by omega, by omega, by omega, by omega, fun e => by omega, fun e => by omega⟩

/-- The two rows `PERCENTILE_CONT` reads are determined by the fraction and the count. -/
theorem continuousRanks_unique {positions numerator whole low high low' high' : Nat}
    (r : continuousRanks positions numerator whole low high)
    (r' : continuousRanks positions numerator whole low' high') : low = low' ∧ high = high' := by
  obtain ⟨a, b, c, d, e, f⟩ := r
  obtain ⟨a', b', c', d', e', f'⟩ := r'
  have x : low' ≤ low := le_of_mul_lt_succ (whole := whole) (by omega)
  have y : low ≤ low' := le_of_mul_lt_succ (whole := whole) (by omega)
  have same : low = low' := by omega
  subst same
  refine ⟨rfl, ?_⟩
  by_cases at_row : low * whole = numerator * positions
  · have := f at_row
    have := f' at_row
    omega
  · have g : high ≠ low := fun z => at_row (e z)
    have g' : high' ≠ low := fun z => at_row (e' z)
    omega

/-- A fraction of at most one reads rows within `positions + 1` rows. -/
theorem continuousHigh_within {positions numerator whole : Nat} (positive : 0 < whole)
    (fraction : numerator ≤ whole) : continuousHigh positions numerator whole ≤ positions := by
  have ranks := continuous_ranks (positions := positions) (numerator := numerator) positive
  generalize continuousLow positions numerator whole = low at ranks
  generalize continuousHigh positions numerator whole = high at ranks ⊢
  obtain ⟨a, _, c, d, e, f⟩ := ranks
  have bound : numerator * positions ≤ positions * whole := by
    rw [Nat.mul_comm positions whole]
    exact Nat.mul_le_mul_right positions fraction
  by_cases at_row : low * whole = numerator * positions
  · have same := f at_row
    have within := Nat.le_of_mul_le_mul_right (show low * whole ≤ positions * whole by omega) positive
    omega
  · have g : high ≠ low := fun z => at_row (e z)
    have within := Nat.lt_of_mul_lt_mul_right (a := whole) (show low * whole < positions * whole by omega)
    omega

namespace Controls

/-- The floored rank `fraction * count` is wrong: `PERCENTILE_DISC(0.5)` of four rows reads the second row (rank 1),
not the third. -/
theorem floored_discrete_misses : ¬ discreteRanks 4 1 2 2 ∧ discreteRanks 4 1 2 1 := by
  unfold discreteRanks
  decide

/-- A high row equal to the low one is wrong between rows: `PERCENTILE_CONT(0.75)` of four rows lies at position
2.25, between rows 2 and 3. -/
theorem flat_continuous_misses : ¬ continuousRanks 3 3 4 2 2 ∧ continuousRanks 3 3 4 2 3 := by
  unfold continuousRanks
  decide

end Controls

end RTDB.Query.Aggregates
