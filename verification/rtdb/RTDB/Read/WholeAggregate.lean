import RTDB.Query.Aggregates
import RTDB.Read.WholeAnswer

set_option autoImplicit false

/-!
# RTDB.Read.WholeAggregate

What a native read computes on top of its rows: the counts, sums, minima and maxima of each group. Over all pages of one
cursor at one cut, merged in page order, they are those of the whole answer.

* `pages_merge`: an answer that joins over two parts of its rows is the same however pages divide the rows. The row
  count, the sum (`sum_joins`) and both extrema (`extremum_joins`) join. `a_finished_aggregate` ties this to the pages
  of a cursor (`WholeAnswer.Reads`).
* `each_group_exactly_once`: the groups are the keys of the rows, each once.
* An index prefix that stands for several rows is folded with their count: `total_repeated`, `repeated`.
* `an_ordered_walk_finds_the_minimum`: the first present value of an ordered range is its minimum.
* `a_null_sum_beside_an_extremum_overflowed`: a native sum is null both without an input and past its range. A minimum
  over the same column tells the two apart.

`K` is the group key up to the one equality of typed values, and `order` is the one order of values (Rust
`tuple_expr::compare_values`, which `GroupKey` and `RelationValue` follow). Premises, by reading: that order is total.

Rust refinement: `rtdb_typed::query::{AggregateFold, AggregateMerger}` and `read::minimum::ordered_minimum`. All three
take an extremum by `rtdb_value::extremum::replaces` (Verus and link area `extremum`).
-/

namespace RTDB.Read.WholeAggregate

open RTDB.Query.Aggregates RTDB.Read.WholeAnswer

/-! ## Groups -/

section Groups

variable {R K : Type} [DecidableEq K]

/-- The rows of one group. -/
def group (key : R → K) (k : K) (rows : List R) : List R := rows.filter fun r => decide (key r = k)

theorem group_append (key : R → K) (k : K) (xs ys : List R) :
    group key k (xs ++ ys) = group key k xs ++ group key k ys :=
  List.filter_append xs ys

/-- A group is admitted when its first row is read. -/
def admit (groups : List K) (k : K) : List K := if k ∈ groups then groups else k :: groups

theorem admitted_once : ∀ (keys groups : List K), groups.Nodup → (keys.foldl admit groups).Nodup
  | [], _, once => once
  | k :: rest, groups, once => admitted_once rest (admit groups k) (by
      unfold admit
      by_cases held : k ∈ groups
      · rw [ite_eq_left held]
        exact once
      · rw [ite_eq_right held]
        exact List.nodup_cons.mpr ⟨held, once⟩)

theorem mem_admit (x k : K) (groups : List K) : x ∈ admit groups k ↔ x ∈ groups ∨ x = k := by
  unfold admit
  by_cases held : k ∈ groups
  · rw [ite_eq_left held]
    constructor
    · exact Or.inl
    · intro either
      rcases either with before | same
      · exact before
      · rw [same]
        exact held
  · rw [ite_eq_right held, List.mem_cons]
    exact Or.comm

theorem admitted_iff (x : K) : ∀ (keys groups : List K), x ∈ keys.foldl admit groups ↔ x ∈ groups ∨ x ∈ keys
  | [], groups => by simp
  | k :: rest, groups => by
    rw [List.foldl_cons, admitted_iff x rest, mem_admit, List.mem_cons, or_assoc]

/-- The groups of an answer are the keys of its rows, each once. -/
theorem each_group_exactly_once (key : R → K) (rows : List R) :
    ((rows.map key).foldl admit []).Nodup ∧
      ∀ k, k ∈ (rows.map key).foldl admit [] ↔ ∃ r, r ∈ rows ∧ key r = k :=
  ⟨admitted_once _ _ List.nodup_nil, fun k => by
    rw [admitted_iff, List.mem_map]
    simp⟩

/-- Merging the fragments of the pages in order gives the answer over all their rows. -/
theorem pages_merge {A : Type} {answer : List R → A} {join : A → A → A}
    (joins : ∀ xs ys, answer (xs ++ ys) = join (answer xs) (answer ys)) (key : R → K) (k : K) :
    ∀ (pages : List (List R)) (before : List R),
      (pages.map fun p => answer (group key k p)).foldl join (answer (group key k before)) =
        answer (group key k (before ++ pages.flatten))
  | [], before => by simp
  | p :: rest, before => by
    show (rest.map fun q => answer (group key k q)).foldl join
      (join (answer (group key k before)) (answer (group key k p))) = _
    rw [← joins, ← group_append, pages_merge joins key k rest (before ++ p), List.append_assoc, List.flatten_cons]

/-- The merged fragments of a finished cursor are the answer over the whole answer's rows, for each group. -/
theorem a_finished_aggregate {A : Type} {answer : List R → A} {join : A → A → A}
    (joins : ∀ xs ys, answer (xs ++ ys) = join (answer xs) (answer ys)) (key : R → K) (k : K)
    {whole : List R} {pages : List (Page R)} (reads : Reads whole (fun _ => false) pages (fun _ => true))
    (kept : ∀ p, p ∈ pages → ∀ r, p.gone r = false) :
    ((pages.map Page.rows).map fun p => answer (group key k p)).foldl join (answer (group key k [])) =
      answer (group key k whole) := by
  have held : (pages.map Page.rows).flatten = whole := a_finished_cursor_is_the_whole_answer reads kept
  rw [pages_merge joins key k, List.nil_append, held]

/-- A page without a row of the group changes nothing in it. -/
theorem a_page_without_the_group {A : Type} {answer : List R → A} {join : A → A → A}
    (joins : ∀ xs ys, answer (xs ++ ys) = join (answer xs) (answer ys)) (xs : List R) :
    join (answer xs) (answer []) = answer xs := by
  rw [← joins, List.append_nil]

/-- An exact sum joins over two parts of the rows. -/
theorem sum_joins (column : R → Option Int) (xs ys : List R) :
    sum ((xs ++ ys).map column) = combine (sum (xs.map column)) (sum (ys.map column)) := by
  rw [List.map_append, sum_append]

end Groups

/-! ## Minimum and maximum -/

section Extrema

variable {α : Type} (order : α → α → Ordering)

/-- Join two extrema: the later one is taken only when it beats the earlier one. Rust `AggregateMerger`'s `combine`. -/
def keep (minimum : Bool) (a b : Option α) : Option α :=
  match b with
  | none => a
  | some v => step order minimum a v

theorem keep_none (minimum : Bool) (b : Option α) : keep order minimum none b = b := by
  cases b with
  | none => rfl
  | some v => exact step_none order minimum v

/-- The lower of two values, the earlier one on a tie. -/
def least (a b : α) : α := if order b a = .lt then b else a

theorem step_least (a b : α) : step order true (some a) b = some (least order a b) := by
  unfold step least
  cases h : order b a <;> simp [replaces, h]

theorem not_above (antisymm : ∀ a b, order b a = (order a b).swap) {a b : α} (h : ¬order b a = .lt) :
    order a b ≠ .gt := by
  intro g
  apply h
  rw [antisymm a b, g]
  rfl

theorem above (antisymm : ∀ a b, order b a = (order a b).swap) {a b : α} (h : order b a = .lt) :
    order a b = .gt := by
  rw [antisymm b a, h]
  rfl

theorem least_assoc (antisymm : ∀ a b, order b a = (order a b).swap)
    (trans : ∀ a b c, order a b ≠ .gt → order b c ≠ .gt → order a c ≠ .gt) (a b c : α) :
    least order (least order a b) c = least order a (least order b c) := by
  unfold least
  by_cases ba : order b a = .lt
  · by_cases cb : order c b = .lt
    · have ca : order c a = .lt := Decidable.byContradiction fun n =>
        trans a c b (not_above order antisymm n) (by rw [cb]; decide) (above order antisymm ba)
      simp [ba, cb, ca]
    · simp [ba, cb]
  · by_cases cb : order c b = .lt
    · simp [ba, cb]
    · have ca : ¬order c a = .lt := fun l =>
        trans a b c (not_above order antisymm ba) (not_above order antisymm cb) (above order antisymm l)
      simp [ba, cb, ca]

theorem foldl_least (antisymm : ∀ a b, order b a = (order a b).swap)
    (trans : ∀ a b c, order a b ≠ .gt → order b c ≠ .gt → order a c ≠ .gt) :
    ∀ (l : List α) (a b : α), l.foldl (least order) (least order a b) = least order a (l.foldl (least order) b)
  | [], _, _ => rfl
  | c :: rest, a, b => by
    show rest.foldl (least order) (least order (least order a b) c) =
      least order a (rest.foldl (least order) (least order b c))
    rw [least_assoc order antisymm trans a b c, foldl_least antisymm trans rest a (least order b c)]

theorem fold_some : ∀ (l : List α) (a : α),
    l.foldl (step order true) (some a) = some (l.foldl (least order) a)
  | [], _ => rfl
  | b :: rest, a => by
    show rest.foldl (step order true) (step order true (some a) b) = some (rest.foldl (least order) (least order a b))
    rw [step_least, fold_some rest]

theorem minimum_joins (antisymm : ∀ a b, order b a = (order a b).swap)
    (trans : ∀ a b c, order a b ≠ .gt → order b c ≠ .gt → order a c ≠ .gt) (xs ys : List (Option α)) :
    extremum order true (xs ++ ys) = keep order true (extremum order true xs) (extremum order true ys) := by
  have first : ∀ (c : α) (l : List α),
      (c :: l).foldl (step order true) none = some (l.foldl (least order) c) := fun c l => by
    rw [List.foldl_cons, step_none, fold_some]
  unfold extremum
  rw [present_append, List.foldl_append]
  cases present xs with
  | nil => exact (keep_none order true _).symm
  | cons a l =>
    cases present ys with
    | nil => rfl
    | cons b r =>
      rw [first a l, first b r, fold_some]
      show some (r.foldl (least order) (least order (l.foldl (least order) a) b)) =
        step order true (some (l.foldl (least order) a)) (r.foldl (least order) b)
      rw [step_least, foldl_least order antisymm trans]

theorem keep_flip (antisymm : ∀ a b, order b a = (order a b).swap) (a b : Option α) :
    keep order false a b = keep (fun x y => order y x) true a b := by
  cases b with
  | none => rfl
  | some v => exact congrFun (congrFun (step_max_is_min_flip order antisymm) a) v

/-- MIN and MAX over two parts of the inputs join by the rule that folds one input. -/
theorem extremum_append (antisymm : ∀ a b, order b a = (order a b).swap)
    (trans : ∀ a b c, order a b ≠ .gt → order b c ≠ .gt → order a c ≠ .gt) (minimum : Bool)
    (xs ys : List (Option α)) :
    extremum order minimum (xs ++ ys) =
      keep order minimum (extremum order minimum xs) (extremum order minimum ys) := by
  cases minimum with
  | true => exact minimum_joins order antisymm trans xs ys
  | false =>
    rw [extremum_max_is_flipped_min order antisymm (xs ++ ys), extremum_max_is_flipped_min order antisymm xs,
      extremum_max_is_flipped_min order antisymm ys, keep_flip order antisymm]
    exact minimum_joins (fun a b => order b a) (fun a b => antisymm b a)
      (fun a b c ab bc => trans c b a bc ab) xs ys

theorem extremum_joins {R : Type} (antisymm : ∀ a b, order b a = (order a b).swap)
    (trans : ∀ a b c, order a b ≠ .gt → order b c ≠ .gt → order a c ≠ .gt) (minimum : Bool)
    (column : R → Option α) (xs ys : List R) :
    extremum order minimum ((xs ++ ys).map column) =
      keep order minimum (extremum order minimum (xs.map column)) (extremum order minimum (ys.map column)) := by
  rw [List.map_append, extremum_append order antisymm trans]

theorem the_first_stays (v : α) : ∀ l : List α, (∀ u, u ∈ l → order u v ≠ .lt) →
    l.foldl (step order true) (some v) = some v
  | [], _ => rfl
  | u :: rest, later => by
    have kept : step order true (some v) u = some v := by
      rw [step_least]
      unfold least
      rw [ite_eq_right (later u List.mem_cons_self)]
    rw [List.foldl_cons, kept]
    exact the_first_stays v rest fun w member => later w (List.mem_cons_of_mem _ member)

/-- The first present value of a range in index order is its minimum, so the walk stops there. `extremum_append` joins
the ranges. -/
theorem an_ordered_walk_finds_the_minimum {xs : List (Option α)} {v : α} {rest : List α}
    (walked : present xs = v :: rest) (later : ∀ u, u ∈ rest → order u v ≠ .lt) :
    extremum order true xs = some v := by
  unfold extremum
  rw [walked, List.foldl_cons, step_none]
  exact the_first_stays order v rest later

/-! ## Repeated inputs -/

theorem step_again (self : ∀ a, order a a = .eq) (minimum : Bool) (c : Option α) (v : α) :
    step order minimum (step order minimum c v) v = step order minimum c v := by
  rcases step_cases order minimum c v with taken | kept
  · rw [taken]
    unfold step
    cases minimum <;> simp [replaces, self v]
  · rw [kept, kept]

/-- An extremum reads an input that stands for several rows once. -/
theorem repeated (self : ∀ a, order a a = .eq) (minimum : Bool) (v : α) : ∀ (n : Nat) (c : Option α),
    (List.replicate (n + 1) v).foldl (step order minimum) c = step order minimum c v
  | 0, _ => rfl
  | n + 1, c => by
    show (List.replicate (n + 1) v).foldl (step order minimum) (step order minimum c v) = _
    rw [repeated self minimum v n, step_again order self]

end Extrema

/-- A native sum answers null without an input, and past its range. Beside an extremum over the same column, which is
null only without an input, a null sum is an overflow. -/
theorem a_null_sum_beside_an_extremum_overflowed (compare : Int → Int → Ordering) (minimum : Bool) (low high : Int)
    (xs : List (Option Int)) (null : ((sum xs).filter fun s => fits s low high) = none)
    (input : extremum compare minimum xs ≠ none) : ∃ s, sum xs = some s ∧ fits s low high = false := by
  cases exact_sum : sum xs with
  | none => exact absurd ((extremum_none_iff compare minimum xs).mpr ((sum_none_iff xs).mp exact_sum)) input
  | some s =>
    refine ⟨s, rfl, ?_⟩
    rw [exact_sum] at null
    cases inside : fits s low high with
    | false => rfl
    | true => simp [Option.filter, inside] at null

/-- A sum adds an input that stands for `n` rows as `n` times its value. -/
theorem total_repeated (v : Int) : ∀ n : Nat, total (List.replicate n v) = n * v
  | 0 => by simp [total]
  | n + 1 => by
    show v + total (List.replicate n v) = ((n + 1 : Nat) : Int) * v
    have more : ((n + 1 : Nat) : Int) = (n : Int) + 1 := by omega
    rw [total_repeated v n, more, Int.add_mul, Int.one_mul, Int.add_comm]

namespace Controls

/-- A page that narrows its own sum loses the answer: 2 is out of range, but 2 and -1 together are not. So a fragment
carries its exact sum, and the merger narrows once. -/
theorem a_narrowed_page_loses_the_sum :
    combine ((sum [some 2]).filter fun s => fits s 0 1) (sum [some (-1)]) ≠ sum [some 2, some (-1)] := by decide

end Controls

end RTDB.Read.WholeAggregate
