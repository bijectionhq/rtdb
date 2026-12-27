import RTDB.Query.Aggregates
import RTDB.Query.Binary64
import RTDB.Query.Operators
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
* `an_ordered_walk_finds_the_minimum`: the first present value of an ordered range is its minimum. `a_live_minimum`
  takes the least over the ranges of a read, and `a_greater_value_changes_nothing` lets a walk stop early.
* `a_null_sum_beside_an_extremum_overflowed`: a native sum is null both without an input and past its range. A minimum
  over the same column tells the two apart.

* `a_finished_grouping`: the groups are those of `Query.Operators.together`, null with null at any depth, for one equality
  `same` of scalars. Every group has one `form`, so equal forms are one group and no other (`together_iff_form`).

`K` is the group key, and `order` is the one order of values (Rust `tuple_expr::compare_values`, in
which an answer lists its groups). Premise, by reading: that order is total. Rust `GroupKey` compares by the bytes of `form`,
and two of them are one group exactly where these are the same (Verus `group_key`).

Two profiles choose `canon` and `same`, and they differ (`a_typed_group_keeps_the_zeros_apart`). A native typed read takes
a float's order word, `Binary64.word`, so the two zeros are two groups. SQL takes its numeric form, `Binary64.numeric`, so
they are one. Both have one NaN. This module serves the native typed read.

Rust refinement: `rtdb_typed::query::{AggregateFold, AggregateMerger}` and `read::minimum::ordered_minimum`. All three
take an extremum by `rtdb_scalar::extremum::replaces` (Verus and link area `extremum`).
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

/-! ### Null groups with null, in either profile -/

section Together

open RTDB.Query.Operators

variable {α Q : Type}

mutual
/-- One form for each group of keys: `canon` of every scalar in it. -/
def form (canon : α → Q) : Nested α → Nested Q
  | .absent => .absent
  | .atom a => .atom (canon a)
  | .list xs => .list (formAll canon xs)

def formAll (canon : α → Q) : List (Nested α) → List (Nested Q)
  | [] => []
  | x :: xs => form canon x :: formAll canon xs
end

mutual
/-- Two keys are in one group exactly when their forms are equal. -/
theorem together_iff_form (canon : α → Q) (same : α → α → Bool) (reads : ∀ a b, same a b = true ↔ canon a = canon b) :
    ∀ x y : Nested α, together true same x y = true ↔ form canon x = form canon y
  | .absent, .absent => by simp [together, form]
  | .atom a, .atom b => by simp [together, form, reads a b]
  | .list xs, .list ys => by simp [together, form, togetherAll_iff_form canon same reads xs ys]
  | .absent, .atom _ => by simp [together, form]
  | .absent, .list _ => by simp [together, form]
  | .atom _, .absent => by simp [together, form]
  | .atom _, .list _ => by simp [together, form]
  | .list _, .absent => by simp [together, form]
  | .list _, .atom _ => by simp [together, form]

theorem togetherAll_iff_form (canon : α → Q) (same : α → α → Bool)
    (reads : ∀ a b, same a b = true ↔ canon a = canon b) :
    ∀ xs ys : List (Nested α), togetherAll true same xs ys = true ↔ formAll canon xs = formAll canon ys
  | [], [] => by simp [togetherAll, formAll]
  | x :: xs, y :: ys => by
    simp [togetherAll, formAll, together_iff_form canon same reads x y, togetherAll_iff_form canon same reads xs ys]
  | [], _ :: _ => by simp [togetherAll, formAll]
  | _ :: _, [] => by simp [togetherAll, formAll]
end

/-- The rows that a fold by form puts in the group of `k` are the rows whose key goes together with `k`. -/
theorem group_is_together [DecidableEq (Nested Q)] (canon : α → Q) (same : α → α → Bool)
    (reads : ∀ a b, same a b = true ↔ canon a = canon b) (key : R → Nested α) (k : Nested α) (rows : List R) :
    group (fun r => form canon (key r)) (form canon k) rows = rows.filter (fun r => together true same (key r) k) := by
  unfold group
  apply List.filter_congr
  intro r _
  show decide (form canon (key r) = form canon k) = together true same (key r) k
  have one := together_iff_form canon same reads (key r) k
  by_cases h : form canon (key r) = form canon k
  · rw [one.mpr h]
    exact decide_eq_true h
  · have apart : together true same (key r) k = false := by
      cases t : together true same (key r) k with
      | false => rfl
      | true => exact absurd (one.mp t) h
    rw [apart]
    exact decide_eq_false h

/-- The merged fragments of a finished cursor are, for each group, the answer over the whole answer's rows. -/
theorem a_finished_grouping [DecidableEq (Nested Q)] {A : Type} {answer : List R → A} {join : A → A → A}
    (joins : ∀ xs ys, answer (xs ++ ys) = join (answer xs) (answer ys)) (canon : α → Q) (same : α → α → Bool)
    (reads : ∀ a b, same a b = true ↔ canon a = canon b) (key : R → Nested α) (k : Nested α)
    {whole : List R} {pages : List (Page R)} (cursor : Reads whole (fun _ => false) pages (fun _ => true))
    (kept : ∀ p, p ∈ pages → ∀ r, p.gone r = false) :
    ((pages.map Page.rows).map fun p => answer (group (fun r => form canon (key r)) (form canon k) p)).foldl join
        (answer (group (fun r => form canon (key r)) (form canon k) [])) =
      answer (whole.filter fun r => together true same (key r) k) := by
  rw [a_finished_aggregate joins (fun r => form canon (key r)) (form canon k) cursor kept,
    group_is_together canon same reads]

/-- The two profiles: by order word the zeros (bits `0` and `2^63`) are two groups, and by numeric form one. -/
theorem a_typed_group_keeps_the_zeros_apart :
    form RTDB.Query.Binary64.word (.atom 0) ≠ form RTDB.Query.Binary64.word (.atom 9223372036854775808) ∧
      form RTDB.Query.Binary64.numeric (.atom 0) = form RTDB.Query.Binary64.numeric (.atom 9223372036854775808) := by
  have apart : RTDB.Query.Binary64.word 0 ≠ RTDB.Query.Binary64.word 9223372036854775808 := by decide
  have one : RTDB.Query.Binary64.numeric 0 = RTDB.Query.Binary64.numeric 9223372036854775808 := by decide
  constructor
  · intro same
    simp only [form, Nested.atom.injEq] at same
    exact apart same
  · simp only [form, one]

end Together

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

/-- A live minimum over several ranges: the first present value of each, joined in turn, is the minimum of them all. An
entry whose rows are all dead or hidden is absent here (Rust `ordered_minimum` counts its live rows). -/
theorem a_live_minimum (antisymm : ∀ a b, order b a = (order a b).swap)
    (trans : ∀ a b c, order a b ≠ .gt → order b c ≠ .gt → order a c ≠ .gt) :
    ∀ (ranges : List (List (Option α))) (before : List (Option α)),
      (∀ range, range ∈ ranges → (present range).Pairwise fun a b => order b a ≠ .lt) →
      ranges.foldl (fun held range => keep order true held (present range).head?) (extremum order true before) =
        extremum order true (before ++ ranges.flatten)
  | [], before, _ => by simp
  | range :: rest, before, sorted => by
    have first : (present range).head? = extremum order true range := by
      cases walked : present range with
      | nil =>
        unfold extremum
        rw [walked]
        rfl
      | cons v later =>
        have ordered := sorted range List.mem_cons_self
        rw [walked] at ordered
        exact (an_ordered_walk_finds_the_minimum order walked (List.pairwise_cons.mp ordered).1).symm
    rw [List.foldl_cons, first, ← extremum_append order antisymm trans,
      a_live_minimum antisymm trans rest (before ++ range) (fun r member => sorted r (List.mem_cons_of_mem _ member)),
      List.append_assoc, List.flatten_cons]

/-- A walk stops at a value above the least one held: neither it nor a later value of its range changes the minimum. -/
theorem a_greater_value_changes_nothing (c v : α) (above : order v c = .gt) :
    keep order true (some c) (some v) = some c := by
  show step order true (some c) v = some c
  rw [step_least]
  unfold least
  rw [ite_eq_right (by rw [above]; decide)]

/-- Read the signed count exactly when a non-null prefix can replace the minimum or add contributors to a tie. -/
def needsCount (comparison : Option Ordering) (isNull : Bool) : Prop :=
  isNull = false ∧ (replaces comparison true = true ∨ comparison = some .eq)

theorem a_skipped_present_value_keeps_the_minimum (c v : α)
    (skip : ¬ needsCount (some (order v c)) false) :
    keep order true (some c) (some v) = some c ∧ order v c ≠ .eq := by
  have above : order v c = .gt := by
    cases h : order v c <;> simp [needsCount, replaces, h] at skip ⊢
  exact ⟨a_greater_value_changes_nothing order c v above, by rw [above]; decide⟩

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

namespace Admission

/- These are representation classes. Arithmetic overflow and the workspace
budget are separate refusals after structural admission. -/
inductive Operation where
  | count | sum | extreme

inductive Term where
  | wide | null | nonnegative | negative | float | ordered | unordered
  deriving DecidableEq

def accepts (op : Operation) (t : Term) (fragment : Bool) : Bool :=
  match op with
  | .count => decide (t = .nonnegative)
  | .sum => match t with
    | .null => true
    | .wide => fragment
    | .nonnegative | .negative | .float => !fragment
    | .ordered | .unordered => false
  | .extreme => decide (t ≠ .wide ∧ t ≠ .unordered)

/-- The three domains consumed by the merger before charging or adding. -/
def consumes : Operation → Term → Prop
  | .count, t => t = .nonnegative
  | .sum, t => t = .wide ∨ t = .null
  | .extreme, t => t ≠ .unordered ∧ t ≠ .wide

theorem fragment_domain (op : Operation) (t : Term) :
    accepts op t true = true ↔ consumes op t := by
  cases op <;> cases t <;> simp [accepts, consumes]

def admitted : List Operation → List Term → Bool
  | [], [] => true
  | op :: os, t :: ts => accepts op t true && admitted os ts
  | _, _ => false

theorem admission_coherence (ops : List Operation) (terms : List Term) :
    admitted ops terms = true ↔ ops.length = terms.length ∧
      ∀ pair ∈ ops.zip terms, consumes pair.1 pair.2 := by
  induction ops generalizing terms with
  | nil => cases terms <;> simp [admitted]
  | cons op os ih =>
    cases terms with
    | nil => simp [admitted]
    | cons t ts =>
      simp only [admitted, Bool.and_eq_true, fragment_domain, ih, List.length_cons,
        Nat.succ.injEq, List.zip_cons_cons, List.forall_mem_cons]
      exact and_left_comm

theorem wide_only_in_sum_fragments (op : Operation) (partialPage : Bool) :
    accepts op .wide partialPage = true ↔ op = .sum ∧ partialPage = true := by
  cases op <;> cases partialPage <;> simp [accepts]

#print axioms admission_coherence
#print axioms wide_only_in_sum_fragments

end Admission

end RTDB.Read.WholeAggregate
