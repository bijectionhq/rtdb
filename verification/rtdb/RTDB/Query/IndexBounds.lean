import RTDB.Query.RankCutoff
import RTDB.Query.Semantics

set_option autoImplicit false

/-!
# Sort orders, index ranges and early stops, as laws of the query semantics

* The order of a sort key is a total preorder under either direction and either NULL placement (`sorted_trans`), so
  `compareLex` of such keys is one too and an `ORDER BY` list needs no proof of its own.
* An index scan may nominate more rows than its predicate admits, never fewer (`Covers`). Rechecking the predicate over
  the nominations then gives the answer (`recheck`, `nominated`), and a page may be skipped when none of its rows is
  admitted (`skipped_pages`). A comparison's own range is one such scan (`claim_covers`). An ordered scan may read that
  range alone and still place every admitted row (`a_range_ranks_every_admitted_row`), because it keeps the first of a
  row's keys (`the_kept_key_is_least`, Rust `OrderedCandidates::insert`); a range narrower than the
  comparison loses rows (`a_narrower_range_loses_a_row`). Rust `OrderedClaimProvider` gives an ordered claim this range.
* A sort by a total order turns equal bags into equal sequences (`sort_same`). An index scan already in that order
  replaces the sort, under a `LIMIT` too (`ordered_index_page`).
* A sorted run whose cutoff row precedes the order bound of the unread input holds the page (`cutoff_page`). The
  decision is `RankCutoff.rowBefore`, which Rust `bound_cutoff::precedes` computes (Verus area and link area
  `bound_cutoff`).

* `rangeHolds` is the contract of a comparison's key range. For a present bound of the column's family the range answers
  the comparison exactly (`range_exact`), with the bound written first too (`range_exact_mirrored`), and ranges on
  several columns answer the conjunction (`Exact.both`). Such a scan needs no recheck (`exact_scan`, `range_page`).
  A bound of another family loses rows and a NULL bound returns rows that SQL equality rejects
  (`another_family_loses_a_row`, `a_null_bound_is_not_equality`), so neither may narrow a scan. Rust `ordered.rs`
  `narrowed` reads the whole index for both.

`rangeHolds` is the Verus spec `index_key::comparison::admits`. Both answer by `RangeComparison.answers` (link area
`ordered_selection`) from the value's family and its order to the bound. Verus area `ordered_selection` proves in
`a_comparison_reads_the_rows_that_answer_it` that the byte range of a comparison holds exactly the rows `admits` does.
That `cmp` is the order of the stored keys is a premise here. Verus area `sql_key_order` proves it for each family against
the functions that `OrderKey::sql_cmp` calls (`sql_order`, `float_sql_order`, `instant_sql_order`), and
`a_range_answers_sql` puts the two together. Keys hold the two zeros apart, so a zero bounds no range.

* A typed seek intersects comparisons of one column by the cuts that Rust `index_key::lower_cut` and `upper_cut` place
  (link area `range_cut`): one comparison is `window_exact` and their conjunction `Exact.both`.
-/

namespace RTDB.Query.IndexBounds

open RTDB.Query.Relational
open RTDB.Query.Semantics
open RTDB.Repr.Layout.OrderedRead (Order)

/-! ## The order of an `ORDER BY` key -/

/-- A nullable key in either direction, with NULLs at either end, is ordered by a total preorder. -/
theorem sorted_trans {κ : Type} (cmp : κ → κ → Ordering) [Std.TransCmp cmp] (descending nullsFirst : Bool)
    (x y z : Option κ) (first : (sorted descending nullsFirst cmp x y).isLE = true)
    (second : (sorted descending nullsFirst cmp y z).isLE = true) :
    (sorted descending nullsFirst cmp x z).isLE = true := by
  match x, y, z, first, second with
  | none, _, none, _, _ => rfl
  | none, none, some _, _, second => exact second
  | some _, none, none, first, _ => exact first
  | none, some _, some _, first, _ => cases nullsFirst <;> exact first
  | some _, some _, none, _, second => cases nullsFirst <;> exact second
  | some _, none, some _, first, second =>
    cases nullsFirst with
    | false => exact absurd (show false = true from second) Bool.false_ne_true
    | true => exact absurd (show false = true from first) Bool.false_ne_true
  | some a, some b, some c, first, second =>
    cases descending with
    | false =>
      have first : (cmp a b).isLE = true := first
      have second : (cmp b c).isLE = true := second
      show (cmp a c).isLE = true
      exact Std.TransCmp.isLE_trans first second
    | true =>
      have first : (cmp a b).swap.isLE = true := first
      have second : (cmp b c).swap.isLE = true := second
      show (cmp a c).swap.isLE = true
      rw [← Std.OrientedCmp.eq_swap (cmp := cmp)] at first second ⊢
      exact Std.TransCmp.isLE_trans second first

instance sortedTransCmp {κ : Type} (cmp : κ → κ → Ordering) [Std.TransCmp cmp] (descending nullsFirst : Bool) :
    Std.TransCmp (sorted descending nullsFirst cmp) where
  eq_swap := fun {x y} => sorted_swap descending nullsFirst cmp (fun _ _ => Std.OrientedCmp.eq_swap) y x
  isLE_trans := fun {x y z} => sorted_trans cmp descending nullsFirst x y z

/-! ## Nominations and their recheck -/

section Access

variable {Row : Type}

/-- The scan keeps every row the predicate admits. -/
def Covers (keep : Row → Bool) (p : Row → Truth) : Prop := ∀ r, admits (p r) = true → keep r = true

/-- A scan of everything covers every predicate: a claim that cannot be narrowed stays correct. -/
theorem covers_whole (p : Row → Truth) : Covers (fun _ => true) p := fun _ _ => rfl

/-- An index may answer one conjunct and leave the other to the recheck. -/
theorem covers_conjunct {keep : Row → Bool} {p : Row → Truth} (q : Row → Truth) (covers : Covers keep p) :
    Covers keep fun r => conj (p r) (q r) := by
  intro r h
  have h : admits (conj (p r) (q r)) = true := h
  rw [admits_conj, Bool.and_eq_true] at h
  exact covers r h.1

/-- Two scans intersect under a conjunction. -/
theorem covers_conj {keep keep' : Row → Bool} {p q : Row → Truth} (first : Covers keep p) (second : Covers keep' q) :
    Covers (fun r => keep r && keep' r) fun r => conj (p r) (q r) := by
  intro r h
  have h : admits (conj (p r) (q r)) = true := h
  rw [admits_conj, Bool.and_eq_true] at h
  show (keep r && keep' r) = true
  rw [first r h.1, second r h.2]
  rfl

/-- A disjunction needs a scan for each side. -/
theorem covers_disj {keep keep' : Row → Bool} {p q : Row → Truth} (first : Covers keep p) (second : Covers keep' q) :
    Covers (fun r => keep r || keep' r) fun r => disj (p r) (q r) := by
  intro r h
  have h : admits (disj (p r) (q r)) = true := h
  rw [admits_disj, Bool.or_eq_true] at h
  show (keep r || keep' r) = true
  rcases h with h | h
  · rw [first r h]
    rfl
  · rw [second r h, Bool.or_true]

/-- A scan for one side of a disjunction loses the rows only the other side admits. -/
theorem one_disjunct_loses_a_row :
    ¬ Covers (fun r : Bool => r) fun r => disj (some r) (some (!r)) := by
  intro covers
  exact absurd (covers false rfl) (by decide)

/-- The range of a comparison with a present bound covers it. `exact` is the range's contract for present values, as
in `Relational.index_scan_exact`; an absent value answers no comparison, so the range owes nothing for it. -/
theorem claim_covers {κ : Type} (cmp : κ → κ → Ordering) (op : RangeComparison) (bound : κ) (value : Row → Option κ)
    (inRange : Option κ → Bool) (answers : ∀ v, inRange (some v) = op.toComparison.holds (cmp v bound)) :
    Covers (fun r => inRange (value r)) fun r => compared cmp op.toComparison (value r) (some bound) := by
  intro r h
  have h : admits (compared cmp op.toComparison (value r) (some bound)) = true := h
  show inRange (value r) = true
  cases v : value r with
  | none =>
    rw [v] at h
    exact absurd (show false = true from h) Bool.false_ne_true
  | some k =>
    rw [v] at h
    rw [answers k]
    exact h

/-- The key an index keeps for a row when it meets one more entry of it: the new key only if it comes strictly first. Rust
`OrderedCandidates::insert`. -/
def placed {κ : Type} (cmp : κ → κ → Ordering) (held : Option κ) (next : κ) : Option κ :=
  match held with
  | none => some next
  | some prior =>
    match cmp next prior with
    | .lt => some next
    | _ => some prior

/-- One more entry leaves a key that comes no later than the entry and no later than the key before it. -/
theorem placed_first {κ : Type} (cmp : κ → κ → Ordering) [Std.TransCmp cmp] (held : Option κ) (next : κ) :
    ∃ kept, placed cmp held next = some kept ∧ (cmp kept next).isLE = true ∧
      ∀ prior, held = some prior → (cmp kept prior).isLE = true := by
  cases held with
  | none => exact ⟨next, rfl, Std.ReflCmp.isLE_rfl, fun _ found => nomatch found⟩
  | some prior =>
    cases order : cmp next prior with
    | lt =>
      refine ⟨next, by simp only [placed, order], Std.ReflCmp.isLE_rfl, fun other found => ?_⟩
      rw [← Option.some.inj found]
      exact Ordering.isLE_of_eq_lt order
    | eq =>
      refine ⟨prior, by simp only [placed, order], ?_, fun other found => ?_⟩
      · exact Ordering.isLE_of_eq_eq (Std.OrientedCmp.eq_comm.1 order)
      · rw [← Option.some.inj found]
        exact Std.ReflCmp.isLE_rfl
    | gt =>
      refine ⟨prior, by simp only [placed, order], ?_, fun other found => ?_⟩
      · exact Ordering.isLE_of_eq_lt (Std.OrientedCmp.lt_of_gt order)
      · rw [← Option.some.inj found]
        exact Std.ReflCmp.isLE_rfl

/-- The key that stands after every entry comes no later than each of them, in whatever order they are met. -/
theorem the_kept_key_is_least {κ : Type} (cmp : κ → κ → Ordering) [Std.TransCmp cmp] (keys : List κ) :
    ∀ held : Option κ,
      (∀ prior, held = some prior → ∃ kept, keys.foldl (placed cmp) held = some kept ∧ (cmp kept prior).isLE = true) ∧
        ∀ key ∈ keys, ∃ kept, keys.foldl (placed cmp) held = some kept ∧ (cmp kept key).isLE = true := by
  induction keys with
  | nil => exact fun held => ⟨fun prior found => ⟨prior, found, Std.ReflCmp.isLE_rfl⟩, fun key mem => nomatch mem⟩
  | cons next rest later =>
    intro held
    obtain ⟨middle, stands, beside, before⟩ := placed_first cmp held next
    obtain ⟨kept, found, first⟩ := (later (placed cmp held next)).1 middle stands
    refine ⟨fun prior isPrior => ⟨kept, found, Std.TransCmp.isLE_trans first (before prior isPrior)⟩, fun key mem => ?_⟩
    cases List.mem_cons.mp mem with
    | inl here =>
      rw [here]
      exact ⟨kept, found, Std.TransCmp.isLE_trans first beside⟩
    | inr there => exact (later (placed cmp held next)).2 key there

/-- The place of row `i` in an ordered index that reads the entries in `inRange`. -/
def placeIn {κ ι : Type} [DecidableEq ι] (cmp : κ → κ → Ordering) (value : Row → Option κ) (iid : Row → ι)
    (inRange : Option κ → Bool) (entries : List Row) (i : ι) : Option κ :=
  ((entries.filter fun e => inRange (value e) && decide (iid e = i)).filterMap value).foldl (placed cmp) none

/-- An ordered index with several entries of one row reads only the range of one conjunct. A row version that the whole
predicate admits is in the range, and its row is placed no later than that version's own key, so an early stop cannot pass
it over. -/
theorem a_range_ranks_every_admitted_row {κ ι : Type} [DecidableEq ι] (cmp : κ → κ → Ordering) [Std.TransCmp cmp]
    (op : RangeComparison) (bound : κ) (value : Row → Option κ) (iid : Row → ι) (inRange : Option κ → Bool)
    (answers : ∀ v, inRange (some v) = op.toComparison.holds (cmp v bound)) (q : Row → Truth) (rows : List Row)
    (r : Row) (mem : r ∈ rows)
    (h : admits (conj (compared cmp op.toComparison (value r) (some bound)) (q r)) = true) :
    inRange (value r) = true ∧
      ∀ k, value r = some k → ∃ place, placeIn cmp value iid inRange rows (iid r) = some place ∧ (cmp place k).isLE = true := by
  have held : inRange (value r) = true :=
    covers_conjunct q (claim_covers cmp op bound value inRange answers) r h
  refine ⟨held, fun k isKey => (the_kept_key_is_least cmp _ none).2 k ?_⟩
  refine List.mem_filterMap.mpr ⟨r, List.mem_filter.mpr ⟨mem, ?_⟩, isKey⟩
  exact Bool.and_eq_true_iff.mpr ⟨held, decide_eq_true rfl⟩

/-- A range narrower than its predicate, `>` for `>=`, loses the row at the bound. -/
theorem a_narrower_range_loses_a_row :
    RangeComparison.gt.toComparison.holds (compare 5 5) = false ∧
      admits (compared (fun a b : Nat => compare a b) .ge (some 5) (some 5)) = true := by
  decide

/-- Rechecking a covering scan's rows is the selection. -/
theorem recheck {keep : Row → Bool} {p : Row → Truth} (covers : Covers keep p) (rows : List Row) :
    select p (rows.filter keep) = select p rows := by
  unfold select
  rw [List.filter_filter]
  apply List.filter_congr
  intro r _
  show (admits (p r) && keep r) = admits (p r)
  cases h : admits (p r) with
  | false => rfl
  | true =>
    rw [covers r h]
    rfl

/-- An index returns its rows in its own order: the rechecked nominations are the selection as a bag. -/
theorem nominated {keep : Row → Bool} {p : Row → Truth} (covers : Covers keep p) (rows scan : List Row)
    (complete : scan.Perm (rows.filter keep)) : Same .bag (select p scan) (select p rows) := by
  rw [← recheck covers rows]
  exact select_same p (show Same .bag scan (rows.filter keep) from complete)

/-- A page none of whose rows is admitted may be skipped. -/
theorem skipped_pages (p : Row → Truth) (eligible : List Row → Bool) :
    ∀ pages : List (List Row),
      (∀ page ∈ pages, eligible page = false → ∀ r ∈ page, admits (p r) = false) →
      select p (pages.filter eligible).flatten = select p pages.flatten
  | [], _ => rfl
  | page :: pages, sound => by
    have rest := skipped_pages p eligible pages fun other found => sound other (List.mem_cons_of_mem page found)
    rw [List.flatten_cons, select_append, ← rest, List.filter_cons]
    cases h : eligible page with
    | true =>
      show select p (page :: pages.filter eligible).flatten = _
      rw [List.flatten_cons, select_append]
    | false =>
      have none_admitted : select p page = [] := by
        unfold select
        rw [List.filter_eq_nil_iff]
        intro r hr t
        rw [sound page List.mem_cons_self h r hr] at t
        exact Bool.false_ne_true t
      rw [none_admitted]
      rfl

end Access

/-! ## The contract of a comparison's key range -/

section Ranges

/-- Over these rows the scan keeps exactly those the predicate admits. -/
def Exact {Row : Type} (rows : List Row) (keep : Row → Bool) (p : Row → Truth) : Prop :=
  ∀ r ∈ rows, keep r = admits (p r)

theorem exact_scan {Row : Type} {rows : List Row} {keep : Row → Bool} {p : Row → Truth} (exact : Exact rows keep p) :
    rows.filter keep = select p rows := by
  unfold select
  exact List.filter_congr exact

/-- Exact ranges on two columns, or two bounds on one, answer the conjunction exactly. -/
theorem Exact.both {Row : Type} {rows : List Row} {keep keep' : Row → Bool} {p q : Row → Truth}
    (first : Exact rows keep p) (second : Exact rows keep' q) :
    Exact rows (fun r => keep r && keep' r) fun r => conj (p r) (q r) := by
  intro r hr
  show (keep r && keep' r) = admits (conj (p r) (q r))
  rw [admits_conj, first r hr, second r hr]

variable {κ φ : Type} [DecidableEq φ] (cmp : κ → κ → Ordering) (family : κ → φ)

/-- Whether the key range of `held op bound` holds a stored value. Keys of different families never meet, and an absent
value is a family of its own with one key. -/
def rangeHolds (op : RangeComparison) : Option κ → Option κ → Bool
  | some bound, some held => op.answers (decide (family held = family bound)) (cmp held bound)
  | none, none => op.toComparison.holds .eq
  | _, _ => false

/-- A present bound of the column's family: the range answers the comparison, and holds no absent value. -/
theorem range_exact {Row : Type} (op : RangeComparison) (bound : κ) (value : Row → Option κ) (rows : List Row)
    (typed : ∀ r ∈ rows, ∀ held, value r = some held → family held = family bound) :
    Exact rows (fun r => rangeHolds cmp family op (some bound) (value r))
      fun r => compared cmp op.toComparison (value r) (some bound) := by
  intro r hr
  show rangeHolds cmp family op (some bound) (value r) = admits (compared cmp op.toComparison (value r) (some bound))
  cases held : value r with
  | none => rfl
  | some k =>
    show (decide (family k = family bound) && op.toComparison.holds (cmp k bound)) = op.toComparison.holds (cmp k bound)
    rw [decide_eq_true (typed r hr k held), Bool.true_and]

/-- `bound op column` is answered by the range of the mirrored comparison. -/
theorem range_exact_mirrored {Row : Type} (antisymm : ∀ a b, cmp b a = (cmp a b).swap) (op : RangeComparison)
    (bound : κ) (value : Row → Option κ) (rows : List Row)
    (typed : ∀ r ∈ rows, ∀ held, value r = some held → family held = family bound) :
    Exact rows (fun r => rangeHolds cmp family op.mirror (some bound) (value r))
      fun r => compared cmp op.toComparison (some bound) (value r) := by
  intro r hr
  have direct : rangeHolds cmp family op.mirror (some bound) (value r) =
      admits (compared cmp op.mirror.toComparison (value r) (some bound)) :=
    range_exact cmp family op.mirror bound value rows typed r hr
  rw [RangeComparison.mirror_toComparison, compared_mirror cmp antisymm] at direct
  exact direct

/-- A typed seek's window for one comparison: the present values between its two cuts. Absent values sort first, and the
window starts past them. -/
def windowHolds (op : Comparison) (bound : κ) : Option κ → Bool
  | some held => op.lowerCut.keepsAbove (cmp held bound) && op.upperCut.keepsBelow (cmp held bound)
  | none => false

/-- The window of every comparison but `<>` answers it. -/
theorem window_exact {Row : Type} (op : Comparison) (cuts : op ≠ .ne) (bound : κ) (value : Row → Option κ)
    (rows : List Row) :
    Exact rows (fun r => windowHolds cmp op bound (value r)) fun r => compared cmp op (value r) (some bound) := by
  intro r _
  show windowHolds cmp op bound (value r) = admits (compared cmp op (value r) (some bound))
  cases value r with
  | none => rfl
  | some k => exact op.cuts_answer (cmp k bound) cuts

/-- A bound of another family lies elsewhere in key order, where the rows SQL calls equal are not. -/
theorem another_family_loses_a_row :
    rangeHolds (fun a b : Bool × Nat => compare a.2 b.2) Prod.fst .eq (some (true, 1)) (some (false, 1)) = false ∧
      admits (compared (fun a b : Bool × Nat => compare a.2 b.2) .eq (some (false, 1)) (some (true, 1))) = true := by
  decide

/-- The key range of a NULL bound holds the absent values, and `= NULL` admits none. -/
theorem a_null_bound_is_not_equality :
    rangeHolds (fun a b : Nat => compare a b) (fun _ => ()) .eq none none = true ∧
      admits (compared (fun a b : Nat => compare a b) .eq none none) = false := by
  decide

end Ranges

/-! ## Sorting and ordered scans

`Order` is total and antisymmetric: a sort key alone need not be, and the row identity or input position that ends it
makes it so. -/

section Sorting

variable {Row : Type} (order : Order Row)

/-- One sorted arrangement: a sorted list with the same rows is the sort. -/
theorem sorted_is_sort {scan rows : List Row} (arranged : scan.Pairwise fun a b => order.le a b = true)
    (same : scan.Perm rows) : scan = rows.mergeSort order.le := by
  apply List.Perm.eq_of_pairwise (le := fun a b => order.le a b = true)
  · exact fun a b _ _ => order.antisymm a b
  · exact arranged
  · exact List.pairwise_mergeSort order.trans order.total rows
  · exact same.trans (List.mergeSort_perm rows order.le).symm

/-- A sort turns equal bags into equal sequences, so a rule that keeps the bag may run below any `LIMIT` over it. -/
theorem sort_same {a b : List Row} (h : Same .bag a b) :
    Same .sequence (a.mergeSort order.le) (b.mergeSort order.le) := by
  have h : a.Perm b := h
  show a.mergeSort order.le = b.mergeSort order.le
  exact sorted_is_sort order (List.pairwise_mergeSort order.trans order.total a)
    ((List.mergeSort_perm a order.le).trans h)

/-- A selection moves below a sort. -/
theorem sort_where (p : Row → Truth) (rows : List Row) :
    select p (rows.mergeSort order.le) = (select p rows).mergeSort order.le :=
  sorted_is_sort order (List.Pairwise.filter _ (List.pairwise_mergeSort order.trans order.total rows))
    ((List.mergeSort_perm rows order.le).filter _)

/-- `ORDER BY … LIMIT` over a predicate, read from an index: a covering scan in the sort's order, rechecked and cut,
is the page. The recheck comes before the cut. -/
theorem ordered_index_page {keep : Row → Bool} {p : Row → Truth} (covers : Covers keep p) (rows scan : List Row)
    (complete : scan.Perm (rows.filter keep)) (arranged : scan.Pairwise fun a b => order.le a b = true)
    (offset : Nat) (fetch : Option Nat) :
    slice offset fetch (select p scan) = slice offset fetch ((select p rows).mergeSort order.le) := by
  have whole : select p scan = (select p rows).mergeSort order.le :=
    sorted_is_sort order (List.Pairwise.filter _ arranged) (nominated covers rows scan complete)
  rw [whole]

/-- An exact range read in the sort's order is cut without a recheck. -/
theorem range_page {keep : Row → Bool} {p : Row → Truth} (rows scan : List Row) (exact : Exact rows keep p)
    (complete : scan.Perm (rows.filter keep)) (arranged : scan.Pairwise fun a b => order.le a b = true)
    (offset : Nat) (fetch : Option Nat) :
    slice offset fetch scan = slice offset fetch ((select p rows).mergeSort order.le) := by
  rw [exact_scan exact] at complete
  rw [sorted_is_sort order arranged complete]

/-- Cutting before the recheck loses rows. -/
theorem cut_before_recheck_loses_a_row :
    slice 0 (some 1) (select (fun r : Nat => some (r == 2)) [1, 2]) = [2] ∧
      select (fun r : Nat => some (r == 2)) (slice 0 (some 1) [1, 2]) = [] := by
  decide

/-! ## The early stop of a sorted run -/

/-- When every row of a run's prefix is at or before every unread row, the prefix is the page. -/
theorem prefix_page (count : Nat) (run unread : List Row) (arranged : run.Pairwise fun a b => order.le a b = true)
    (enough : count ≤ run.length) (before : ∀ x ∈ run.take count, ∀ y ∈ unread, order.le x y = true) :
    ((run ++ unread).mergeSort order.le).take count = run.take count := by
  have parts := arranged
  rw [← List.take_append_drop count run] at parts
  have parts := List.pairwise_append.mp parts
  have rows : run.take count ++ (run.drop count ++ unread) = run ++ unread := by
    rw [← List.append_assoc, List.take_append_drop]
  have split : run.take count ++ (run.drop count ++ unread).mergeSort order.le =
      (run ++ unread).mergeSort order.le := by
    apply sorted_is_sort order
    · refine List.pairwise_append.mpr ⟨parts.1, List.pairwise_mergeSort order.trans order.total _, ?_⟩
      intro x hx y hy
      rcases List.mem_append.mp ((List.mergeSort_perm _ order.le).mem_iff.mp hy) with hy | hy
      · exact parts.2.2 x hx y hy
      · exact before x hx y hy
    · rw [← rows]
      exact (List.mergeSort_perm _ order.le).append_left _
  have length : (run.take count).length = count := by
    rw [List.length_take]
    exact Nat.min_eq_left enough
  rw [← split, List.take_append_of_le_length (Nat.le_of_eq length.symm), List.take_take, Nat.min_self]

private theorem take_through : ∀ (l : List Row) (k : Nat) (x : Row), l[k]? = some x → l.take (k + 1) = l.take k ++ [x]
  | [], _, _, h => by simp at h
  | a :: _, 0, x, h => by
    have e : a = x := Option.some.inj h
    rw [e]
    rfl
  | a :: l, k + 1, x, h => by
    show a :: l.take (k + 1) = a :: (l.take k ++ [x])
    rw [take_through l k x h]

open RTDB.Query.RankCutoff in
/-- The decision Rust takes is sound: when the run may consult the bound and its cutoff row precedes it, no unread row
can enter the page.

`key` is the first sort key, compared in the sort's direction, and `tie` says the sort breaks its ties by `_iid`.
`bounded` is what the order bound claims of the unread input, and `byKey` and `byIid` that the sort starts with these
keys. -/
theorem cutoff_page {κ : Type} (cmp : κ → κ → Ordering) [Std.TransCmp cmp] (key : Row → κ) (iid : Row → Nat)
    (descending tie : Bool) (byKey : ∀ x y, cmp (key x) (key y) = .lt → order.le x y = true)
    (byIid : tie = true → ∀ x y, cmp (key x) (key y) = .eq → iidBefore descending (iid x) (iid y) →
      order.le x y = true)
    (boundKey : κ) (boundIid : Option Nat) (run unread : List Row)
    (bounded : ∀ y ∈ unread, cmp boundKey (key y) = .lt ∨
      (cmp boundKey (key y) = .eq ∧ ∀ b, boundIid = some b → iid y = b ∨ iidBefore descending b (iid y)))
    (arranged : run.Pairwise fun a b => order.le a b = true)
    (directionsAgree comparable : Bool) (limit : Nat) (row : Row)
    (consult : mayConsult directionsAgree comparable limit run.length) (cutoffRow : run[limit - 1]? = some row)
    (stops : rowBefore descending (cmp (key row) boundKey) (if tie then some (iid row) else none) boundIid) :
    ((run ++ unread).mergeSort order.le).take limit = run.take limit := by
  have later : ∀ y ∈ unread, order.le row y = true := by
    intro y hy
    cases c : cmp (key row) boundKey with
    | lt =>
      apply byKey
      apply Std.TransCmp.lt_of_lt_of_isLE c
      rcases bounded y hy with below | ⟨level, _⟩
      · exact congrArg Ordering.isLE below
      · exact congrArg Ordering.isLE level
    | eq =>
      rw [c] at stops
      obtain ⟨r, b, isRow, isBound, _, excludes⟩ :=
        an_iid_bound_excludes_every_later_row_at_its_key descending _ boundIid stops
      have aligned : cmp (key row) (key y) = cmp boundKey (key y) := Std.TransCmp.congr_left c
      rcases bounded y hy with below | ⟨level, ids⟩
      · exact byKey row y (aligned.trans below)
      · cases tie with
        | false => exact absurd (show (none : Option Nat) = some r from isRow) (by simp)
        | true =>
          have e : iid row = r := Option.some.inj isRow
          apply byIid rfl row y (aligned.trans level)
          rw [e]
          exact excludes (iid y) (ids b isBound)
    | gt =>
      rw [c] at stops
      exact absurd stops (a_later_key_never_stops descending _ boundIid)
  cases limit with
  | zero => exact absurd consult (an_empty_limit_never_consults directionsAgree comparable run.length)
  | succ k =>
    obtain ⟨_, within⟩ := consult
    have through : run.take (k + 1) = run.take k ++ [row] := take_through run k row cutoffRow
    apply prefix_page order (k + 1) run unread arranged within
    intro x hx y hy
    have upTo : (run.take k ++ [row]).Pairwise fun a b => order.le a b = true := by
      rw [← through]
      exact arranged.sublist (List.take_sublist _ _)
    rw [through] at hx
    rcases List.mem_append.mp hx with hx | hx
    · exact order.trans x row y ((List.pairwise_append.mp upTo).2.2 x hx row List.mem_cons_self) (later y hy)
    · rw [List.mem_singleton.mp hx]
      exact later y hy

end Sorting

#print axioms sorted_trans
#print axioms claim_covers
#print axioms the_kept_key_is_least
#print axioms a_range_ranks_every_admitted_row
#print axioms a_narrower_range_loses_a_row
#print axioms recheck
#print axioms nominated
#print axioms skipped_pages
#print axioms Exact.both
#print axioms range_exact
#print axioms range_exact_mirrored
#print axioms window_exact
#print axioms range_page
#print axioms sort_same
#print axioms sort_where
#print axioms ordered_index_page
#print axioms prefix_page
#print axioms cutoff_page

end RTDB.Query.IndexBounds
