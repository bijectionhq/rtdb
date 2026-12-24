import RTDB.Query.Semantics

set_option autoImplicit false

/-!
# A dependent plan as a join

An apply evaluates its dependent plan for each input row (`Semantics.applyAnswer`). Rust `rtdb-plan` `rules::decorrelate`
has one rule for each shape of dependent plan. Here is what each owes: the same rows, each the same number of times and in
the same order, and the same refusal of a second dependent row.

The dependent plan is `select (on a) r`: rows `r` that read no parameter of the apply, behind the correlated selection `on`.
Where `on` is always true, the dependent plan reads no parameter at all (rule 1, `uncorrelated`).

* `apply_is_join`: an apply of each kind that emits no truth is the join of its kind (rule 2, `lateral`, `scalar_single`).
  An outer apply gives NULL where the dependent plan has no row, and a scalar one refuses two.
* `exists_is_mark`, `in_is_mark`: the mark of `EXISTS` and of `IN` (`exists_mark`, `apply_mark`, `mark_as_join`).
  `selected_in_is_semi` and `selected_not_in_is_anti` are the joins that a selection on the mark becomes (`exists_join`,
  `mark_apply_join`). `ANY` and `ALL` come as a case over two counts, which `counted_mark_is_mark` proves to be the mark,
  so `selected_quantified_is_semi` and `selected_not_quantified_is_anti` give the same joins (`quantified_join`).
* `a_selection_leaves_an_inner_apply`, `a_projection_leaves_an_inner_apply`: rules 3 and 4 (`peel_inner`).
* `a_projection_leaves_an_outer_apply`: a computed column stays NULL for a row without a match (`_dep_countable`).
* `an_aggregate_is_one_row`, `aggregate_apply_is_grouped_join`: rule 9 (`ungrouped_aggregate`). A count over nothing is
  that of the empty input, and the row stays. `Semantics.apply_groups` is rule 8 (`grouped_lateral`).
* `a_collection_joins_its_groups`: the rows are collected by key before the join (`keyed_collection`).

`Semantics.selection_on_apply_input` and `selection_on_apply_dependent` are the laws of `select_beneath_apply`.
That a rule builds the plan of its law, and that no expression fails that did not, is by reading and by test.
-/

namespace RTDB.Query.Apply

open RTDB.Query.Relational
open RTDB.Query.OuterJoin (leftJoin matchFor semiJoin antiJoin matched ApplyKind)
open RTDB.Query.Semantics

section Rows

variable {κ β γ σ τ : Type}

/-- What an apply emits beside its input row: a dependent row or none, and a truth. -/
abbrev Cell (β : Type) := Option β × Truth

private theorem cells_of (cells : κ → List σ) (found : κ → List τ) (f : κ → τ → σ)
    (each : ∀ a, cells a = (found a).map (f a)) :
    ∀ l : List κ, applied cells l = (applied found l).map fun x => (x.1, f x.1 x.2)
  | [] => rfl
  | a :: l => by
    have rest := cells_of cells found f each l
    show ((cells a).map fun c => (a, c)) ++ applied cells l =
      (((found a).map fun b => (a, b)) ++ applied found l).map fun x => (x.1, f x.1 x.2)
    rw [List.map_append, rest, each a, List.map_map, List.map_map]
    rfl

private theorem kept_rows (keep : κ → Bool) (cell : σ) :
    ∀ l : List κ, applied (fun a => if keep a = true then [cell] else []) l = (l.filter keep).map fun a => (a, cell)
  | [] => rfl
  | a :: l => by
    have rest := kept_rows keep cell l
    show ((if keep a = true then [cell] else []).map fun c => (a, c)) ++
      applied (fun a => if keep a = true then [cell] else []) l = _
    rw [rest, List.filter_cons]
    cases keep a <;> rfl

private theorem one_cell (cell : κ → σ) : ∀ l : List κ, applied (fun a => [cell a]) l = l.map fun a => (a, cell a)
  | [] => rfl
  | a :: l => congrArg ((a, cell a) :: ·) (one_cell cell l)

private theorem takes_all (kind : ApplyKind) (all : kind.refuses = false) (source : κ → List β) (truth : κ → Truth)
    (l : List κ) :
    applyAnswer kind source truth l = some (applied (fun a => applyCells kind (source a) (truth a)) l) := by
  unfold applyAnswer
  rw [all, Bool.false_and]
  exact ite_eq_right Bool.false_ne_true

private theorem takes_one (kind : ApplyKind) (one : kind.refuses = true) (source : κ → List β) (truth : κ → Truth)
    (l : List κ) :
    applyAnswer kind source truth l = if (l.any fun a => decide (1 < (source a).length)) = true then none
      else some (applied (fun a => applyCells kind (source a) (truth a)) l) := by
  unfold applyAnswer
  rw [one, Bool.true_and]

/-- A cross apply over a correlated selection is the inner join. -/
theorem applied_is_join (on : κ → β → Truth) (r : List β) :
    ∀ l : List κ, applied (fun a => select (on a) r) l = join (fun x => on x.1 x.2) l r
  | [] => rfl
  | a :: l => by
    have rest := applied_is_join on r l
    have mine : select (fun x : κ × β => on x.1 x.2) (r.map fun b => (a, b)) = (select (on a) r).map fun b => (a, b) :=
      RTDB.Query.Operators.select_project (fun x : κ × β => on x.1 x.2) (fun b => (a, b)) r
    show ((select (on a) r).map fun b => (a, b)) ++ applied (fun a => select (on a) r) l =
      select (fun x : κ × β => on x.1 x.2) ((r.map fun b => (a, b)) ++ cross l r)
    rw [select_append, mine, rest]
    rfl

private theorem left_cells (on : κ → β → Truth) (r : List β) (a : κ) (t : Truth) :
    applyCells .left (select (on a) r) t = (matchFor on a r).map fun b => (b, (none : Truth)) := by
  show applyCells .left (r.filter fun b => RTDB.Query.OuterJoin.accepts (on a b)) t = _
  unfold matchFor
  cases r.filter fun b => RTDB.Query.OuterJoin.accepts (on a b) with
  | nil => rfl
  | cons head rest =>
    show List.map (fun b => (some b, (none : Truth))) (head :: rest) =
      List.map (fun b => (b, (none : Truth))) (List.map some (head :: rest))
    rw [List.map_map]
    rfl

private theorem nothing_selected (on : κ → β → Truth) (a : κ) (r : List β) :
    (select (on a) r).isEmpty = !matched on a r := by
  show (r.filter fun b => admits (on a b)).isEmpty = !(r.any fun b => admits (on a b))
  induction r with
  | nil => rfl
  | cons b rest ih =>
    rw [List.filter_cons, List.any_cons]
    cases admits (on a b) with
    | true => rfl
    | false => exact ih

/-- Whether an input row has two dependent rows, which a single and a scalar apply refuse. -/
def second (on : κ → β → Truth) (l : List κ) (r : List β) : Bool := l.any fun a => decide (1 < (select (on a) r).length)

/-- The answer of the join that each kind of apply becomes. -/
def joinAnswer (kind : ApplyKind) (on : κ → β → Truth) (l : List κ) (r : List β) : Option (List (κ × Cell β)) :=
  match kind with
  | .inner => some ((join (fun x => on x.1 x.2) l r).map fun x => (x.1, some x.2, none))
  | .semi => some ((semiJoin on l r).map fun a => (a, none, none))
  | .anti => some ((antiJoin on l r).map fun a => (a, none, none))
  | .single => if second on l r = true then none else some ((leftJoin on l r).map fun x => (x.1, x.2, none))
  | .scalar => if second on l r = true then none else some ((leftJoin on l r).map fun x => (x.1, x.2, none))
  | _ => some ((leftJoin on l r).map fun x => (x.1, x.2, none))

/-- The kinds that emit no truth and read one dependent plan as written. -/
def joins : ApplyKind → Bool
  | .inner => true
  | .left => true
  | .single => true
  | .scalar => true
  | .semi => true
  | .anti => true
  | _ => false

private theorem outer_rows (on : κ → β → Truth) (truth : κ → Truth) (l : List κ) (r : List β) :
    applied (fun a => applyCells .left (select (on a) r) (truth a)) l =
      (leftJoin on l r).map fun x => (x.1, x.2, none) :=
  cells_of _ (fun a => matchFor on a r) (fun _ b => (b, none)) (fun a => left_cells on r a (truth a)) l

/-- Rules 1 and 2. -/
theorem apply_is_join (kind : ApplyKind) (allowed : joins kind = true) (on : κ → β → Truth) (truth : κ → Truth)
    (l : List κ) (r : List β) :
    applyAnswer kind (fun a => select (on a) r) truth l = joinAnswer kind on l r := by
  cases kind with
  | inner =>
    have rows : applied (fun a => applyCells .inner (select (on a) r) (truth a)) l =
        (applied (fun a => select (on a) r) l).map fun x => (x.1, some x.2, none) :=
      cells_of _ (fun a => select (on a) r) (fun _ b => (some b, none)) (fun _ => rfl) l
    rw [applied_is_join on r l] at rows
    exact (takes_all .inner rfl _ _ _).trans (congrArg some rows)
  | left => exact (takes_all .left rfl _ _ _).trans (congrArg some (outer_rows on truth l r))
  | single =>
    exact (takes_one .single rfl _ _ _).trans
      (congrArg (fun rows => if second on l r = true then none else some rows) (outer_rows on truth l r))
  | scalar =>
    exact (takes_one .scalar rfl _ _ _).trans
      (congrArg (fun rows => if second on l r = true then none else some rows) (outer_rows on truth l r))
  | semi =>
    have cells : (fun a => applyCells .semi (select (on a) r) (truth a)) =
        fun a => if matched on a r = true then [((none : Option β), (none : Truth))] else [] := funext fun a => by
      show (if (select (on a) r).isEmpty = true then [] else [((none : Option β), (none : Truth))]) = _
      rw [nothing_selected]
      cases matched on a r <;> rfl
    exact (takes_all .semi rfl _ _ _).trans (congrArg some
      ((congrArg (fun cells => applied cells l) cells).trans (kept_rows (fun a => matched on a r) _ l)))
  | anti =>
    have cells : (fun a => applyCells .anti (select (on a) r) (truth a)) =
        fun a => if (!matched on a r) = true then [((none : Option β), (none : Truth))] else [] := funext fun a => by
      show (if (select (on a) r).isEmpty = true then [((none : Option β), (none : Truth))] else []) = _
      rw [nothing_selected]
    exact (takes_all .anti rfl _ _ _).trans (congrArg some
      ((congrArg (fun cells => applied cells l) cells).trans (kept_rows (fun a => !matched on a r) _ l)))
  | mark => exact nomatch allowed
  | present => exact nomatch allowed
  | pull => exact nomatch allowed
  | pullMany => exact nomatch allowed
  | leftUnnest => exact nomatch allowed

/-- An outer apply whose dependent plan has no row keeps each input row once, beside NULL. -/
theorem an_empty_dependent_keeps_the_input (truth : κ → Truth) (l : List κ) :
    applyAnswer .left (fun _ => ([] : List β)) truth l = some (l.map fun a => (a, none, none)) :=
  (takes_all .left rfl _ _ _).trans (congrArg some (one_cell (fun _ => ((none : Option β), (none : Truth))) l))

/-! ## Marks -/

private theorem matched_where (p c : κ → β → Truth) (a : κ) (r : List β) :
    matched c a (select (p a) r) = matched (fun a b => conj (p a b) (c a b)) a r := by
  show (r.filter fun b => admits (p a b)).any (fun b => admits (c a b)) = r.any fun b => admits (conj (p a b) (c a b))
  rw [List.any_filter]
  exact congrArg (fun test => r.any test) (funext fun b => (admits_conj (p a b) (c a b)).symm)

/-- `EXISTS` is the mark of the correlated selection, tested for true. -/
theorem exists_is_mark (on : κ → β → Truth) (truth : κ → Truth) (l : List κ) (r : List β) :
    applyAnswer .present (fun a => select (on a) r) truth l =
      some ((markJoin on l r).map fun x => (x.1, none, some (admits x.2))) := by
  have cells : (fun a => applyCells .present (select (on a) r) (truth a)) =
      fun a => [((none : Option β), some (admits (markOf on a r)))] := funext fun a => by
    show [((none : Option β), some (!(select (on a) r).isEmpty))] = _
    rw [nothing_selected, admits_mark, Bool.not_not]
  refine (takes_all .present rfl _ _ _).trans (congrArg some ?_)
  unfold markJoin
  rw [List.map_map]
  exact (congrArg (fun cells => applied cells l) cells).trans (one_cell _ l)

/-- The mark of a column of truths. -/
def markOfColumn (truths : List Truth) : Truth := markOf (fun (_ : Unit) t => t) () truths

/-- The mark of a computed comparison is that of the rows that it is computed over. -/
theorem mark_of_comparisons (c : κ → β → Truth) (a : κ) : ∀ rows : List β, markOfColumn (rows.map (c a)) = markOf c a rows
  | [] => rfl
  | b :: rest => congrArg (disj (c a b)) (mark_of_comparisons c a rest)

/-- `IN`: the dependent plan computes the comparison `c` for the rows that its selection `p` keeps, and the apply emits the
mark of that column. It is the mark that the join takes of the comparison over the rows of its condition `p`, so the
condition stays apart from the comparison. -/
theorem in_is_mark (p c : κ → β → Truth) (l : List κ) (r : List β) :
    applyAnswer .mark (fun a => (select (p a) r).map (c a)) (fun a => markOfColumn ((select (p a) r).map (c a))) l =
      some (l.map fun a => (a, none, markOf c a (select (p a) r))) := by
  have marks : (fun a => markOfColumn ((select (p a) r).map (c a))) = fun a => markOf c a (select (p a) r) :=
    funext fun a => mark_of_comparisons c a _
  rw [marks]
  exact (takes_all .mark rfl _ _ _).trans
    (congrArg some (one_cell (fun a => ((none : Option Truth), markOf c a (select (p a) r))) l))

/-- `CASE WHEN trues > 0 THEN true WHEN unknowns > 0 THEN null ELSE false END`. -/
def countCase : Nat → Nat → Truth
  | 0, 0 => some false
  | 0, _ + 1 => none
  | _ + 1, _ => some true

/-- What the SQL binder makes of a quantified comparison: the case over `count(*) FILTER (c IS TRUE)` and
`count(*) FILTER (c IS UNKNOWN)`. -/
def countedMark (truths : List Truth) : Truth :=
  countCase (truths.filter fun t => admits t).length (truths.filter fun t => t.isNone).length

private theorem case_true (n m : Nat) : countCase (n + 1) m = disj (some true) (countCase n m) := by
  cases n <;> cases m <;> rfl

private theorem case_unknown (n m : Nat) : countCase n (m + 1) = disj none (countCase n m) := by
  cases n <;> cases m <;> rfl

private theorem case_false (n m : Nat) : countCase n m = disj (some false) (countCase n m) := by
  cases n <;> cases m <;> rfl

/-- The case over the two counts is the mark. -/
theorem counted_mark_is_mark : ∀ truths : List Truth, countedMark truths = markOfColumn truths
  | [] => rfl
  | t :: rest => by
    have ih : countCase (rest.filter fun t => admits t).length (rest.filter fun t => t.isNone).length =
        markOfColumn rest := counted_mark_is_mark rest
    show countedMark (t :: rest) = disj t (markOfColumn rest)
    rw [← ih]
    rcases t with _ | (_ | _)
    · exact case_unknown _ _
    · exact case_false _ _
    · exact case_true _ _

/-- A selection on the mark is the semi join on the condition and the comparison. -/
theorem selected_in_is_semi (p c : κ → β → Truth) (l : List κ) (r : List β) :
    l.filter (fun a => admits (markOf c a (select (p a) r))) = semiJoin (fun a b => conj (p a b) (c a b)) l r :=
  List.filter_congr fun a _ => (admits_mark c a _).trans (matched_where p c a r)

/-- A selection on its negation is the anti join on the condition and `NOT (c IS FALSE)`. -/
theorem selected_not_in_is_anti (p c : κ → β → Truth) (l : List κ) (r : List β) :
    l.filter (fun a => admits (neg (markOf c a (select (p a) r)))) =
      antiJoin (fun a b => conj (p a b) (unlessFalse c a b)) l r :=
  List.filter_congr fun a _ => (admits_negated_mark c a _).trans (congrArg (!·) (matched_where p (unlessFalse c) a r))

private theorem counted_is_mark (p c : κ → β → Truth) (r : List β) (a : κ) :
    countedMark ((select (p a) r).map (c a)) = markOf c a (select (p a) r) :=
  (counted_mark_is_mark _).trans (mark_of_comparisons c a _)

/-- A selection on a quantified comparison is the same semi join. `an_aggregate_is_one_row` says that the apply emits the
case once for each input row. -/
theorem selected_quantified_is_semi (p c : κ → β → Truth) (l : List κ) (r : List β) :
    l.filter (fun a => admits (countedMark ((select (p a) r).map (c a)))) =
      semiJoin (fun a b => conj (p a b) (c a b)) l r :=
  (List.filter_congr fun a _ => congrArg admits (counted_is_mark p c r a)).trans (selected_in_is_semi p c l r)

/-- A selection on its negation is the same anti join. -/
theorem selected_not_quantified_is_anti (p c : κ → β → Truth) (l : List κ) (r : List β) :
    l.filter (fun a => admits (neg (countedMark ((select (p a) r).map (c a))))) =
      antiJoin (fun a b => conj (p a b) (unlessFalse c a b)) l r :=
  (List.filter_congr fun a _ => congrArg (fun t => admits (neg t)) (counted_is_mark p c r a)).trans
    (selected_not_in_is_anti p c l r)

/-! ## Selections and projections above the source -/

/-- Rule 3. -/
theorem a_selection_leaves_an_inner_apply (p : κ → β → Truth) (source : κ → List β) :
    ∀ l : List κ, applied (fun a => select (p a) (source a)) l = select (fun x => p x.1 x.2) (applied source l)
  | [] => rfl
  | a :: l => by
    have rest := a_selection_leaves_an_inner_apply p source l
    have mine : select (fun x : κ × β => p x.1 x.2) ((source a).map fun b => (a, b)) =
        (select (p a) (source a)).map fun b => (a, b) :=
      RTDB.Query.Operators.select_project (fun x : κ × β => p x.1 x.2) (fun b => (a, b)) (source a)
    show ((select (p a) (source a)).map fun b => (a, b)) ++ applied (fun a => select (p a) (source a)) l =
      select (fun x : κ × β => p x.1 x.2) (((source a).map fun b => (a, b)) ++ applied source l)
    rw [select_append, mine, rest]

/-- Rule 4. -/
theorem a_projection_leaves_an_inner_apply (f : κ → β → γ) (source : κ → List β) (l : List κ) :
    applied (fun a => (source a).map (f a)) l = (applied source l).map fun x => (x.1, f x.1 x.2) :=
  cells_of _ source f (fun _ => rfl) l

/-- Over an outer apply the computed column is NULL where there is no match, and is not computed there. -/
theorem a_projection_leaves_an_outer_apply (f : κ → β → γ) (on : κ → β → Truth) (truth : κ → Truth) (l : List κ)
    (r : List β) :
    applyAnswer .left (fun a => (select (on a) r).map (f a)) truth l =
      some ((leftJoin on l r).map fun x => (x.1, x.2.map (f x.1), none)) := by
  refine (takes_all .left rfl _ _ _).trans (congrArg some
    (cells_of _ (fun a => matchFor on a r) (fun a b => (b.map (f a), (none : Truth))) (fun a => ?_) l))
  show applyCells .left ((r.filter fun b => RTDB.Query.OuterJoin.accepts (on a b)).map (f a)) (truth a) = _
  unfold matchFor
  cases r.filter fun b => RTDB.Query.OuterJoin.accepts (on a b) with
  | nil => rfl
  | cons head rest =>
    show List.map (fun c => (some c, (none : Truth))) (List.map (f a) (head :: rest)) =
      List.map (fun b => (Option.map (f a) b, (none : Truth))) (List.map some (head :: rest))
    rw [List.map_map, List.map_map]
    rfl

/-! ## An aggregate without groups -/

/-- The kinds that rule 9 takes. -/
def aggregates : ApplyKind → Bool
  | .inner => true
  | .left => true
  | .single => true
  | .scalar => true
  | _ => false

/-- An aggregate without groups has one row for each input row, over no row too, so no kind drops or refuses any. -/
theorem an_aggregate_is_one_row (kind : ApplyKind) (allowed : aggregates kind = true) (value : κ → γ)
    (truth : κ → Truth) (l : List κ) :
    applyAnswer kind (fun a => [value a]) truth l = some (l.map fun a => (a, some (value a), none)) := by
  have no_second : (l.any fun a => decide (1 < [value a].length)) = false :=
    List.any_eq_false.mpr fun _ _ h => Nat.lt_irrefl 1 (of_decide_eq_true h)
  have rows := one_cell (fun a => (some (value a), (none : Truth))) l
  cases kind with
  | inner => exact (takes_all .inner rfl _ _ _).trans (congrArg some rows)
  | left => exact (takes_all .left rfl _ _ _).trans (congrArg some rows)
  | single =>
    rw [takes_one .single rfl, no_second, ite_eq_right Bool.false_ne_true]
    exact congrArg some rows
  | scalar =>
    rw [takes_one .scalar rfl, no_second, ite_eq_right Bool.false_ne_true]
    exact congrArg some rows
  | semi => exact nomatch allowed
  | anti => exact nomatch allowed
  | mark => exact nomatch allowed
  | present => exact nomatch allowed
  | pull => exact nomatch allowed
  | pullMany => exact nomatch allowed
  | leftUnnest => exact nomatch allowed

end Rows

section Groups

variable {κ β γ : Type} [DecidableEq κ]

/-- Rule 9: the left join grouped by the numbered input row, whose aggregates read the matched rows. -/
theorem aggregate_apply_is_grouped_join (kind : ApplyKind) (allowed : aggregates kind = true)
    (on : κ → β → Truth) (agg : List β → γ) (truth : κ → Truth) (l : List κ) (r : List β) (numbered : l.Nodup) :
    ∃ rows, applyAnswer kind (fun a => [agg (select (on a) r)]) truth l = some rows ∧
      Same .bag ((groups Prod.fst (fun pairs => agg (pairs.filterMap Prod.snd)) (leftJoin on l r)).map
        fun x => (x.1, some x.2, none)) rows := by
  refine ⟨_, an_aggregate_is_one_row kind allowed (fun a => agg (select (on a) r)) truth l, ?_⟩
  have grouped := map_same (fun x : κ × γ => (x.1, some x.2, (none : Truth))) (apply_aggregate on agg l r numbered)
  rw [List.map_map] at grouped
  exact grouped

private theorem distinct_of_one (k : κ) :
    ∀ rows : List κ, (∀ x ∈ rows, x = k) → rows ≠ [] → distinct rows = [k]
  | [], _, some_row => absurd rfl some_row
  | [x], all, _ => by
    rw [all x (List.mem_singleton.mpr rfl)]
    rfl
  | x :: y :: rest, all, _ => by
    have tail := distinct_of_one k (y :: rest) (fun z hz => all z (List.mem_cons_of_mem _ hz)) (List.cons_ne_nil _ _)
    have head : x = k := all x List.mem_cons_self
    rw [distinct_cons, tail, head, ite_eq_left (List.mem_singleton.mpr rfl)]

private theorem groups_of_one (key : β → κ) (agg : List β → γ) (k : κ) (mine : List β) (all : ∀ b ∈ mine, key b = k) :
    groups key agg mine = if mine.isEmpty = true then [] else [(k, agg mine)] := by
  cases mine with
  | nil => rfl
  | cons b rest =>
    have keys : distinct ((b :: rest).map key) = [k] := by
      refine distinct_of_one k _ (fun x hx => ?_) (List.cons_ne_nil _ _)
      obtain ⟨c, hc, e⟩ := List.mem_map.mp hx
      exact e.symm.trans (all c hc)
    have whole : (b :: rest).filter (fun c => decide (key c = k)) = b :: rest :=
      List.filter_eq_self.mpr fun c hc => decide_eq_true (all c hc)
    unfold groups
    rw [keys]
    show [(k, agg ((b :: rest).filter fun c => decide (key c = k)))] = [(k, agg (b :: rest))]
    rw [whole]

/-- The rows are collected by key first, and each input row finds the group of its key: the collection of the rows that
the correlated equality selects, or no group where it selects none. The caller reads that as NULL, or as the empty list of
`VEC_AGG`. -/
theorem a_collection_joins_its_groups (key : β → κ) (agg : List β → γ) (k : κ) (r : List β) :
    Same .bag (select (fun g : κ × γ => some (decide (g.1 = k))) (groups key agg r))
      (if (r.filter fun b => decide (key b = k)).isEmpty = true then []
        else [(k, agg (r.filter fun b => decide (key b = k)))]) := by
  rw [← groups_of_one key agg k _ fun b hb => of_decide_eq_true (List.mem_filter.mp hb).2]
  exact having_key key agg (fun x => some (decide (x = k))) r

end Groups

/-! ## Controls -/

/-- An inner join in the place of an outer apply loses the row without a match. -/
theorem an_inner_join_is_no_outer_apply :
    applyAnswer .left (fun _ : Unit => ([] : List Unit)) (fun _ => none) [()] = some [((), none, none)] ∧
      joinAnswer .inner (fun _ _ => some true) [()] ([] : List Unit) = some [] := ⟨rfl, rfl⟩

/-- A left join in the place of a scalar apply answers where the apply refuses a second row. -/
theorem a_left_join_is_no_scalar_apply :
    applyAnswer .scalar (fun _ : Unit => [(), ()]) (fun _ => none) [()] = none ∧
      (joinAnswer .left (fun _ _ => some true) [()] [(), ()]).isSome = true := ⟨rfl, rfl⟩

/-- The condition of `IN` is no part of its comparison. A candidate that the condition leaves unknown is no candidate, and
the mark is false. As a conjunct of the comparison it makes the mark unknown, and `NOT IN` loses the row. -/
theorem a_condition_is_no_comparison :
    markOf (fun (_ _ : Unit) => some true) () (select (fun _ => (none : Truth)) [()]) = some false ∧
      markOf (fun (_ _ : Unit) => conj none (some true)) () [()] = none := ⟨rfl, by decide⟩

/-- A constant column of the dependent plan has a value above the join for a row without a match, and NULL behind the
marker. -/
theorem an_unmarked_column_fills_the_row :
    (leftJoin (fun (_ _ : Unit) => some false) [()] [()]).map (fun x => (x.1, x.2.map fun _ => 7)) = [((), none)] ∧
      (leftJoin (fun (_ _ : Unit) => some false) [()] [()]).map (fun x => (x.1, some 7)) = [((), some 7)] := ⟨rfl, rfl⟩

#print axioms apply_is_join
#print axioms an_empty_dependent_keeps_the_input
#print axioms exists_is_mark
#print axioms in_is_mark
#print axioms counted_mark_is_mark
#print axioms selected_quantified_is_semi
#print axioms selected_not_quantified_is_anti
#print axioms selected_in_is_semi
#print axioms selected_not_in_is_anti
#print axioms a_selection_leaves_an_inner_apply
#print axioms a_projection_leaves_an_inner_apply
#print axioms a_projection_leaves_an_outer_apply
#print axioms an_aggregate_is_one_row
#print axioms aggregate_apply_is_grouped_join
#print axioms a_collection_joins_its_groups
#print axioms an_inner_join_is_no_outer_apply
#print axioms a_left_join_is_no_scalar_apply
#print axioms a_condition_is_no_comparison
#print axioms an_unmarked_column_fills_the_row

end RTDB.Query.Apply
