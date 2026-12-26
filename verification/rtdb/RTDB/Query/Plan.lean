import RTDB.Query.IndexBounds
import RTDB.Query.Splits

set_option autoImplicit false

/-!
# What a whole plan answers

A query has several allowed answers: without `ORDER BY` its rows come in any order, and a `LIMIT` over such rows may keep
any of them. So a plan denotes the set of its allowed answers, `Allows q out`, and not one list.

* `Refines new old` says that every answer `new` allows is one that `old` allows. It is the correctness of a rewrite, and
  every operator carries it (`refines_*`), so a rewrite holds anywhere in a plan.
* `Rule` lists the rewrites. Each constructor is one rewrite with its side conditions, and `rule_refines` proves each.
  `Rewrites` applies them anywhere and in any number, and `rewrites_refine` is the correctness of the whole optimizer.
* `Physical` is what the executor runs: an index range with a recheck, a hash join with its build side and its pieces, a
  spilled join with its parts, a sort, and one list operator for each of the rest. `run` is the list it emits, and
  `run_is_allowed` says that the list is an allowed answer of the plan it implements.
* `the_executed_plan_answers_the_query` joins the two.

The rows are of one type and each operator reads whole rows, so `Join.make` builds an output row from the two sides, where
an absent side is NULL. `Allows` takes scalar evaluation as total, as in `Semantics`. `Failures.Step` has the same rules
over predicates, conditions and projections that can fail, with what each asks of them, and `Failures.step_faithful` proves
that a rewritten plan fails only if its query could. The section on predicates that can fail has the reason for one move.
Verus area `selection_step` proves the same of the Rust decision, `selection_step::moves_below`. That each rule of
`rules.rs` asks it is by reading and by test.
-/

namespace RTDB.Query.Plan

open RTDB.Query.Relational
open RTDB.Query.OuterJoin (JoinKind)
open RTDB.Query.Semantics

variable {Row : Type} [DecidableEq Row]

/-! ## Logical plans -/

/-- A join: which rows it emits, its condition, and the output row of a pair. -/
structure Join (Row : Type) where
  kind : JoinKind
  on : Row → Row → Truth
  make : Option Row × Option Row → Row

/-- A grouping: the key of a row, the aggregate of a group, and the output row. The aggregate reads its rows in no
order. -/
structure Grouping (Row : Type) where
  key : Row → Row
  aggregate : List Row → Row
  make : Row × Row → Row
  free : RowOrderFree aggregate

/-- An aggregate of the whole input, which gives one row even over no rows. -/
structure Total (Row : Type) where
  aggregate : List Row → Row
  free : RowOrderFree aggregate

/-- `INTERSECT` and `EXCEPT`, with `ALL` or without. -/
inductive SetOperator where
  | intersect
  | intersectAll
  | except
  | exceptAll

def SetOperator.rows : SetOperator → List Row → List Row → List Row
  | .intersect, l, r => Semantics.intersect l r
  | .intersectAll, l, r => Semantics.intersectAll l r
  | .except, l, r => Semantics.except l r
  | .exceptAll, l, r => Semantics.exceptAll l r

/-- The logical operators. `rows` is a stored table or a list of literals, and `expand` is `UNNEST` or a correlated
subquery whose rows depend on the outer row alone. -/
inductive Logical (Row : Type) where
  | rows (stored : List Row)
  | select (p : Row → Truth) (input : Logical Row)
  | project (f : Row → Row) (input : Logical Row)
  | expand (source : Row → List Row) (input : Logical Row)
  | join (j : Join Row) (left right : Logical Row)
  | append (left right : Logical Row)
  | set (op : SetOperator) (left right : Logical Row)
  | distinct (input : Logical Row)
  | group (g : Grouping Row) (input : Logical Row)
  | total (t : Total Row) (input : Logical Row)
  | sort (le : Row → Row → Bool) (input : Logical Row)
  | slice (offset : Nat) (fetch : Option Nat) (input : Logical Row)

/-- `out` is an allowed answer. A selection, a projection and a slice keep the order of their input, a sort fixes it as
far as its keys do, and any other operator promises none. -/
def Allows : Logical Row → List Row → Prop
  | .rows stored, out => out.Perm stored
  | .select p q, out => ∃ x, Allows q x ∧ out = Relational.select p x
  | .project f q, out => ∃ x, Allows q x ∧ out = x.map f
  | .expand source q, out => ∃ x, Allows q x ∧ out.Perm (x.flatMap source)
  | .join j l r, out => ∃ x y, Allows l x ∧ Allows r y ∧ out.Perm ((joined j.kind j.on x y).map j.make)
  | .append l r, out => ∃ x y, Allows l x ∧ Allows r y ∧ out.Perm (x ++ y)
  | .set op l r, out => ∃ x y, Allows l x ∧ Allows r y ∧ out.Perm (op.rows x y)
  | .distinct q, out => ∃ x, Allows q x ∧ out.Perm (Semantics.distinct x)
  | .group g q, out => ∃ x, Allows q x ∧ out.Perm ((groups g.key g.aggregate x).map g.make)
  | .total t q, out => ∃ x, Allows q x ∧ out = [t.aggregate x]
  | .sort le q, out => ∃ x, Allows q x ∧ out.Perm x ∧ out.Pairwise fun a b => le a b = true
  | .slice offset fetch q, out => ∃ x, Allows q x ∧ out = Semantics.slice offset fetch x

/-! ## A rewrite may be made anywhere -/

/-- Every answer that `new` allows is one that `old` allows. -/
def Refines (new old : Logical Row) : Prop := ∀ out, Allows new out → Allows old out

theorem Refines.refl (q : Logical Row) : Refines q q := fun _ h => h

theorem Refines.trans {a b c : Logical Row} (h : Refines a b) (k : Refines b c) : Refines a c :=
  fun out allowed => k out (h out allowed)

theorem refines_select (p : Row → Truth) {a b : Logical Row} (h : Refines a b) :
    Refines (.select p a) (.select p b) := fun _ ⟨x, hx, e⟩ => ⟨x, h x hx, e⟩

theorem refines_project (f : Row → Row) {a b : Logical Row} (h : Refines a b) :
    Refines (.project f a) (.project f b) := fun _ ⟨x, hx, e⟩ => ⟨x, h x hx, e⟩

theorem refines_expand (source : Row → List Row) {a b : Logical Row} (h : Refines a b) :
    Refines (.expand source a) (.expand source b) := fun _ ⟨x, hx, e⟩ => ⟨x, h x hx, e⟩

theorem refines_join (j : Join Row) {a a' b b' : Logical Row} (h : Refines a a') (k : Refines b b') :
    Refines (.join j a b) (.join j a' b') := fun _ ⟨x, y, hx, hy, e⟩ => ⟨x, y, h x hx, k y hy, e⟩

theorem refines_append {a a' b b' : Logical Row} (h : Refines a a') (k : Refines b b') :
    Refines (.append a b) (.append a' b') := fun _ ⟨x, y, hx, hy, e⟩ => ⟨x, y, h x hx, k y hy, e⟩

theorem refines_set (op : SetOperator) {a a' b b' : Logical Row} (h : Refines a a') (k : Refines b b') :
    Refines (.set op a b) (.set op a' b') := fun _ ⟨x, y, hx, hy, e⟩ => ⟨x, y, h x hx, k y hy, e⟩

theorem refines_distinct {a b : Logical Row} (h : Refines a b) : Refines (.distinct a) (.distinct b) :=
  fun _ ⟨x, hx, e⟩ => ⟨x, h x hx, e⟩

theorem refines_group (g : Grouping Row) {a b : Logical Row} (h : Refines a b) : Refines (.group g a) (.group g b) :=
  fun _ ⟨x, hx, e⟩ => ⟨x, h x hx, e⟩

theorem refines_total (t : Total Row) {a b : Logical Row} (h : Refines a b) : Refines (.total t a) (.total t b) :=
  fun _ ⟨x, hx, e⟩ => ⟨x, h x hx, e⟩

theorem refines_sort (le : Row → Row → Bool) {a b : Logical Row} (h : Refines a b) :
    Refines (.sort le a) (.sort le b) := fun _ ⟨x, hx, e⟩ => ⟨x, h x hx, e⟩

theorem refines_slice (offset : Nat) (fetch : Option Nat) {a b : Logical Row} (h : Refines a b) :
    Refines (.slice offset fetch a) (.slice offset fetch b) := fun _ ⟨x, hx, e⟩ => ⟨x, h x hx, e⟩

/-! ## Answers in another order

An operator that keeps the order of its input still has every order of its answer where the input has every order. -/

omit [DecidableEq Row] in
/-- Every order of a selection's answer is the selection of some order of its input. -/
theorem select_reorders (p : Row → Truth) {rows out : List Row} (h : out.Perm (Relational.select p rows)) :
    ∃ x : List Row, x.Perm rows ∧ out = Relational.select p x := by
  refine ⟨out ++ rows.filter fun r => !admits (p r), ?_, ?_⟩
  · exact (h.append_right _).trans (List.filter_append_perm (fun r => admits (p r)) rows)
  · have all : Relational.select p out = out := List.filter_eq_self.mpr fun r m =>
      (List.mem_filter.mp (h.mem_iff.mp m)).2
    have none_left : Relational.select p (rows.filter fun r => !admits (p r)) = [] := by
      refine List.filter_eq_nil_iff.mpr fun r m => ?_
      have refused := (List.mem_filter.mp m).2
      simpa using refused
    show out = (out ++ rows.filter fun r => !admits (p r)).filter fun r => admits (p r)
    rw [List.filter_append]
    show out = Relational.select p out ++ Relational.select p (rows.filter fun r => !admits (p r))
    rw [all, none_left, List.append_nil]

omit [DecidableEq Row] in
/-- Every order of a projection's answer is the projection of some order of its input. -/
theorem map_reorders {α β : Type} (f : α → β) {out mid : List β} (h : out.Perm mid) :
    ∀ rows : List α, mid = rows.map f → ∃ x : List α, x.Perm rows ∧ out = x.map f := by
  induction h with
  | nil =>
    intro rows e
    cases rows with
    | nil => exact ⟨[], List.Perm.refl _, rfl⟩
    | cons a rows => simp at e
  | cons b _ ih =>
    intro rows e
    cases rows with
    | nil => simp at e
    | cons a rows =>
      simp only [List.map_cons, List.cons.injEq] at e
      obtain ⟨x, perm, same⟩ := ih rows e.2
      exact ⟨a :: x, perm.cons a, by rw [List.map_cons, ← same, e.1]⟩
  | swap b c l =>
    intro rows e
    cases rows with
    | nil => simp at e
    | cons a rows =>
      cases rows with
      | nil => simp at e
      | cons a' rows =>
        simp only [List.map_cons, List.cons.injEq] at e
        exact ⟨a' :: a :: rows, List.Perm.swap a a' rows, by simp only [List.map_cons, e.1, e.2.1, e.2.2]⟩
  | trans _ _ first second =>
    intro rows e
    obtain ⟨x, perm, same⟩ := second rows e
    obtain ⟨y, perm', same'⟩ := first x same
    exact ⟨y, perm'.trans perm, same'⟩

/-- Whether a plan promises no order: it allows an answer in every order. -/
def Unordered : Logical Row → Prop
  | .rows _ | .expand _ _ | .join _ _ _ | .append _ _ | .set _ _ _ | .distinct _ | .group _ _ | .total _ _ => True
  | .select _ q | .project _ q => Unordered q
  | .sort _ _ | .slice _ _ _ => False

theorem unordered_allows : ∀ (q : Logical Row), Unordered q → ∀ {out out' : List Row}, out'.Perm out →
    Allows q out → Allows q out'
  | .rows _, _, _, _, perm, h => perm.trans h
  | .expand _ _, _, _, _, perm, ⟨x, hx, e⟩ => ⟨x, hx, perm.trans e⟩
  | .join _ _ _, _, _, _, perm, ⟨x, y, hx, hy, e⟩ => ⟨x, y, hx, hy, perm.trans e⟩
  | .append _ _, _, _, _, perm, ⟨x, y, hx, hy, e⟩ => ⟨x, y, hx, hy, perm.trans e⟩
  | .set _ _ _, _, _, _, perm, ⟨x, y, hx, hy, e⟩ => ⟨x, y, hx, hy, perm.trans e⟩
  | .distinct _, _, _, _, perm, ⟨x, hx, e⟩ => ⟨x, hx, perm.trans e⟩
  | .group _ _, _, _, _, perm, ⟨x, hx, e⟩ => ⟨x, hx, perm.trans e⟩
  | .total _ _, _, _, _, perm, ⟨x, hx, e⟩ => ⟨x, hx, List.perm_singleton.mp (e ▸ perm)⟩
  | .select p q, free, _, _, perm, ⟨x, hx, e⟩ => by
    subst e
    obtain ⟨y, reordered, same⟩ := select_reorders p perm
    exact ⟨y, unordered_allows q free reordered hx, same⟩
  | .project f q, free, _, _, perm, ⟨x, hx, e⟩ => by
    subst e
    obtain ⟨y, reordered, same⟩ := map_reorders f perm x rfl
    exact ⟨y, unordered_allows q free reordered hx, same⟩

/-! ## The rewrites -/

/-- Each rewrite that the optimizer may make, with the conditions it must check. Rust `plan::rules::Rule` names the same
ones. -/
inductive Rule : Logical Row → Logical Row → Prop where
  /-- A selection on a column list that a projection copies reads the input. -/
  | selectBelowProject (p : Row → Truth) (f : Row → Row) (q : Logical Row) :
      Rule (.project f (.select (fun r => p (f r)) q)) (.select p (.project f q))
  /-- Two selections are one, and may be tested in either order. -/
  | mergeSelections (p p' : Row → Truth) (q : Logical Row) :
      Rule (.select (fun r => conj (p r) (p' r)) q) (.select p (.select p' q))
  | splitSelection (p p' : Row → Truth) (q : Logical Row) :
      Rule (.select p (.select p' q)) (.select (fun r => conj (p r) (p' r)) q)
  /-- A selection that reads the left columns of a join whose kind never makes them NULL (`join_push::selection_moves`). -/
  | selectBelowJoinLeft (j : Join Row) (allowed : j.kind.selectionMoves true = true) (p : Row → Truth)
      (own : Option Row → Truth) (reads : ∀ x, p (j.make x) = own x.1) (l r : Logical Row) :
      Rule (.join j (.select (fun a => own (some a)) l) r) (.select p (.join j l r))
  | selectBelowJoinRight (j : Join Row) (notSemi : j.kind ≠ .semi) (notAnti : j.kind ≠ .anti)
      (allowed : j.kind.selectionMoves false = true) (p : Row → Truth) (own : Option Row → Truth)
      (reads : ∀ x, p (j.make x) = own x.2) (l r : Logical Row) :
      Rule (.join j l (.select (fun b => own (some b)) r)) (.select p (.join j l r))
  /-- A conjunct of a join's condition that reads one side (`join_push::condition_moves`). -/
  | conditionIntoLeft (kind : JoinKind) (allowed : kind.conditionMoves true = true) (on : Row → Row → Truth)
      (p : Row → Truth) (make : Option Row × Option Row → Row) (l r : Logical Row) :
      Rule (.join ⟨kind, on, make⟩ (.select p l) r) (.join ⟨kind, fun a b => conj (on a b) (p a), make⟩ l r)
  | conditionIntoRight (kind : JoinKind) (allowed : kind.conditionMoves false = true) (on : Row → Row → Truth)
      (p : Row → Truth) (make : Option Row × Option Row → Row) (l r : Logical Row) :
      Rule (.join ⟨kind, on, make⟩ l (.select p r)) (.join ⟨kind, fun a b => conj (on a b) (p b), make⟩ l r)
  /-- A selection over the pairs of an inner join is part of its condition. -/
  | selectIntoCondition (on : Row → Row → Truth) (make : Option Row × Option Row → Row) (p : Row → Truth)
      (own : Row → Row → Truth) (reads : ∀ a b, p (make (some a, some b)) = own a b) (l r : Logical Row) :
      Rule (.join ⟨.inner, fun a b => conj (own a b) (on a b), make⟩ l r) (.select p (.join ⟨.inner, on, make⟩ l r))
  /-- A selection on the outer row of an expansion. -/
  | selectBelowExpand (source : Row → List Row) (p : Row → Truth) (own : Row → Truth)
      (reads : ∀ a, ∀ b ∈ source a, p b = own a) (q : Logical Row) :
      Rule (.expand source (.select own q)) (.select p (.expand source q))
  | selectBelowSort (le : Row → Row → Bool) (trans : ∀ a b c, le a b = true → le b c = true → le a c = true)
      (total : ∀ a b, (le a b || le b a) = true) (p : Row → Truth) (q : Logical Row) :
      Rule (.sort le (.select p q)) (.select p (.sort le q))
  | selectBelowAppend (p : Row → Truth) (l r : Logical Row) :
      Rule (.append (.select p l) (.select p r)) (.select p (.append l r))
  /-- A bound moves below a projection, to reach a sort. -/
  | sliceBelowProject (offset : Nat) (fetch : Option Nat) (f : Row → Row) (q : Logical Row) :
      Rule (.project f (.slice offset fetch q)) (.slice offset fetch (.project f q))
  /-- Two bounds are one (`row_need::bounds_fuse`). -/
  | fuseSlices (outer inner fetch count : Option Nat)
      (allowed : boundsFuse outer.isSome inner.isSome count.isSome = true) (q : Logical Row) :
      Rule (.slice ((outer.or inner).getD 0) fetch q) (.slice (outer.getD 0) fetch (.slice (inner.getD 0) count q))
  /-- A slice that skips no row and counts none, over which another slice can be fused. -/
  | sliceNothing (q : Logical Row) : Rule (.slice 0 none q) q
  /-- A predicate gives way to one that admits the same rows. -/
  | restateSelection (p p' : Row → Truth) (same : ∀ r, admits (p r) = admits (p' r)) (q : Logical Row) :
      Rule (.select p' q) (.select p q)
  | swapSelections (p p' : Row → Truth) (q : Logical Row) :
      Rule (.select p (.select p' q)) (.select p' (.select p q))
  | selectAll (p : Row → Truth) (all : ∀ r, admits (p r) = true) (q : Logical Row) : Rule q (.select p q)
  | selectNone (p : Row → Truth) (none : ∀ r, admits (p r) = false) (rows : List Row) :
      Rule (.rows []) (.select p (.rows rows))
  /-- A weaker selection below the projection drops only rows that the selection above refuses. -/
  | restrictBelowProject (p weaker : Row → Truth) (f : Row → Row)
      (kept : ∀ r, admits (p (f r)) = true → admits (weaker r) = true) (q : Logical Row) :
      Rule (.select p (.project f (.select weaker q))) (.select p (.project f q))
  /-- A selection over an inner join that says the same as one on each side, for the pairs the condition accepts. -/
  | selectBelowInner (on : Row → Row → Truth) (make : Option Row × Option Row → Row) (p left right : Row → Truth)
      (splits : ∀ a b, admits (on a b) = true →
        admits (p (make (some a, some b))) = (admits (left a) && admits (right b))) (l r : Logical Row) :
      Rule (.join ⟨.inner, on, make⟩ (.select left l) (.select right r)) (.select p (.join ⟨.inner, on, make⟩ l r))
  /-- The condition of a join gives way to one that accepts the same pairs. -/
  | restateCondition (kind : JoinKind) (on on' : Row → Row → Truth) (same : ∀ a b, admits (on a b) = admits (on' a b))
      (make : Option Row × Option Row → Row) (l r : Logical Row) :
      Rule (.join ⟨kind, on', make⟩ l r) (.join ⟨kind, on, make⟩ l r)
  /-- An inner join and a cross join under the same condition give the same rows. -/
  | crossIsInner (on : Row → Row → Truth) (make : Option Row × Option Row → Row) (l r : Logical Row) :
      Rule (.join ⟨.cross, on, make⟩ l r) (.join ⟨.inner, on, make⟩ l r)
  | innerIsCross (on : Row → Row → Truth) (make : Option Row × Option Row → Row) (l r : Logical Row) :
      Rule (.join ⟨.inner, on, make⟩ l r) (.join ⟨.cross, on, make⟩ l r)
  | joinComm (on : Row → Row → Truth) (make : Option Row × Option Row → Row) (l r : Logical Row) :
      Rule (.join ⟨.inner, fun b a => on a b, fun x => make (x.2, x.1)⟩ r l) (.join ⟨.inner, on, make⟩ l r)
  /-- Three inputs are joined from the other end, if both orders test the same and build the same row. -/
  | joinAssoc (first second first' second' : Row → Row → Truth) (make outer make' outer' : Option Row × Option Row → Row)
      (accepts : ∀ a b c, (admits (first a b) && admits (second (make (some a, some b)) c)) =
        (admits (first' b c) && admits (second' a (make' (some b, some c)))))
      (builds : ∀ a b c, outer' (some a, some (make' (some b, some c))) = outer (some (make (some a, some b)), some c))
      (l m r : Logical Row) :
      Rule (.join ⟨.inner, second', outer'⟩ l (.join ⟨.inner, first', make'⟩ m r))
        (.join ⟨.inner, second, outer⟩ (.join ⟨.inner, first, make⟩ l m) r)
  | fuseProjects (f g : Row → Row) (q : Logical Row) : Rule (.project (fun r => f (g r)) q) (.project f (.project g q))
  /-- Whether a row has a partner, as a selection: `member` says so of the row alone. -/
  | selectMembership (on : Row → Row → Truth) (make : Option Row × Option Row → Row) (member : Row → Truth)
      (list : List Row) (says : ∀ a, admits (member a) = RTDB.Query.OuterJoin.matched on a list) (l : Logical Row) :
      Rule (.project (fun a => make (some a, none)) (.select member l)) (.join ⟨.semi, on, make⟩ l (.rows list))
  /-- A `DISTINCT` over a `DISTINCT`. -/
  | distinctOnce (q : Logical Row) : Rule (.distinct q) (.distinct (.distinct q))

omit [DecidableEq Row] in
private theorem pairs_of (on : Row → Row → Truth) (make : Option Row × Option Row → Row) (r : List Row) :
    ∀ l : List Row, ((RTDB.Query.Relational.join (fun x : Row × Row => on x.1 x.2) l r).map
        fun x => (some x.1, some x.2)).map make =
      l.flatMap fun a => (r.filter fun b => admits (on a b)).map fun b => make (some a, some b)
  | [] => rfl
  | a :: l => by
    have rest := pairs_of on make r l
    unfold RTDB.Query.Relational.join at rest ⊢
    show List.map make (List.map _ (Relational.select _ (r.map (fun b => (a, b)) ++ cross l r))) = _
    rw [select_append, List.map_append, List.map_append, rest, List.flatMap_cons]
    congr 1
    unfold Relational.select
    rw [List.filter_map, List.map_map, List.map_map]
    rfl

omit [DecidableEq Row] in
/-- The rows of an inner join, input row by input row. -/
theorem inner_rows (on : Row → Row → Truth) (make : Option Row × Option Row → Row) (l r : List Row) :
    (joined .inner on l r).map make =
      l.flatMap fun a => (r.filter fun b => admits (on a b)).map fun b => make (some a, some b) :=
  pairs_of on make r l

private theorem filter_flatMap {γ δ : Type} (keep : δ → Bool) (f : γ → List δ) :
    ∀ l : List γ, (l.flatMap f).filter keep = l.flatMap fun a => (f a).filter keep
  | [] => rfl
  | a :: l => by rw [List.flatMap_cons, List.flatMap_cons, List.filter_append, filter_flatMap keep f l]

private theorem flatMap_filter {γ δ : Type} (keep : γ → Bool) (f : γ → List δ) :
    ∀ l : List γ, (l.filter keep).flatMap f = l.flatMap fun a => if keep a then f a else []
  | [] => rfl
  | a :: l => by
    rw [List.filter_cons, List.flatMap_cons, ← flatMap_filter keep f l]
    cases keep a <;> rfl

/-- `Rule new old`: the rewrite puts `new` in the place of `old`, and `new` allows no other answer. -/
theorem rule_refines {new old : Logical Row} (rule : Rule new old) : Refines new old := by
  cases rule with
  | selectBelowProject p f q =>
    rintro out ⟨x, ⟨y, hy, rfl⟩, rfl⟩
    exact ⟨y.map f, ⟨y, hy, rfl⟩, (RTDB.Query.Operators.select_project p f y).symm⟩
  | mergeSelections p p' q =>
    rintro out ⟨x, hx, rfl⟩
    refine ⟨_, ⟨x, hx, rfl⟩, ?_⟩
    unfold Relational.select
    rw [List.filter_filter]
    exact List.filter_congr fun r _ => admits_conj (p r) (p' r)
  | splitSelection p p' q =>
    rintro out ⟨_, ⟨x, hx, rfl⟩, rfl⟩
    refine ⟨x, hx, ?_⟩
    unfold Relational.select
    rw [List.filter_filter]
    exact List.filter_congr fun r _ => (admits_conj (p r) (p' r)).symm
  | selectBelowJoinLeft j allowed p own reads l r =>
    rintro out ⟨_, y, ⟨x, hx, rfl⟩, hy, perm⟩
    have moved : out.Perm (Relational.select p ((joined j.kind j.on x y).map j.make)) := by
      rw [RTDB.Query.Operators.select_project p j.make, funext reads]
      exact perm.trans ((selection_on_left j.kind allowed own j.on x y : List.Perm _ _).symm.map j.make)
    obtain ⟨z, reordered, same⟩ := select_reorders p moved
    exact ⟨z, ⟨x, y, hx, hy, reordered⟩, same⟩
  | selectBelowJoinRight j notSemi notAnti allowed p own reads l r =>
    rintro out ⟨x, _, hx, ⟨y, hy, rfl⟩, perm⟩
    have moved : out.Perm (Relational.select p ((joined j.kind j.on x y).map j.make)) := by
      rw [RTDB.Query.Operators.select_project p j.make, funext reads]
      exact perm.trans
        ((selection_on_right j.kind notSemi notAnti allowed own j.on x y : List.Perm _ _).symm.map j.make)
    obtain ⟨z, reordered, same⟩ := select_reorders p moved
    exact ⟨z, ⟨x, y, hx, hy, reordered⟩, same⟩
  | conditionIntoLeft kind allowed on p make l r =>
    rintro out ⟨_, y, ⟨x, hx, rfl⟩, hy, perm⟩
    exact ⟨x, y, hx, hy, perm.trans ((condition_on_left kind allowed p on x y : List.Perm _ _).symm.map make)⟩
  | conditionIntoRight kind allowed on p make l r =>
    rintro out ⟨x, _, hx, ⟨y, hy, rfl⟩, perm⟩
    exact ⟨x, y, hx, hy, perm.trans ((condition_on_right kind allowed p on x y : List.Perm _ _).symm.map make)⟩
  | selectIntoCondition on make p own reads l r =>
    rintro out ⟨x, y, hx, hy, perm⟩
    have moved : out.Perm (Relational.select p ((joined .inner on x y).map make)) := by
      rw [RTDB.Query.Operators.select_project p make]
      show out.Perm ((Relational.select (fun z => p (make z))
        ((RTDB.Query.Relational.join (fun z => on z.1 z.2) x y).map fun z => (some z.1, some z.2))).map make)
      rw [RTDB.Query.Operators.select_project (fun z => p (make z)) fun z : Row × Row => (some z.1, some z.2)]
      have one : Relational.select (fun z : Row × Row => p (make (some z.1, some z.2)))
          (RTDB.Query.Relational.join (fun z => on z.1 z.2) x y) =
            RTDB.Query.Relational.join (fun z => conj (own z.1 z.2) (on z.1 z.2)) x y := by
        unfold RTDB.Query.Relational.join Relational.select
        rw [List.filter_filter]
        refine List.filter_congr fun z _ => ?_
        show (admits (p (make (some z.1, some z.2))) && admits (on z.1 z.2)) = _
        rw [admits_conj, reads]
      rw [one]
      exact perm
    obtain ⟨z, reordered, same⟩ := select_reorders p moved
    exact ⟨z, ⟨x, y, hx, hy, reordered⟩, same⟩
  | selectBelowExpand source p own reads q =>
    rintro out ⟨_, ⟨x, hx, rfl⟩, perm⟩
    have moved : Relational.select p (x.flatMap source) = (Relational.select own x).flatMap source := by
      clear hx perm
      induction x with
      | nil => rfl
      | cons a x ih =>
        rw [List.flatMap_cons, select_append, ih]
        have head : Relational.select p (source a) = if admits (own a) then source a else [] := by
          cases h : admits (own a) with
          | true => exact List.filter_eq_self.mpr fun b hb => by rw [reads a b hb, h]
          | false => exact List.filter_eq_nil_iff.mpr fun b hb => by rw [reads a b hb, h]; decide
        rw [head]
        unfold Relational.select
        rw [List.filter_cons]
        cases admits (own a) <;> simp
    rw [← moved] at perm
    obtain ⟨z, reordered, same⟩ := select_reorders p perm
    exact ⟨z, ⟨x, hx, reordered⟩, same⟩
  | selectBelowSort le trans total p q =>
    rintro out ⟨_, ⟨x, hx, rfl⟩, perm, arranged⟩
    let z := (out ++ x.filter fun r => !admits (p r)).mergeSort le
    have rows : z.Perm x := (List.mergeSort_perm _ le).trans
      ((perm.append_right _).trans (List.filter_append_perm (fun r => admits (p r)) x))
    have inside : out.Sublist z := List.sublist_mergeSort trans total arranged (List.sublist_append_left _ _)
    have own : Relational.select p out = out := List.filter_eq_self.mpr fun r m =>
      (List.mem_filter.mp (perm.mem_iff.mp m)).2
    refine ⟨z, ⟨x, hx, rows, List.pairwise_mergeSort trans total _⟩, ?_⟩
    have kept : out.Sublist (Relational.select p z) := by
      have h := inside.filter fun r => admits (p r)
      rwa [show out.filter (fun r => admits (p r)) = out from own] at h
    exact kept.eq_of_length (perm.trans (rows.filter _).symm).length_eq
  | selectBelowAppend p l r =>
    rintro out ⟨_, _, ⟨x, hx, rfl⟩, ⟨y, hy, rfl⟩, perm⟩
    rw [← select_append] at perm
    obtain ⟨z, reordered, same⟩ := select_reorders p perm
    exact ⟨z, ⟨x, y, hx, hy, reordered⟩, same⟩
  | sliceBelowProject offset fetch f q =>
    rintro out ⟨_, ⟨x, hx, rfl⟩, rfl⟩
    exact ⟨x.map f, ⟨x, hx, rfl⟩, (slice_map f offset fetch x).symm⟩
  | fuseSlices outer inner fetch count allowed q =>
    rintro out ⟨x, hx, rfl⟩
    exact ⟨_, ⟨x, hx, rfl⟩, (fused_bounds outer inner fetch count allowed x).symm⟩
  | sliceNothing q =>
    rintro out ⟨x, hx, rfl⟩
    exact hx
  | restateSelection p p' same q =>
    rintro out ⟨x, hx, rfl⟩
    exact ⟨x, hx, List.filter_congr fun r _ => (same r).symm⟩
  | swapSelections p p' q =>
    rintro out ⟨_, ⟨x, hx, rfl⟩, rfl⟩
    refine ⟨_, ⟨x, hx, rfl⟩, ?_⟩
    unfold Relational.select
    rw [List.filter_filter, List.filter_filter]
    exact List.filter_congr fun r _ => Bool.and_comm _ _
  | selectAll p all q =>
    intro out h
    exact ⟨out, h, (List.filter_eq_self.mpr fun r _ => all r).symm⟩
  | selectNone p none rows =>
    intro out h
    have empty : out = [] := List.Perm.eq_nil h
    subst empty
    exact ⟨rows, List.Perm.refl _, (List.filter_eq_nil_iff.mpr fun r _ => by rw [none r]; decide).symm⟩
  | restrictBelowProject p weaker f kept q =>
    rintro out ⟨_, ⟨_, ⟨x, hx, rfl⟩, rfl⟩, rfl⟩
    refine ⟨x.map f, ⟨x, hx, rfl⟩, ?_⟩
    rw [RTDB.Query.Operators.select_project, RTDB.Query.Operators.select_project]
    unfold Relational.select
    rw [List.filter_filter]
    congr 1
    refine List.filter_congr fun r _ => ?_
    cases h : admits (p (f r)) with
    | false => rfl
    | true => rw [kept r h]; rfl
  | selectBelowInner on make p left right splits l r =>
    rintro out ⟨_, _, ⟨x, hx, rfl⟩, ⟨y, hy, rfl⟩, perm⟩
    have moved : (joined .inner on (Relational.select left x) (Relational.select right y)).map make =
        Relational.select p ((joined .inner on x y).map make) := by
      rw [inner_rows, inner_rows]
      unfold Relational.select
      rw [filter_flatMap, flatMap_filter]
      congr 1
      funext a
      rw [List.filter_map, List.filter_filter, List.filter_filter]
      cases h : admits (left a) with
      | false =>
        have none : (y.filter fun b => ((fun r => admits (p r)) ∘ fun b => make (some a, some b)) b && admits (on a b)) = [] :=
          List.filter_eq_nil_iff.mpr fun b _ => by
            show ¬ (admits (p (make (some a, some b))) && admits (on a b)) = true
            cases t : admits (on a b) with
            | false => simp
            | true => rw [splits a b t, h]; simp
        rw [none]
        rfl
      | true =>
        show List.map _ _ = List.map _ _
        congr 1
        refine List.filter_congr fun b _ => ?_
        show (admits (on a b) && admits (right b)) = (admits (p (make (some a, some b))) && admits (on a b))
        cases t : admits (on a b) with
        | false => simp
        | true => rw [splits a b t, h]; simp
    rw [moved] at perm
    obtain ⟨z, reordered, same⟩ := select_reorders p perm
    exact ⟨z, ⟨x, y, hx, hy, reordered⟩, same⟩
  | restateCondition kind on on' same make l r =>
    rintro out ⟨x, y, hx, hy, perm⟩
    refine ⟨x, y, hx, hy, ?_⟩
    rw [joined_accepts kind on on' same]
    exact perm
  | crossIsInner on make l r =>
    rintro out ⟨x, y, hx, hy, perm⟩
    exact ⟨x, y, hx, hy, perm⟩
  | innerIsCross on make l r =>
    rintro out ⟨x, y, hx, hy, perm⟩
    exact ⟨x, y, hx, hy, perm⟩
  | joinComm on make l r =>
    rintro out ⟨y, x, hy, hx, perm⟩
    refine ⟨x, y, hx, hy, perm.trans ?_⟩
    have swapped := (inner_comm (fun z : Row × Row => on z.1 z.2) x y : List.Perm _ _).map
      fun z : Row × Row => make (some z.2, some z.1)
    rw [List.map_map] at swapped
    show (((RTDB.Query.Relational.join (fun z : Row × Row => on z.2 z.1) y x).map
      fun z => (some z.1, some z.2)).map _).Perm (((RTDB.Query.Relational.join (fun z : Row × Row => on z.1 z.2) x y).map
        fun z => (some z.1, some z.2)).map make)
    rw [List.map_map, List.map_map]
    exact swapped.symm
  | joinAssoc first second first' second' make outer make' outer' accepts builds l m r =>
    rintro out ⟨x, mr, hx, ⟨y, z, hy, hz, inner⟩, perm⟩
    refine ⟨(joined .inner first x y).map make, z, ⟨x, y, hx, hy, List.Perm.refl _⟩, hz, ?_⟩
    have moved : ((joined .inner second' x mr).map outer').Perm
        ((joined .inner second' x ((joined .inner first' y z).map make')).map outer') := by
      rw [inner_rows, inner_rows]
      exact Splits.flatMap_perm x fun a _ => (inner.filter _).map _
    refine perm.trans (moved.trans (List.Perm.of_eq ?_))
    rw [inner_rows, inner_rows, inner_rows, inner_rows, List.flatMap_assoc]
    congr 1
    funext a
    rw [filter_flatMap, List.map_flatMap, List.flatMap_map, flatMap_filter]
    congr 1
    funext b
    rw [List.filter_map, List.filter_filter, List.map_map]
    cases h : admits (first a b) with
    | false =>
      have none : (z.filter fun c => ((fun bc => admits (second' a bc)) ∘ fun c => make' (some b, some c)) c &&
          admits (first' b c)) = [] :=
        List.filter_eq_nil_iff.mpr fun c _ => by
          show ¬ (admits (second' a (make' (some b, some c))) && admits (first' b c)) = true
          rw [Bool.and_comm, ← accepts a b c, h]
          simp
      rw [none]
      rfl
    | true =>
      have kept : (z.filter fun c => ((fun bc => admits (second' a bc)) ∘ fun c => make' (some b, some c)) c &&
          admits (first' b c)) = z.filter fun c => admits (second (make (some a, some b)) c) :=
        List.filter_congr fun c _ => by
          show (admits (second' a (make' (some b, some c))) && admits (first' b c)) = _
          rw [Bool.and_comm, ← accepts a b c, h, Bool.true_and]
      rw [kept]
      exact List.map_congr_left fun c _ => builds a b c
  | fuseProjects f g q =>
    rintro out ⟨x, hx, rfl⟩
    exact ⟨x.map g, ⟨x, hx, rfl⟩, by rw [List.map_map]; rfl⟩
  | selectMembership on make member list says l =>
    rintro out ⟨_, ⟨x, hx, rfl⟩, rfl⟩
    refine ⟨x, list, hx, List.Perm.refl _, List.Perm.of_eq ?_⟩
    show _ = ((RTDB.Query.OuterJoin.semiJoin on x list).map fun a => (some a, none)).map make
    unfold RTDB.Query.OuterJoin.semiJoin Relational.select
    rw [List.map_map, List.filter_congr fun a _ => says a]
    rfl
  | distinctOnce q =>
    rintro out ⟨x, hx, perm⟩
    exact ⟨Semantics.distinct x, ⟨x, hx, List.Perm.refl _⟩, perm.trans (distinct_idem x : List.Perm _ _).symm⟩

/-- Rewrites made one after the other, each anywhere in the plan. -/
inductive Rewrites : Logical Row → Logical Row → Prop where
  | refl (q : Logical Row) : Rewrites q q
  | trans {a b c : Logical Row} : Rewrites a b → Rewrites b c → Rewrites a c
  | rule {new old : Logical Row} : Rule new old → Rewrites new old
  | select (p : Row → Truth) {a b : Logical Row} : Rewrites a b → Rewrites (.select p a) (.select p b)
  | project (f : Row → Row) {a b : Logical Row} : Rewrites a b → Rewrites (.project f a) (.project f b)
  | expand (source : Row → List Row) {a b : Logical Row} : Rewrites a b →
      Rewrites (.expand source a) (.expand source b)
  | join (j : Join Row) {a a' b b' : Logical Row} : Rewrites a a' → Rewrites b b' →
      Rewrites (.join j a b) (.join j a' b')
  | append {a a' b b' : Logical Row} : Rewrites a a' → Rewrites b b' → Rewrites (.append a b) (.append a' b')
  | set (op : SetOperator) {a a' b b' : Logical Row} : Rewrites a a' → Rewrites b b' →
      Rewrites (.set op a b) (.set op a' b')
  | distinct {a b : Logical Row} : Rewrites a b → Rewrites (.distinct a) (.distinct b)
  | group (g : Grouping Row) {a b : Logical Row} : Rewrites a b → Rewrites (.group g a) (.group g b)
  | total (t : Total Row) {a b : Logical Row} : Rewrites a b → Rewrites (.total t a) (.total t b)
  | sort (le : Row → Row → Bool) {a b : Logical Row} : Rewrites a b → Rewrites (.sort le a) (.sort le b)
  | slice (offset : Nat) (fetch : Option Nat) {a b : Logical Row} : Rewrites a b →
      Rewrites (.slice offset fetch a) (.slice offset fetch b)

/-- The optimizer is correct whichever rewrites it makes, wherever and however often. -/
theorem rewrites_refine {new old : Logical Row} (h : Rewrites new old) : Refines new old := by
  induction h with
  | refl q => exact Refines.refl q
  | trans _ _ first second => exact first.trans second
  | rule r => exact rule_refines r
  | select p _ ih => exact refines_select p ih
  | project f _ ih => exact refines_project f ih
  | expand source _ ih => exact refines_expand source ih
  | join j _ _ left right => exact refines_join j left right
  | append _ _ left right => exact refines_append left right
  | set op _ _ left right => exact refines_set op left right
  | distinct _ ih => exact refines_distinct ih
  | group g _ ih => exact refines_group g ih
  | total t _ ih => exact refines_total t ih
  | sort le _ ih => exact refines_sort le ih
  | slice offset fetch _ ih => exact refines_slice offset fetch ih

/-! ## Physical plans -/

/-- How a hash join or a grouping holds its input: whole, or cut into parts by the hash of the key. `part` is that hash
and `parts` lists the parts. -/
inductive Storage (Row : Type) where
  | whole
  | cut (left right : Row → Nat) (parts : List Nat)

/-- What the executor runs. -/
inductive Physical (Row : Type) where
  /-- Reads `scan` from an index or a file and tests the predicate again. `stored` is the table. -/
  | access (stored scan : List Row) (p : Row → Truth)
  | filter (p : Row → Truth) (input : Physical Row)
  | project (f : Row → Row) (input : Physical Row)
  | expand (source : Row → List Row) (input : Physical Row)
  /-- A hash join with its build side. `pieces` is how pages and threads cut the probe side. -/
  | hashJoin (j : Join Row) (buildLeft : Bool) (storage : Storage Row) (pieces : List Row → List (List Row))
      (left right : Physical Row)
  /-- A semi or anti join, which emits a left row once. -/
  | membership (j : Join Row) (left right : Physical Row)
  | append (left right : Physical Row)
  | set (op : SetOperator) (storage : Storage Row) (left right : Physical Row)
  | distinct (storage : Storage Row) (input : Physical Row)
  | group (g : Grouping Row) (storage : Storage Row) (input : Physical Row)
  /-- `cut` is how pages and threads divide the input. The one state meets the rows in any order. -/
  | total (t : Total Row) (cut : List Row → List (List Row)) (input : Physical Row)
  | sort (le : Row → Row → Bool) (input : Physical Row)
  | slice (offset : Nat) (fetch : Option Nat) (input : Physical Row)

/-- The plan that a physical plan implements. -/
def Physical.logical : Physical Row → Logical Row
  | .access stored _ p => .select p (.rows stored)
  | .filter p q => .select p q.logical
  | .project f q => .project f q.logical
  | .expand source q => .expand source q.logical
  | .hashJoin j _ _ _ l r => .join j l.logical r.logical
  | .membership j l r => .join j l.logical r.logical
  | .append l r => .append l.logical r.logical
  | .set op _ l r => .set op l.logical r.logical
  | .distinct _ q => .distinct q.logical
  | .group g _ q => .group g q.logical
  | .total t _ q => .total t q.logical
  | .sort le q => .sort le q.logical
  | .slice offset fetch q => .slice offset fetch q.logical

/-- An operator of two inputs over its storage. -/
def Storage.run {γ : Type} (op : List Row → List Row → List γ) : Storage Row → List Row → List Row → List γ
  | .whole, l, r => op l r
  | .cut left right parts, l, r => parts.flatMap fun p => op (Splits.part left p l) (Splits.part right p r)

/-- The pairs of a hash join. -/
def joinPairs (j : Join Row) (buildLeft : Bool) (pieces : List Row → List (List Row)) (l r : List Row) :
    List (Option Row × Option Row) :=
  if buildLeft then
    (hashedPieces (j.kind.extendsSide true) (j.kind.extendsSide false) (fun b a => j.on a b) (pieces r) l).map
      fun x => (x.2, x.1)
  else hashedPieces (j.kind.extendsSide false) (j.kind.extendsSide true) j.on (pieces l) r

/-- The list that the executor emits. -/
def Physical.run : Physical Row → List Row
  | .access _ scan p => Relational.select p scan
  | .filter p q => Relational.select p q.run
  | .project f q => q.run.map f
  | .expand source q => q.run.flatMap source
  | .hashJoin j buildLeft storage pieces l r => (storage.run (joinPairs j buildLeft pieces) l.run r.run).map j.make
  | .membership j l r => (joined j.kind j.on l.run r.run).map j.make
  | .append l r => l.run ++ r.run
  | .set op storage l r => storage.run op.rows l.run r.run
  | .distinct storage q => storage.run (fun l _ => Semantics.distinct l) q.run q.run
  | .group g storage q => (storage.run (fun l _ => (RTDB.Query.Operators.groupBy (fun a b => decide (a = b)) g.key l).map
      fun group => (group.1, g.aggregate group.2)) q.run q.run).map g.make
  | .total t cut q => [t.aggregate (cut q.run).flatten]
  | .sort le q => q.run.mergeSort le
  | .slice offset fetch q => Semantics.slice offset fetch q.run

/-- The parts hold each row of the inputs once. -/
def Storage.Holds (l r : List Row) : Storage Row → Prop
  | .whole => True
  | .cut left right parts => parts.Nodup ∧ (∀ a ∈ l, left a ∈ parts) ∧ ∀ b ∈ r, right b ∈ parts

/-- What the planner and the executor owe a physical plan. Each condition names its proof or its check in production. -/
def Physical.Sound : Physical Row → Prop
  /- The index names every row that the predicate can admit (`IndexBounds.Covers`, areas `ordered_selection`,
  `sql_key_order`). -/
  | .access stored scan p => ∃ keep : Row → Bool, IndexBounds.Covers keep p ∧ scan.Perm (stored.filter keep)
  | .filter _ q | .project _ q | .expand _ q | .slice _ _ q => q.Sound
  /- Pairs that the condition accepts share a part (`KeyHash.hash_of_together`, area `hash_split`), and the pieces are
  the probe side (`morsel.rs`). -/
  | .hashJoin j _ storage pieces l r => l.Sound ∧ r.Sound ∧ j.kind ≠ .semi ∧ j.kind ≠ .anti ∧
      (∀ rows, (pieces rows).flatten = rows) ∧ storage.Holds l.run r.run ∧
      match storage with
      | .whole => True
      | .cut left right _ => ∀ a b, admits (j.on a b) = true → right b = left a
  | .membership _ l r | .append l r => l.Sound ∧ r.Sound
  /- Equal rows share a part. -/
  | .set _ storage l r => l.Sound ∧ r.Sound ∧ storage.Holds l.run r.run ∧
      match storage with
      | .whole => True
      | .cut left right _ => left = right
  | .distinct storage q => q.Sound ∧ storage.Holds q.run q.run ∧
      match storage with
      | .whole => True
      | .cut left right _ => left = right
  /- The part of a row depends on its group key alone. -/
  | .group g storage q => q.Sound ∧ storage.Holds q.run q.run ∧
      match storage with
      | .whole => True
      | .cut left _ _ => ∃ hash : Row → Nat, left = fun a => hash (g.key a)
  /- The pieces hold each row once, in any order. -/
  | .total _ cut q => q.Sound ∧ ∀ rows, (cut rows).flatten.Perm rows
  | .sort le q => q.Sound ∧ (∀ a b c, le a b = true → le b c = true → le a c = true) ∧
      ∀ a b, (le a b || le b a) = true

omit [DecidableEq Row] in
private theorem join_pairs (j : Join Row) (buildLeft : Bool)
    (pieces : List Row → List (List Row)) (whole : ∀ rows, (pieces rows).flatten = rows) (l r : List Row) :
    joinPairs j buildLeft pieces l r = hashJoin j.kind buildLeft j.on l r := by
  unfold joinPairs hashJoin
  rw [pieces_are_the_join, pieces_are_the_join, whole, whole]

omit [DecidableEq Row] in
private theorem hash_join_divides (j : Join Row) (buildLeft : Bool) (left right : Row → Nat)
    (same : ∀ a b, admits (j.on a b) = true → right b = left a) :
    Splits.Divides (hashJoin j.kind buildLeft j.on) left right := by
  intro parts nodup l r insideLeft insideRight
  cases buildLeft with
  | false => exact Splits.join_divides _ _ j.on left right same parts nodup l r insideLeft insideRight
  | true =>
    have h := (Splits.join_divides (j.kind.extendsSide true) (j.kind.extendsSide false) (fun b a => j.on a b) right left
      (fun b a t => (same a b t).symm) parts nodup r l insideRight insideLeft).map
        fun x : Option Row × Option Row => (x.2, x.1)
    rw [List.map_flatMap] at h
    exact h

private theorem set_divides (op : SetOperator) (key : Row → Nat) : Splits.Divides (op.rows (Row := Row)) key key := by
  cases op with
  | intersect => exact Splits.intersect_divides key
  | intersectAll => exact Splits.intersectAll_divides key
  | except => exact Splits.except_divides key
  | exceptAll => exact Splits.exceptAll_divides key

omit [DecidableEq Row] in
private theorem stored {γ : Type} (op : List Row → List Row → List γ) (storage : Storage Row) (l r : List Row)
    (holds : storage.Holds l r)
    (divides : ∀ left right parts, storage = .cut left right parts → Splits.Divides op left right) :
    (storage.run op l r).Perm (op l r) := by
  cases storage with
  | whole => exact List.Perm.refl _
  | cut left right parts => exact divides left right parts rfl parts holds.1 l r holds.2.1 holds.2.2

/-- What a sound physical plan emits is an allowed answer of the plan it implements. -/
theorem run_is_allowed : ∀ q : Physical Row, q.Sound → Allows q.logical q.run
  | .access rows scan p, ⟨keep, covers, complete⟩ => by
    obtain ⟨x, perm, same⟩ := select_reorders p (IndexBounds.nominated covers rows scan complete : List.Perm _ _)
    exact ⟨x, perm, same⟩
  | .filter _ q, h => ⟨q.run, run_is_allowed q h, rfl⟩
  | .project _ q, h => ⟨q.run, run_is_allowed q h, rfl⟩
  | .expand _ q, h => ⟨q.run, run_is_allowed q h, List.Perm.refl _⟩
  | .hashJoin j buildLeft storage pieces l r, ⟨hl, hr, notSemi, notAnti, whole, holds, same⟩ => by
    refine ⟨l.run, r.run, run_is_allowed l hl, run_is_allowed r hr, List.Perm.map j.make ?_⟩
    rw [show joinPairs j buildLeft pieces = hashJoin j.kind buildLeft j.on from
      funext fun x => funext fun y => join_pairs j buildLeft pieces whole x y]
    refine (stored _ storage _ _ holds fun left right parts e => ?_).trans
      (hash_join_is_joined j.kind notSemi notAnti buildLeft j.on l.run r.run : List.Perm _ _)
    subst e
    exact hash_join_divides j buildLeft left right same
  | .membership _ l r, h => ⟨l.run, r.run, run_is_allowed l h.1, run_is_allowed r h.2, List.Perm.refl _⟩
  | .append l r, h => ⟨l.run, r.run, run_is_allowed l h.1, run_is_allowed r h.2, List.Perm.refl _⟩
  | .set op storage l r, ⟨hl, hr, holds, same⟩ => by
    refine ⟨l.run, r.run, run_is_allowed l hl, run_is_allowed r hr, stored _ storage _ _ holds fun left right parts e => ?_⟩
    subst e
    have same : left = right := same
    subst same
    exact set_divides op left
  | .distinct storage q, ⟨hq, holds, same⟩ => by
    refine ⟨q.run, run_is_allowed q hq, stored _ storage _ _ holds fun left right parts e => ?_⟩
    subst e
    have same : left = right := same
    subst same
    exact Splits.distinct_divides left
  | .group g storage q, ⟨hq, holds, same⟩ => by
    refine ⟨q.run, run_is_allowed q hq, List.Perm.map g.make ?_⟩
    have folded : ∀ rows : List Row, ((RTDB.Query.Operators.groupBy (fun a b => decide (a = b)) g.key rows).map
        fun group => (group.1, g.aggregate group.2)).Perm (groups g.key g.aggregate rows) :=
      fun rows => groupBy_is_groups g.key g.aggregate rows
    cases storage with
    | whole => exact folded q.run
    | cut left right parts =>
      obtain ⟨hash, e⟩ := same
      subst e
      refine List.Perm.trans ?_ (Splits.groups_divide g.key g.aggregate hash parts holds.1 q.run holds.2.1)
      exact Splits.flatMap_perm parts fun p _ => folded _
  | .total t _ q, ⟨hq, whole⟩ => ⟨q.run, run_is_allowed q hq, congrArg (fun row => [row]) (t.free _ _ (whole q.run))⟩
  | .sort le q, ⟨hq, trans, total⟩ =>
    ⟨q.run, run_is_allowed q hq, List.mergeSort_perm _ le, List.pairwise_mergeSort trans total _⟩
  | .slice _ _ q, h => ⟨q.run, run_is_allowed q h, rfl⟩

/-- The rows that the executor emits are an allowed answer of the query, if the plan it runs implements a rewrite of the
query by the listed rules. -/
theorem the_executed_plan_answers_the_query (query : Logical Row) (plan : Physical Row) (sound : plan.Sound)
    (rewritten : Rewrites plan.logical query) : Allows query plan.run :=
  rewrites_refine rewritten _ (run_is_allowed plan sound)

/-- Every implementation of a total over a fixed bag returns the same singleton, including on empty input. -/
theorem total_answer (t : Total Row) (rows out : List Row) :
    Allows (.total t (.rows rows)) out ↔ out = [t.aggregate rows] := by
  constructor
  · rintro ⟨input, perm, rfl⟩
    exact congrArg (fun row => [row]) (t.free input rows perm)
  · exact fun answer => ⟨rows, List.Perm.refl _, answer⟩

/-- Rewrites, partition boundaries and worker order cannot change a total over a fixed bag. -/
theorem total_after_rewrites (t : Total Row) (rows : List Row) (plan : Physical Row)
    (sound : plan.Sound) (rewritten : Rewrites plan.logical (.total t (.rows rows))) :
    plan.run = [t.aggregate rows] :=
  (total_answer t rows plan.run).mp (the_executed_plan_answers_the_query _ plan sound rewritten)

/-- Unordered answers can differ in their rows while agreeing on their size. -/
def FixedSize (q : Logical Row) (n : Nat) : Prop :=
  ∀ out, Allows q out → out.length = n

theorem selected_size (p : Row → Truth) (rows : List Row) :
    FixedSize (.select p (.rows rows)) (Relational.select p rows).length := by
  rintro _ ⟨input, perm, rfl⟩
  unfold Relational.select
  change input.Perm rows at perm
  exact (perm.filter (fun r => admits (p r))).length_eq

theorem FixedSize.append {a b : Logical Row} {m n : Nat} (ha : FixedSize a m) (hb : FixedSize b n) :
    FixedSize (.append a b) (m + n) := by
  rintro out ⟨x, y, hx, hy, perm⟩
  rw [perm.length_eq, List.length_append, ha x hx, hb y hy]

/-- The count uses the same range length as the linked RowSlice cursor, even for an unordered input. -/
theorem FixedSize.slice {q : Logical Row} {n : Nat} (h : FixedSize q n) (offset : Nat) (fetch : Option Nat) :
    FixedSize (.slice offset fetch q) (sliceLength offset fetch n) := by
  rintro _ ⟨input, allowed, rfl⟩
  cases fetch <;> simp [Semantics.slice, sliceLength, h input allowed]

def countRows : Total Nat := ⟨List.length, fun _ _ perm => perm.length_eq⟩

theorem count_after_rewrites {q : Logical Nat} {n : Nat} (size : FixedSize q n) (plan : Physical Nat)
    (sound : plan.Sound) (rewritten : Rewrites plan.logical (.total countRows q)) :
    plan.run = [n] := by
  obtain ⟨input, allowed, result⟩ := the_executed_plan_answers_the_query _ plan sound rewritten
  exact result.trans (congrArg (fun k => [k]) (size input allowed))

/-- The unordered UNION ALL exercised by the SQL meaning test keeps both copies of each passing row. -/
theorem count_paged_union (offset : Nat) (fetch : Option Nat) :
    let p : Nat → Truth := fun n => some (n != 0)
    let q : Logical Nat := .append (.select p (.rows [0, 1, 1])) (.select p (.rows [2, 0, 2]))
    FixedSize (.slice offset fetch q) (sliceLength offset fetch 4) := by
  let p : Nat → Truth := fun n => some (n != 0)
  exact ((selected_size p [0, 1, 1]).append (selected_size p [2, 0, 2])).slice offset fetch

/-- A page has a fixed count, but selecting after paging can lose that guarantee. -/
theorem selection_after_limit_changes_count :
    let q : Logical Nat := .select (fun n => some (n == 1)) (.slice 0 (some 1) (.rows [1, 2]))
    Allows (.total countRows q) [1] ∧ Allows (.total countRows q) [0] := by
  exact ⟨⟨[1], ⟨[1], ⟨[1, 2], List.Perm.refl _, rfl⟩, rfl⟩, rfl⟩,
         ⟨[], ⟨[2], ⟨[2, 1], List.Perm.swap _ _ [], rfl⟩, rfl⟩, rfl⟩⟩

/-! ## Predicates that can fail -/

/-- A predicate that can fail for a row, where it has no truth value at all. -/
abbrev Test (Row : Type) : Type := Row → Option Truth

/-- What a selection reads of the predicate. -/
def Test.truth (p : Test Row) : Row → Truth := fun r => (p r).getD none

/-- The answer of a selection, or none where the predicate fails for a row that reaches it. -/
def tested (p : Test Row) (rows : List Row) : Option (List Row) :=
  match rows.all fun r => (p r).isSome with
  | true => some (Relational.select p.truth rows)
  | false => none

omit [DecidableEq Row] in
/-- A predicate that fails for no row moves beneath an operator that leaves out rows, and the query answers the same. -/
theorem a_total_predicate_moves_below (p : Test Row) (total : ∀ r, (p r).isSome = true) (keep : Row → Bool)
    (rows : List Row) : (tested p rows).map (fun out => out.filter keep) = tested p (rows.filter keep) := by
  have all : ∀ l : List Row, (l.all fun r => (p r).isSome) = true := fun l => List.all_eq_true.mpr fun r _ => total r
  unfold tested
  rw [all rows, all (rows.filter keep)]
  show some ((Relational.select p.truth rows).filter keep) = some (Relational.select p.truth (rows.filter keep))
  unfold Relational.select
  rw [List.filter_filter, List.filter_filter]
  exact congrArg some (List.filter_congr fun r _ => Bool.and_comm _ _)

/-! ## Controls -/

/-- Dropping an empty total or deduplicating equal rows before COUNT changes the answer. -/
theorem count_preserves_multiplicity :
    let count : Total Nat := ⟨List.length, fun _ _ perm => perm.length_eq⟩
    ¬ Allows (.total count (.rows [])) [] ∧
    ¬ Allows (.total count (.rows [7, 7])) [1] := by
  simp [total_answer]

/-- A predicate that can fail does not move beneath an operator that leaves out its row: the query has an answer, and the
moved one fails. -/
theorem a_predicate_that_can_fail_stays_above :
    ∃ (p : Test Nat) (keep : Nat → Bool) (rows : List Nat),
      (tested p (rows.filter keep)).isSome = true ∧ (tested p rows).isSome = false :=
  ⟨fun n => if n = 0 then none else some (some true), fun n => n != 0, [0], rfl, rfl⟩

/-- A bound does not move below a selection: the page of the first row that is kept is another page. -/
theorem a_slice_stays_above_a_selection :
    ¬ Refines (.select (fun n : Nat => some (n == 2)) (.slice 0 (some 1) (.sort (· ≤ ·) (.rows [1, 2]))))
      (.slice 0 (some 1) (.select (fun n : Nat => some (n == 2)) (.sort (· ≤ ·) (.rows [1, 2])))) := by
  intro h
  have ran : Allows (.select (fun n : Nat => some (n == 2)) (.slice 0 (some 1) (.sort (· ≤ ·) (.rows [1, 2])))) [] :=
    ⟨[1], ⟨[1, 2], ⟨[1, 2], List.Perm.refl _, List.Perm.refl _, by decide⟩, rfl⟩, rfl⟩
  obtain ⟨_, ⟨x, ⟨y, hy, perm, _⟩, rfl⟩, e⟩ := h [] ran
  have two : 2 ∈ Relational.select (fun n : Nat => some (n == 2)) x :=
    List.mem_filter.mpr ⟨(perm.trans hy).mem_iff.mpr (by decide), rfl⟩
  cases found : Relational.select (fun n : Nat => some (n == 2)) x with
  | nil => rw [found] at two; exact absurd two (by simp)
  | cons a rest => rw [found] at e; simp [Semantics.slice] at e

#print axioms rule_refines
#print axioms rewrites_refine
#print axioms unordered_allows
#print axioms run_is_allowed
#print axioms the_executed_plan_answers_the_query
#print axioms selected_size
#print axioms FixedSize.append
#print axioms FixedSize.slice
#print axioms count_after_rewrites
#print axioms count_paged_union
#print axioms selection_after_limit_changes_count
#print axioms total_answer
#print axioms total_after_rewrites
#print axioms count_preserves_multiplicity
#print axioms a_slice_stays_above_a_selection
#print axioms a_total_predicate_moves_below
#print axioms a_predicate_that_can_fail_stays_above

end RTDB.Query.Plan
