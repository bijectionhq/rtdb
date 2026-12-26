import RTDB.Query.Plan

set_option autoImplicit false

/-!
# A plan without the columns that nobody reads

Rust `rtdb-plan` `rules::columns` drops each column that nothing above it reads (`without_unused_columns`). An operator tells
each input which columns it needs: those that its own reader needs, and those that its own expressions read.

`keep` gives what the reader of a plan sees of a row. `Shows keep new old` says that the reader sees the same: each answer of
`new` is, as far as `keep` shows it, an allowed answer of `old`, with the same rows as often and in the same order. Each
operator has one law here. It says what an input must show, so that the operator shows what it is asked for.

* A selection, a sort, an expansion and a join must see what they read, and pass on what they are asked for
  (`shows_select`, `shows_sort`, `shows_expand`, `shows_join`).
* A projection asks only for what the columns read that it keeps (`shows_project`), and an aggregate for its keys and
  operands (`shows_group`, `shows_total`).
* `DISTINCT`, `INTERSECT` and `EXCEPT` compare whole rows, so they need each column of their inputs (`shows_distinct`,
  `shows_set`). `a_distinct_needs_every_column` is what happens otherwise. Rust asks for whole inputs also beneath an apply,
  a mark and a row number.
* A scan leaves columns out (`shows_rows`).

At the root the reader sees each column, so the plan refines the query (`a_pruned_plan_refines`). The columns that are left
out are not computed, so a plan fails for no row that the query had an answer for. What each
operator asks of an input is the contract of Rust `column_need::asked` (Verus area `column_need`). Which operator a node of
the plan is and what its expressions read is by reading. `Relation::new` refuses an operator that reads a column its input
lacks.
-/

namespace RTDB.Query.Columns

open RTDB.Query.Relational
open RTDB.Query.OuterJoin (JoinKind leftJoin matchFor matched semiJoin antiJoin keepsMember)
open RTDB.Query.Semantics
open RTDB.Query.Plan

/-! ## Which columns survive pruning -/

inductive InputUse where
  | computed
  | carried
  | whole

def asks (mode : InputUse) (required read : Bool) : Bool :=
  match mode with
  | .computed => read
  | .carried => required || read
  | .whole => true

def keepsOutput (required volatile : Bool) : Bool := required || volatile

def needsWitness (join : Bool) (requested : Nat) : Bool := join && decide (requested = 0)

def orderSource {α : Type} (requested declared : Nat) (source : α) : Option α :=
  if requested = declared then some source else none

/-- Resolve a sort reference in one projection without substituting again inside its source. -/
def resolveOrder {α : Type} (requested : Nat) (original : α) : List (Nat × α) → α
  | [] => original
  | (declared, source) :: rest =>
    match orderSource requested declared source with
    | some found => found
    | none => resolveOrder requested original rest

theorem resolveOrder_findSome {α : Type} (requested : Nat) (original : α) (outputs : List (Nat × α)) :
    (outputs.findSome? (fun entry => orderSource requested entry.1 entry.2)).getD original =
      resolveOrder requested original outputs := by
  induction outputs with
  | nil => rfl
  | cons entry tail ih =>
    rcases entry with ⟨declared, source⟩
    cases h : orderSource requested declared source <;> simp [List.findSome?, resolveOrder, h, ih]

#print axioms resolveOrder_findSome

theorem unrelated_outputs_preserve_order {α : Type} (requested : Nat) (original : α)
    (unrelated rest : List (Nat × α)) (miss : ∀ entry ∈ unrelated, requested ≠ entry.1) :
    resolveOrder requested original (unrelated ++ rest) = resolveOrder requested original rest := by
  induction unrelated with
  | nil => rfl
  | cons entry tail ih =>
    rcases entry with ⟨declared, source⟩
    have ne : requested ≠ declared := miss (declared, source) (by simp)
    have later : ∀ e ∈ tail, requested ≠ e.1 := fun e h => miss e (List.mem_cons_of_mem _ h)
    simp [resolveOrder, orderSource, ne, ih later]

theorem first_order_source {α : Type} (requested : Nat) (original source : α)
    (unrelated rest : List (Nat × α)) (miss : ∀ entry ∈ unrelated, requested ≠ entry.1) :
    resolveOrder requested original (unrelated ++ ((requested, source) :: rest)) = source := by
  rw [unrelated_outputs_preserve_order requested original unrelated _ miss]
  simp [resolveOrder, orderSource]

#print axioms first_order_source

/-- Every operator keeps the sequence of inputs it reads, including repeated uses. -/
theorem pruning_preserves_reads {α : Type} (mode : InputUse) (columns : List α)
    (required read : α → Bool) :
    (columns.filter fun c => asks mode (required c) (read c)).filter read = columns.filter read := by
  rw [List.filter_filter]
  apply List.filter_congr
  intro c _
  cases mode <;> cases h : read c <;> simp [asks, h]

/-- Unused volatile expressions retain their order and number alongside the requested outputs. -/
theorem pruning_preserves_outputs {α : Type} (columns : List α) (required volatile : α → Bool) :
    let kept := columns.filter fun c => keepsOutput (required c) (volatile c)
    kept.filter required = columns.filter required ∧ kept.filter volatile = columns.filter volatile := by
  constructor <;> rw [List.filter_filter] <;> apply List.filter_congr <;> intro c _ <;>
    cases hr : required c <;> cases hv : volatile c <;> simp [keepsOutput, hr, hv]

/-- An input with a column cannot become a zero-column join input. -/
theorem join_retains_a_witness {α : Type} (first : α) (rest requested : List α) :
    (if needsWitness true requested.length then (first :: rest).take 1 else requested) ≠ [] := by
  cases requested <;> simp [needsWitness]

/-! ## Lists that show the same -/

section Lists

variable {α β γ δ : Type}

/-- Where each two rows that show the same give the same, so do two lists. -/
theorem maps_agree (keep : α → β) (f g : α → γ) (same : ∀ a b, keep a = keep b → f a = g b) :
    ∀ x y : List α, x.map keep = y.map keep → x.map f = y.map g
  | [], [], _ => rfl
  | [], _ :: _, e => by simp at e
  | _ :: _, [], e => by simp at e
  | a :: x, b :: y, e => by
    rw [List.map_cons, List.map_cons] at e
    rw [List.map_cons, List.map_cons, same a b (List.cons.inj e).1, maps_agree keep f g same x y (List.cons.inj e).2]

theorem flats_agree (keep : α → β) (f g : α → List γ) (same : ∀ a b, keep a = keep b → f a = g b) :
    ∀ x y : List α, x.map keep = y.map keep → x.flatMap f = y.flatMap g
  | [], [], _ => rfl
  | [], _ :: _, e => by simp at e
  | _ :: _, [], e => by simp at e
  | a :: x, b :: y, e => by
    rw [List.map_cons, List.map_cons] at e
    rw [List.flatMap_cons, List.flatMap_cons, same a b (List.cons.inj e).1,
      flats_agree keep f g same x y (List.cons.inj e).2]

/-- An order of rows that show the same is shown by an order of the others. -/
theorem order_agrees (keep : α → β) {out mid whole : List α} (perm : out.Perm mid)
    (e : mid.map keep = whole.map keep) : ∃ z : List α, z.Perm whole ∧ out.map keep = z.map keep :=
  map_reorders keep (perm.map keep) whole e

/-! ### A join of what the rows show -/

theorem cross_map (f : α → γ) (g : β → δ) (r : List β) :
    ∀ l : List α, cross (l.map f) (r.map g) = (cross l r).map fun x => (f x.1, g x.2)
  | [] => rfl
  | a :: l => by
    show ((r.map g).map fun d => (f a, d)) ++ cross (l.map f) (r.map g) =
      ((r.map fun b => (a, b)) ++ cross l r).map fun x => (f x.1, g x.2)
    rw [cross_map f g r l, List.map_append, List.map_map, List.map_map]
    rfl

theorem inner_map (on : γ → δ → Truth) (f : α → γ) (g : β → δ) (l : List α) (r : List β) :
    Relational.join (fun x => on x.1 x.2) (l.map f) (r.map g) =
      (Relational.join (fun x => on (f x.1) (g x.2)) l r).map fun x => (f x.1, g x.2) := by
  unfold Relational.join
  rw [cross_map]
  exact RTDB.Query.Operators.select_project (fun x : γ × δ => on x.1 x.2) (fun x : α × β => (f x.1, g x.2)) (cross l r)

theorem matchFor_map (on : γ → δ → Truth) (f : α → γ) (g : β → δ) (a : α) (r : List β) :
    matchFor on (f a) (r.map g) = (matchFor (fun a b => on (f a) (g b)) a r).map (Option.map g) := by
  unfold matchFor
  simp only [List.filter_map, Function.comp_def]
  cases r.filter fun b => RTDB.Query.OuterJoin.accepts (on (f a) (g b)) with
  | nil => rfl
  | cons head rest =>
    show ((head :: rest).map g).map some = ((head :: rest).map some).map (Option.map g)
    rw [List.map_map, List.map_map]
    rfl

theorem leftJoin_map (on : γ → δ → Truth) (f : α → γ) (g : β → δ) (r : List β) :
    ∀ l : List α, leftJoin on (l.map f) (r.map g) =
      (leftJoin (fun a b => on (f a) (g b)) l r).map fun x => (f x.1, x.2.map g)
  | [] => rfl
  | a :: l => by
    show ((matchFor on (f a) (r.map g)).map fun m => (f a, m)) ++ leftJoin on (l.map f) (r.map g) =
      (((matchFor (fun a b => on (f a) (g b)) a r).map fun m => (a, m)) ++
        leftJoin (fun a b => on (f a) (g b)) l r).map fun x => (f x.1, x.2.map g)
    rw [leftJoin_map on f g r l, matchFor_map, List.map_append, List.map_map, List.map_map]
    rfl

theorem matched_map (on : γ → δ → Truth) (f : α → γ) (g : β → δ) (a : α) (r : List β) :
    matched on (f a) (r.map g) = matched (fun a b => on (f a) (g b)) a r := by
  unfold matched
  rw [List.any_map]
  rfl

theorem members_map (on : γ → δ → Truth) (f : α → γ) (g : β → δ) (semi : Bool) (l : List α) (r : List β) :
    (l.map f).filter (fun c => keepsMember semi (matched on c (r.map g))) =
      (l.filter fun a => keepsMember semi (matched (fun a b => on (f a) (g b)) a r)).map f := by
  rw [List.filter_map]
  exact congrArg (List.map f) (List.filter_congr fun a _ => congrArg (keepsMember semi) (matched_map on f g a r))

/-- What both sides show of a pair. -/
def shownPair (f : α → γ) (g : β → δ) (x : Option α × Option β) : Option γ × Option δ := (x.1.map f, x.2.map g)

private theorem kept_left_map (on : γ → δ → Truth) (f : α → γ) (g : β → δ) (l : List α) (r : List β) :
    ((leftJoin on (l.map f) (r.map g)).map fun x => (some x.1, x.2)) =
      ((leftJoin (fun a b => on (f a) (g b)) l r).map fun x => (some x.1, x.2)).map (shownPair f g) := by
  rw [leftJoin_map, List.map_map, List.map_map]
  rfl

/-- A join whose condition reads only what the sides show gives what it shows from that alone, for each kind. -/
theorem joined_map (kind : JoinKind) (on : γ → δ → Truth) (f : α → γ) (g : β → δ) (l : List α) (r : List β) :
    joined kind on (l.map f) (r.map g) = (joined kind (fun a b => on (f a) (g b)) l r).map (shownPair f g) := by
  have inner : ((Relational.join (fun x => on x.1 x.2) (l.map f) (r.map g)).map fun x => (some x.1, some x.2)) =
      ((Relational.join (fun x => on (f x.1) (g x.2)) l r).map fun x => (some x.1, some x.2)).map (shownPair f g) := by
    rw [inner_map, List.map_map, List.map_map]
    rfl
  cases kind with
  | inner => exact inner
  | cross => exact inner
  | left => exact kept_left_map on f g l r
  | single => exact kept_left_map on f g l r
  | right =>
    show ((leftJoin (fun d c => on c d) (r.map g) (l.map f)).map fun x => (x.2, some x.1)) =
      ((leftJoin (fun b a => on (f a) (g b)) r l).map fun x => (x.2, some x.1)).map (shownPair f g)
    rw [leftJoin_map (fun d c => on c d) g f l r, List.map_map, List.map_map]
    rfl
  | full =>
    have alone : (((r.map g).filter fun d => !matched (fun d c => on c d) d (l.map f)).map
          fun d => ((none : Option γ), some d)) =
        ((r.filter fun b => !matched (fun b a => on (f a) (g b)) b l).map fun b => ((none : Option α), some b)).map
          (shownPair f g) := by
      rw [List.filter_map, List.map_map, List.map_map]
      have tests : ((fun d => !matched (fun d c => on c d) d (l.map f)) ∘ g) =
          fun b => !matched (fun b a => on (f a) (g b)) b l :=
        funext fun b => congrArg (!·) (matched_map (fun d c => on c d) g f b l)
      rw [tests]
      rfl
    show fullJoin on (l.map f) (r.map g) = (fullJoin (fun a b => on (f a) (g b)) l r).map (shownPair f g)
    refine Eq.trans ?_ List.map_append.symm
    exact congr (congrArg (fun a b => a ++ b) (kept_left_map on f g l r)) alone
  | semi =>
    show (((l.map f).filter fun c => keepsMember true (matched on c (r.map g))).map fun c => (some c, (none : Option δ))) =
      ((l.filter fun a => keepsMember true (matched (fun a b => on (f a) (g b)) a r)).map
        fun a => (some a, (none : Option β))).map (shownPair f g)
    rw [members_map, List.map_map, List.map_map]
    rfl
  | anti =>
    show (((l.map f).filter fun c => keepsMember false (matched on c (r.map g))).map fun c => (some c, (none : Option δ))) =
      ((l.filter fun a => keepsMember false (matched (fun a b => on (f a) (g b)) a r)).map
        fun a => (some a, (none : Option β))).map (shownPair f g)
    rw [members_map, List.map_map, List.map_map]
    rfl

end Lists

/-! ## Plans that show the same -/

variable {Row : Type} [DecidableEq Row]

/-- Each answer of `new` shows what an allowed answer of `old` does. -/
def Shows {β : Type} (keep : Row → β) (new old : Logical Row) : Prop :=
  ∀ out, Allows new out → ∃ whole, Allows old whole ∧ out.map keep = whole.map keep

omit [DecidableEq Row] in
/-- `f` reads no more than `keep` shows. -/
def Reads {β γ : Type} (keep : Row → β) (f : Row → γ) : Prop := ∃ own : β → γ, ∀ r, f r = own (keep r)

omit [DecidableEq Row] in
private theorem reads_same {β γ : Type} {keep : Row → β} {f : Row → γ} (reads : Reads keep f) (a b : Row)
    (e : keep a = keep b) : f a = f b := by
  obtain ⟨own, reads⟩ := reads
  rw [reads a, reads b, e]

theorem shows_of_refines {β : Type} (keep : Row → β) {new old : Logical Row} (h : Refines new old) : Shows keep new old :=
  fun out allowed => ⟨out, h out allowed, rfl⟩

/-- At the root the reader sees whole rows. -/
theorem a_pruned_plan_refines {new old : Logical Row} (h : Shows (fun r => r) new old) : Refines new old := by
  intro out allowed
  obtain ⟨whole, right, e⟩ := h out allowed
  have e : out.map id = whole.map id := e
  rw [List.map_id, List.map_id] at e
  rw [e]
  exact right

theorem Shows.trans {β : Type} {keep : Row → β} {a b c : Logical Row} (h : Shows keep a b) (k : Shows keep b c) :
    Shows keep a c := by
  intro out allowed
  obtain ⟨x, hx, e⟩ := h out allowed
  obtain ⟨y, hy, e'⟩ := k x hx
  exact ⟨y, hy, e.trans e'⟩

/-- An input that shows more shows what is asked for. -/
theorem Shows.less {β γ : Type} {keep : Row → β} {f : Row → γ} (reads : Reads keep f) {new old : Logical Row}
    (h : Shows keep new old) : Shows f new old := by
  intro out allowed
  obtain ⟨whole, right, e⟩ := h out allowed
  exact ⟨whole, right, maps_agree keep f f (reads_same reads) out whole e⟩

/-- A scan that leaves out what is not asked for. -/
theorem shows_rows {β : Type} (keep : Row → β) (drop : Row → Row) (unread : ∀ r, keep (drop r) = keep r)
    (stored : List Row) : Shows keep (.rows (stored.map drop)) (.rows stored) := by
  intro out perm
  have e : (stored.map drop).map keep = stored.map keep := by
    rw [List.map_map]
    exact List.map_congr_left fun r _ => unread r
  exact order_agrees keep perm e

theorem shows_select {β : Type} (keep : Row → β) (p : Row → Truth) (reads : Reads keep p) {a b : Logical Row}
    (h : Shows keep a b) : Shows keep (.select p a) (.select p b) := by
  rintro out ⟨x, hx, rfl⟩
  obtain ⟨y, hy, e⟩ := h x hx
  obtain ⟨own, reads⟩ := reads
  have whole : p = fun r => own (keep r) := funext reads
  refine ⟨_, ⟨y, hy, rfl⟩, ?_⟩
  rw [whole]
  exact (RTDB.Query.Operators.select_project own keep x).symm.trans
    ((congrArg (Relational.select own) e).trans (RTDB.Query.Operators.select_project own keep y))

/-- `f` computes the columns that are asked for, and `g` all of them. -/
theorem shows_project {β γ : Type} (keep : Row → β) (shown : Row → γ) (f g : Row → Row)
    (same : ∀ a b, keep a = keep b → shown (f a) = shown (g b)) {a b : Logical Row} (h : Shows keep a b) :
    Shows shown (.project f a) (.project g b) := by
  rintro out ⟨x, hx, rfl⟩
  obtain ⟨y, hy, e⟩ := h x hx
  refine ⟨_, ⟨y, hy, rfl⟩, ?_⟩
  rw [List.map_map, List.map_map]
  exact maps_agree keep (shown ∘ f) (shown ∘ g) same x y e

theorem shows_expand {β γ : Type} (keep : Row → β) (shown : Row → γ) (source : Row → List Row)
    (same : ∀ a b, keep a = keep b → (source a).map shown = (source b).map shown) {a b : Logical Row}
    (h : Shows keep a b) : Shows shown (.expand source a) (.expand source b) := by
  rintro out ⟨x, hx, perm⟩
  obtain ⟨y, hy, e⟩ := h x hx
  have rows : (x.flatMap source).map shown = (y.flatMap source).map shown := by
    rw [List.map_flatMap, List.map_flatMap]
    exact flats_agree keep (fun r => (source r).map shown) (fun r => (source r).map shown) same x y e
  obtain ⟨z, reordered, agrees⟩ := order_agrees shown perm rows
  exact ⟨z, ⟨y, hy, reordered⟩, agrees⟩

/-- Each side shows what the condition reads of it and what is asked for of its columns. -/
theorem shows_join {β γ δ : Type} (left : Row → β) (right : Row → γ) (shown : Row → δ) (j : Join Row)
    (own : β → γ → Truth) (reads : ∀ a b, j.on a b = own (left a) (right b))
    (same : ∀ x y, shownPair left right x = shownPair left right y → shown (j.make x) = shown (j.make y))
    {a a' b b' : Logical Row} (h : Shows left a a') (k : Shows right b b') :
    Shows shown (.join j a b) (.join j a' b') := by
  rintro out ⟨x, y, hx, hy, perm⟩
  obtain ⟨x', hx', e⟩ := h x hx
  obtain ⟨y', hy', e'⟩ := k y hy
  have on : j.on = fun a b => own (left a) (right b) := funext fun a => funext fun b => reads a b
  have pairs : (joined j.kind j.on x y).map (shownPair left right) =
      (joined j.kind j.on x' y').map (shownPair left right) := by
    rw [on, ← joined_map j.kind own left right x y, ← joined_map j.kind own left right x' y', e, e']
  have rows : ((joined j.kind j.on x y).map j.make).map shown = ((joined j.kind j.on x' y').map j.make).map shown := by
    rw [List.map_map, List.map_map]
    exact maps_agree (shownPair left right) (shown ∘ j.make) (shown ∘ j.make) same _ _ pairs
  obtain ⟨z, reordered, agrees⟩ := order_agrees shown perm rows
  exact ⟨z, ⟨x', y', hx', hy', reordered⟩, agrees⟩

theorem shows_append {β : Type} (keep : Row → β) {a a' b b' : Logical Row} (h : Shows keep a a') (k : Shows keep b b') :
    Shows keep (.append a b) (.append a' b') := by
  rintro out ⟨x, y, hx, hy, perm⟩
  obtain ⟨x', hx', e⟩ := h x hx
  obtain ⟨y', hy', e'⟩ := k y hy
  have rows : (x ++ y).map keep = (x' ++ y').map keep := by rw [List.map_append, List.map_append, e, e']
  obtain ⟨z, reordered, agrees⟩ := order_agrees keep perm rows
  exact ⟨z, ⟨x', y', hx', hy', reordered⟩, agrees⟩

/-- The key and the operands of the aggregate are all that a grouping reads, whatever is asked for of its rows. -/
theorem shows_group {β γ : Type} (keep : Row → β) (shown : Row → γ) (g : Grouping Row) (key : β → Row)
    (aggregate : List β → Row) (keyed : ∀ r, g.key r = key (keep r))
    (reads : ∀ rows, g.aggregate rows = aggregate (rows.map keep)) {a b : Logical Row} (h : Shows keep a b) :
    Shows shown (.group g a) (.group g b) := by
  rintro out ⟨x, hx, perm⟩
  obtain ⟨y, hy, e⟩ := h x hx
  have from_shown : ∀ rows : List Row, groups g.key g.aggregate rows = groups key aggregate (rows.map keep) := by
    intro rows
    have keys : g.key = fun r => key (keep r) := funext keyed
    unfold groups
    rw [List.map_map, keys]
    refine List.map_congr_left fun k _ => ?_
    show (k, g.aggregate (rows.filter fun r => decide (key (keep r) = k))) =
      (k, aggregate ((rows.map keep).filter fun b => decide (key b = k)))
    rw [reads, List.filter_map]
    rfl
  rw [from_shown x, e, ← from_shown y] at perm
  exact ⟨out, ⟨y, hy, perm⟩, rfl⟩

theorem shows_total {β γ : Type} (keep : Row → β) (shown : Row → γ) (t : Total Row) (aggregate : List β → Row)
    (reads : ∀ rows, t.aggregate rows = aggregate (rows.map keep)) {a b : Logical Row} (h : Shows keep a b) :
    Shows shown (.total t a) (.total t b) := by
  rintro out ⟨x, hx, rfl⟩
  obtain ⟨y, hy, e⟩ := h x hx
  refine ⟨_, ⟨y, hy, rfl⟩, ?_⟩
  rw [reads x, reads y, e]

theorem shows_sort {β : Type} (keep : Row → β) (le : Row → Row → Bool) (own : β → β → Bool)
    (reads : ∀ a b, le a b = own (keep a) (keep b)) {a b : Logical Row} (h : Shows keep a b) :
    Shows keep (.sort le a) (.sort le b) := by
  rintro out ⟨x, hx, perm, sorted⟩
  obtain ⟨y, hy, e⟩ := h x hx
  obtain ⟨z, reordered, agrees⟩ := order_agrees keep perm e
  have order : le = fun a b => own (keep a) (keep b) := funext fun a => funext fun b => reads a b
  refine ⟨z, ⟨y, hy, reordered, ?_⟩, agrees⟩
  rw [order] at sorted ⊢
  have shown : (out.map keep).Pairwise fun a b => own a b = true := List.pairwise_map.mpr sorted
  rw [agrees] at shown
  exact List.pairwise_map.mp shown

theorem shows_slice {β : Type} (keep : Row → β) (offset : Nat) (fetch : Option Nat) {a b : Logical Row}
    (h : Shows keep a b) : Shows keep (.slice offset fetch a) (.slice offset fetch b) := by
  rintro out ⟨x, hx, rfl⟩
  obtain ⟨y, hy, e⟩ := h x hx
  exact ⟨_, ⟨y, hy, rfl⟩, by rw [← slice_map, ← slice_map, e]⟩

/-- `DISTINCT` compares whole rows. -/
theorem shows_distinct {β : Type} (keep : Row → β) {a b : Logical Row} (h : Shows (fun r => r) a b) :
    Shows keep (.distinct a) (.distinct b) := shows_of_refines keep (refines_distinct (a_pruned_plan_refines h))

/-- `INTERSECT` and `EXCEPT` do too. -/
theorem shows_set {β : Type} (keep : Row → β) (op : SetOperator) {a a' b b' : Logical Row}
    (h : Shows (fun r => r) a a') (k : Shows (fun r => r) b b') : Shows keep (.set op a b) (.set op a' b') :=
  shows_of_refines keep (refines_set op (a_pruned_plan_refines h) (a_pruned_plan_refines k))

/-! ## Control -/

/-- `SELECT a FROM (SELECT DISTINCT a, b FROM t)` over the rows `(0, 0)` and `(0, 1)` has two rows. Without `b`, which
nobody reads above the `DISTINCT`, it has one. -/
theorem a_distinct_needs_every_column :
    Shows Prod.fst (.rows [(0, 0), (0, 0)]) (.rows [((0 : Nat), (0 : Nat)), (0, 1)]) ∧
      ¬ Shows Prod.fst (.distinct (.rows [(0, 0), (0, 0)])) (.distinct (.rows [((0 : Nat), (0 : Nat)), (0, 1)])) := by
  refine ⟨shows_rows Prod.fst (fun r => (r.1, 0)) (fun _ => rfl) [(0, 0), (0, 1)], fun shows => ?_⟩
  obtain ⟨whole, ⟨x, stored, perm⟩, e⟩ :=
    shows [(0, 0)] ⟨[(0, 0), (0, 0)], List.Perm.refl _, List.Perm.of_eq (by decide)⟩
  have stored : x.Perm [(0, 0), (0, 1)] := stored
  have members : (Semantics.distinct x).Perm (Semantics.distinct [((0 : Nat), (0 : Nat)), (0, 1)]) :=
    distinct_same fun _ => List.Perm.mem_iff stored
  have two : (Semantics.distinct [((0 : Nat), (0 : Nat)), (0, 1)]).length = 2 := by decide
  have count : whole.length = 2 := (perm.trans members).length_eq.trans two
  have one : 1 = whole.length := by
    have lengths := congrArg List.length e
    rw [List.length_map, List.length_map] at lengths
    exact lengths
  rw [count] at one
  exact absurd one (by decide)

#print axioms a_pruned_plan_refines
#print axioms pruning_preserves_reads
#print axioms pruning_preserves_outputs
#print axioms join_retains_a_witness
#print axioms shows_rows
#print axioms shows_select
#print axioms shows_project
#print axioms shows_expand
#print axioms shows_join
#print axioms shows_append
#print axioms shows_group
#print axioms shows_total
#print axioms shows_sort
#print axioms shows_slice
#print axioms shows_distinct
#print axioms shows_set
#print axioms a_distinct_needs_every_column

end RTDB.Query.Columns
