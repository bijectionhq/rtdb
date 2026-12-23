import RTDB.Query.Plan

set_option autoImplicit false

/-!
# The meaning of a query, executed

`Query` is a small language of nested queries over nullable integers. Each has a plan of `Plan.Logical` (`meaning`), an
answer that is computed (`answer`) and a SQL text (`text`). `the_answer` proves that the computed answer is allowed and that
every allowed answer has the same rows, in the same order for a `page`. So the answer is what any correct executor returns.

`fixture` writes generated queries with their answers. The Rust test `rtdb-sql` `tests/meaning.rs` runs each text through the
parser, the planner and the executor, in pages of several sizes, and compares. What the proofs do not cover is under
test there: that the SQL text reads as this plan, and all the Rust that moves rows.
-/

namespace RTDB.Query.Exec

open RTDB.Query.Relational
open RTDB.Query.OuterJoin (JoinKind)
open RTDB.Query.Semantics
open RTDB.Query.Plan (Logical Allows SetOperator)

abbrev Cell := Option Int
abbrev Row := List Cell

def cell (row : Row) (column : Nat) : Cell := row.getD column none

/-! ## Conditions -/

inductive Condition where
  | columns (op : Comparison) (left right : Nat)
  | value (op : Comparison) (column : Nat) (value : Int)
  | absent (column : Nat)
  | both (left right : Condition)
  | either (left right : Condition)
  | negated (inner : Condition)

def Condition.truth : Condition → Row → Truth
  | .columns op a b, row => compared compare op (cell row a) (cell row b)
  | .value op a v, row => compared compare op (cell row a) (some v)
  | .absent a, row => some (cell row a).isNone
  | .both p q, row => conj (p.truth row) (q.truth row)
  | .either p q, row => disj (p.truth row) (q.truth row)
  | .negated p, row => neg (p.truth row)

/-! ## Aggregates -/

inductive Measure where
  | rows
  | count (column : Nat)
  | sum (column : Nat)
  | least (column : Nat)
  | greatest (column : Nat)

def Measure.over : Measure → List Row → Cell
  | .rows, group => some group.length
  | .count a, group => some (Aggregates.count (group.map fun row => cell row a))
  | .sum a, group => Aggregates.sum (group.map fun row => cell row a)
  | .least a, group => Aggregates.extremum compare true (group.map fun row => cell row a)
  | .greatest a, group => Aggregates.extremum compare false (group.map fun row => cell row a)

private theorem swapped (a b : Int) : compare b a = (compare a b).swap := Std.OrientedOrd.eq_swap

private theorem below (a b c : Int) (ab : compare a b ≠ .gt) (bc : compare b c ≠ .gt) : compare a c ≠ .gt := by
  have le : ∀ {o : Ordering}, o ≠ .gt ↔ o.isLE = true := by intro o; cases o <;> decide
  exact le.mpr (Std.TransOrd.isLE_trans (le.mp ab) (le.mp bc))

private theorem tied {a b : Int} (ab : compare a b ≠ .gt) (ba : compare b a ≠ .gt) : a = b := by
  rw [swapped a b] at ba
  apply Std.LawfulEqOrd.eq_of_compare
  cases h : compare a b with
  | eq => rfl
  | lt => rw [h] at ba; exact absurd rfl ba
  | gt => exact absurd h ab

theorem extremum_row_order_free (minimum : Bool) : RowOrderFree (Aggregates.extremum (α := Int) compare minimum) := by
  intro xs ys h
  have same := Aggregates.present_perm h
  cases hx : Aggregates.extremum compare minimum xs with
  | none =>
    have empty := (Aggregates.extremum_none_iff compare minimum xs).mp hx
    exact ((Aggregates.extremum_none_iff compare minimum ys).mpr (same.length_eq ▸ empty)).symm
  | some a =>
    cases hy : Aggregates.extremum compare minimum ys with
    | none =>
      have empty := (Aggregates.extremum_none_iff compare minimum ys).mp hy
      rw [(Aggregates.extremum_none_iff compare minimum xs).mpr (same.length_eq.trans empty)] at hx
      exact nomatch hx
    | some b =>
      have a_there := same.mem_iff.mp (Aggregates.extremum_mem compare minimum xs a hx)
      have b_there := same.mem_iff.mpr (Aggregates.extremum_mem compare minimum ys b hy)
      cases minimum with
      | true =>
        exact congrArg some (tied (Aggregates.extremum_least compare swapped below xs a hx b b_there)
          (Aggregates.extremum_least compare swapped below ys b hy a a_there))
      | false =>
        exact congrArg some (tied (Aggregates.extremum_greatest compare swapped below ys b hy a a_there)
          (Aggregates.extremum_greatest compare swapped below xs a hx b b_there))

theorem Measure.free : ∀ m : Measure, RowOrderFree m.over
  | .rows => fun _ _ h => congrArg (fun n : Nat => (some (n : Int) : Cell)) h.length_eq
  | .count a => fun _ _ h =>
    congrArg (fun n : Nat => (some (n : Int) : Cell)) (count_row_order_free _ _ (h.map fun row => cell row a))
  | .sum a => sum_row_order_free.over fun row => cell row a
  | .least a => (extremum_row_order_free true).over fun row => cell row a
  | .greatest a => (extremum_row_order_free false).over fun row => cell row a

/-! ## Queries -/

/-- The joins that SQL writes with a condition. A semi join is `EXISTS`, an anti join `NOT EXISTS`. -/
inductive Shape where
  | inner | left | right | full | semi | anti

def Shape.kind : Shape → JoinKind
  | .inner => .inner
  | .left => .left
  | .right => .right
  | .full => .full
  | .semi => .semi
  | .anti => .anti

def Shape.onlyLeft : Shape → Bool
  | .semi | .anti => true
  | _ => false

inductive Query where
  | table (width : Nat) (rows : List Row)
  | filter (condition : Condition) (input : Query)
  | pick (columns : List Nat) (input : Query)
  | join (shape : Shape) (on : Condition) (left right : Query)
  | append (left right : Query)
  | set (op : SetOperator) (left right : Query)
  | distinct (input : Query)
  | group (keys : List Nat) (measures : List Measure) (input : Query)
  /-- Aggregates without `GROUP BY`. -/
  | total (measures : List Measure) (input : Query)
  /-- The left rows whose column `a` is `IN` column `b` of the right side, or `NOT IN` it. -/
  | member (negated : Bool) (a b : Nat) (left right : Query)
  /-- `ORDER BY` every column, NULL first, then `OFFSET` and `LIMIT`. -/
  | page (offset : Nat) (fetch : Option Nat) (input : Query)

def Query.width : Query → Nat
  | .table width _ => width
  | .filter _ q => q.width
  | .pick columns _ => columns.length
  | .join shape _ l r => if shape.onlyLeft then l.width else l.width + r.width
  | .append l _ => l.width
  | .set _ l _ => l.width
  | .distinct q => q.width
  | .group keys measures _ => keys.length + measures.length
  | .total measures _ => measures.length
  | .member _ _ _ l _ => l.width
  | .page _ _ q => q.width

/-- The columns of a side that the join leaves absent are NULL. -/
def padded (width : Nat) (side : Option Row) : Row := side.getD (List.replicate width none)

def pair (shape : Shape) (l r : Nat) (sides : Option Row × Option Row) : Row :=
  if shape.onlyLeft then padded l sides.1 else padded l sides.1 ++ padded r sides.2

def joining (shape : Shape) (on : Condition) (l r : Nat) : Plan.Join Row where
  kind := shape.kind
  on a b := on.truth (a ++ b)
  make := pair shape l r

def grouping (keys : List Nat) (measures : List Measure) : Plan.Grouping Row where
  key row := keys.map (cell row)
  aggregate rows := measures.map fun m => m.over rows
  make x := x.1 ++ x.2
  free := fun _ _ h => List.map_congr_left fun m _ => m.free _ _ h

def totalling (measures : List Measure) : Plan.Total Row where
  aggregate rows := measures.map fun m => m.over rows
  free := fun _ _ h => List.map_congr_left fun m _ => m.free _ _ h

def equated (a b : Nat) (x y : Row) : Truth := compared compare .eq (cell x a) (cell y b)

/-- `IN` as a semi join. `NOT IN` is an anti join whose condition holds unless the values are known to differ. -/
def membership (negated : Bool) (a b width : Nat) : Plan.Join Row where
  kind := if negated then .anti else .semi
  on := if negated then unlessFalse (equated a b) else equated a b
  make := fun sides => padded width sides.1

def rowLe (a b : Row) : Bool := (compare a b).isLE

private theorem rowLe_trans (a b c : Row) (ab : rowLe a b = true) (bc : rowLe b c = true) : rowLe a c = true :=
  Std.TransOrd.isLE_trans ab bc

private theorem rowLe_total (a b : Row) : (rowLe a b || rowLe b a) = true := by
  have swap : compare b a = (compare a b).swap := Std.OrientedOrd.eq_swap
  unfold rowLe
  rw [swap]
  cases compare a b <;> rfl

private theorem rowLe_antisymm {a b : Row} (ab : rowLe a b = true) (ba : rowLe b a = true) : a = b := by
  have swap : compare b a = (compare a b).swap := Std.OrientedOrd.eq_swap
  unfold rowLe at ab ba
  rw [swap] at ba
  apply Std.LawfulEqOrd.eq_of_compare
  cases h : compare a b with
  | eq => rfl
  | lt => rw [h] at ba; exact nomatch ba
  | gt => rw [h] at ab; exact nomatch ab

/-- The plan that the query is. -/
def Query.meaning : Query → Logical Row
  | .table _ rows => .rows rows
  | .filter c q => .select c.truth q.meaning
  | .pick columns q => .project (fun row => columns.map (cell row)) q.meaning
  | .join shape on l r => .join (joining shape on l.width r.width) l.meaning r.meaning
  | .append l r => .append l.meaning r.meaning
  | .set op l r => .set op l.meaning r.meaning
  | .distinct q => .distinct q.meaning
  | .group keys measures q => .group (grouping keys measures) q.meaning
  | .total measures q => .total (totalling measures) q.meaning
  | .member negated a b l r => .join (membership negated a b l.width) l.meaning r.meaning
  | .page offset fetch q => .slice offset fetch (.sort rowLe q.meaning)

def Query.answer : Query → List Row
  | .table _ rows => rows
  | .filter c q => Relational.select c.truth q.answer
  | .pick columns q => q.answer.map fun row => columns.map (cell row)
  | .join shape on l r =>
    let j := joining shape on l.width r.width
    (joined j.kind j.on l.answer r.answer).map j.make
  | .append l r => l.answer ++ r.answer
  | .set op l r => op.rows l.answer r.answer
  | .distinct q => Semantics.distinct q.answer
  | .group keys measures q =>
    let g := grouping keys measures
    (groups g.key g.aggregate q.answer).map g.make
  | .total measures q => [measures.map fun m => m.over q.answer]
  -- SQL's own words: the row is kept where the mark, or its negation, is true.
  | .member negated a b l r =>
    l.answer.filter fun x =>
      let mark := markOf (equated a b) x r.answer
      admits (if negated then neg mark else mark)
  | .page offset fetch q => Semantics.slice offset fetch (q.answer.mergeSort rowLe)

/-- Whether the query fixes the order of its rows. -/
def Query.ordered : Query → Bool
  | .page .. => true
  | _ => false

/-! ## The answer is the only one -/

private theorem joined_perm (kind : JoinKind) (on : Row → Row → Truth) {l l' r r' : List Row} (left : l.Perm l')
    (right : r.Perm r') : (joined kind on l r).Perm (joined kind on l' r') := by
  have left : Same .bag l l' := left
  have right : Same .bag r r' := right
  cases kind with
  | inner | cross => exact map_same (m := .bag) _ (join_same _ left right)
  | left | single => exact map_same (m := .bag) _ (leftJoin_same _ left right)
  | right => exact map_same (m := .bag) _ (leftJoin_same _ right left)
  | full => exact fullJoin_same _ left right
  | semi => exact map_same (m := .bag) _ (semiJoin_same _ left right.toMembers)
  | anti => exact map_same (m := .bag) _ (antiJoin_same _ left right.toMembers)

private theorem set_perm (op : SetOperator) {l l' r r' : List Row} (left : l.Perm l') (right : r.Perm r') :
    (op.rows l r).Perm (op.rows l' r') := by
  have left : Same .bag l l' := left
  have right : Same .bag r r' := right
  cases op with
  | intersect => exact distinct_same (semiJoin_same together left.toMembers right.toMembers)
  | intersectAll => exact intersectAll_same left right
  | except => exact distinct_same (antiJoin_same together left.toMembers right.toMembers)
  | exceptAll => exact exceptAll_same left right

/-- The rows that `IN` and `NOT IN` keep are those of the joins that the planner makes of them. -/
private theorem member_is_joined (negated : Bool) (a b width : Nat) (l r : List Row) :
    (joined (membership negated a b width).kind (membership negated a b width).on l r).map
        (membership negated a b width).make
      = l.filter fun x => admits (if negated then neg (markOf (equated a b) x r) else markOf (equated a b) x r) := by
  have back : ∀ rows : List Row, (rows.map fun x => ((some x, none) : Option Row × Option Row)).map
      (membership negated a b width).make = rows := by
    intro rows
    rw [List.map_map]
    exact List.map_id' rows
  cases negated with
  | false =>
    show ((OuterJoin.semiJoin (equated a b) l r).map _).map _ = _
    rw [back]
    exact List.filter_congr fun x _ => (admits_mark (equated a b) x r).symm
  | true =>
    show ((OuterJoin.antiJoin (unlessFalse (equated a b)) l r).map _).map _ = _
    rw [back]
    exact List.filter_congr fun x _ => (admits_negated_mark (equated a b) x r).symm

private theorem sorted_once {a b : List Row} (same : a.Perm b) (sorted : a.Pairwise fun x y => rowLe x y = true) :
    a = b.mergeSort rowLe := by
  apply List.Perm.eq_of_pairwise (le := fun x y => rowLe x y = true)
  · intro x y _ _ xy yx
    exact rowLe_antisymm xy yx
  · exact sorted
  · exact List.pairwise_mergeSort rowLe_trans rowLe_total b
  · exact same.trans (List.mergeSort_perm b rowLe).symm

/-- The computed answer is allowed, and it is the only one: every allowed answer has its rows, and those of a page in its
order. -/
theorem the_answer : ∀ q : Query, Allows q.meaning q.answer ∧
    ∀ out, Allows q.meaning out → out.Perm q.answer ∧ (q.ordered = true → out = q.answer)
  | .table _ rows => ⟨List.Perm.refl _, fun _ h => ⟨h, fun e => nomatch e⟩⟩
  | .filter c q => by
    have ⟨made, only⟩ := the_answer q
    refine ⟨⟨_, made, rfl⟩, fun out h => ⟨?_, fun e => nomatch e⟩⟩
    obtain ⟨x, hx, e⟩ := h
    exact e ▸ (only x hx).1.filter _
  | .pick columns q => by
    have ⟨made, only⟩ := the_answer q
    refine ⟨⟨_, made, rfl⟩, fun out h => ⟨?_, fun e => nomatch e⟩⟩
    obtain ⟨x, hx, e⟩ := h
    exact e ▸ (only x hx).1.map _
  | .join shape on l r => by
    have ⟨madeL, onlyL⟩ := the_answer l
    have ⟨madeR, onlyR⟩ := the_answer r
    refine ⟨⟨_, _, madeL, madeR, List.Perm.refl _⟩, fun out h => ⟨?_, fun e => nomatch e⟩⟩
    obtain ⟨x, y, hx, hy, e⟩ := h
    exact e.trans ((joined_perm _ _ (onlyL x hx).1 (onlyR y hy).1).map _)
  | .append l r => by
    have ⟨madeL, onlyL⟩ := the_answer l
    have ⟨madeR, onlyR⟩ := the_answer r
    refine ⟨⟨_, _, madeL, madeR, List.Perm.refl _⟩, fun out h => ⟨?_, fun e => nomatch e⟩⟩
    obtain ⟨x, y, hx, hy, e⟩ := h
    exact e.trans ((onlyL x hx).1.append (onlyR y hy).1)
  | .set op l r => by
    have ⟨madeL, onlyL⟩ := the_answer l
    have ⟨madeR, onlyR⟩ := the_answer r
    refine ⟨⟨_, _, madeL, madeR, List.Perm.refl _⟩, fun out h => ⟨?_, fun e => nomatch e⟩⟩
    obtain ⟨x, y, hx, hy, e⟩ := h
    exact e.trans (set_perm op (onlyL x hx).1 (onlyR y hy).1)
  | .distinct q => by
    have ⟨made, only⟩ := the_answer q
    refine ⟨⟨_, made, List.Perm.refl _⟩, fun out h => ⟨?_, fun e => nomatch e⟩⟩
    obtain ⟨x, hx, e⟩ := h
    have same : Same .bag x q.answer := (only x hx).1
    exact e.trans (distinct_same same.toMembers)
  | .group keys measures q => by
    have ⟨made, only⟩ := the_answer q
    refine ⟨⟨_, made, List.Perm.refl _⟩, fun out h => ⟨?_, fun e => nomatch e⟩⟩
    obtain ⟨x, hx, e⟩ := h
    have same : (groups _ _ x).Perm (groups _ _ q.answer) :=
      groups_same (grouping keys measures).key (grouping keys measures).free (only x hx).1
    exact e.trans (same.map _)
  | .total measures q => by
    have ⟨made, only⟩ := the_answer q
    refine ⟨⟨_, made, rfl⟩, fun out h => ⟨?_, fun e => nomatch e⟩⟩
    obtain ⟨x, hx, e⟩ := h
    rw [e, (totalling measures).free _ _ (only x hx).1]
    exact List.Perm.refl _
  | .member negated a b l r => by
    have ⟨madeL, onlyL⟩ := the_answer l
    have ⟨madeR, onlyR⟩ := the_answer r
    have same := member_is_joined negated a b l.width l.answer r.answer
    refine ⟨⟨_, _, madeL, madeR, List.Perm.of_eq same.symm⟩, fun out h => ⟨?_, fun e => nomatch e⟩⟩
    obtain ⟨x, y, hx, hy, e⟩ := h
    exact (e.trans ((joined_perm _ _ (onlyL x hx).1 (onlyR y hy).1).map _)).trans (List.Perm.of_eq same)
  | .page offset fetch q => by
    have ⟨made, only⟩ := the_answer q
    have sorts : ∀ {x s : List Row}, Allows q.meaning x → s.Perm x → s.Pairwise (fun a b => rowLe a b = true) →
        s = q.answer.mergeSort rowLe := fun hx same sorted => sorted_once (same.trans (only _ hx).1) sorted
    have one : ∀ out, Allows (Query.page offset fetch q).meaning out → out = (Query.page offset fetch q).answer := by
      intro out h
      obtain ⟨s, ⟨x, hx, same, sorted⟩, e⟩ := h
      exact e.trans (congrArg _ (sorts hx same sorted))
    refine ⟨⟨_, ⟨_, made, List.mergeSort_perm _ _, ?_⟩, rfl⟩, fun out h => ⟨one out h ▸ List.Perm.refl _, fun _ => one out h⟩⟩
    exact List.pairwise_mergeSort rowLe_trans rowLe_total _

/-! ## The SQL text -/

def Comparison.text : Comparison → String
  | .eq => "="
  | .ne => "<>"
  | .lt => "<"
  | .le => "<="
  | .gt => ">"
  | .ge => ">="

def Condition.text (name : Nat → String) : Condition → String
  | .columns op a b => s!"{name a} {Comparison.text op} {name b}"
  | .value op a v => s!"{name a} {Comparison.text op} {v}"
  | .absent a => s!"{name a} IS NULL"
  | .both p q => s!"({p.text name} AND {q.text name})"
  | .either p q => s!"({p.text name} OR {q.text name})"
  | .negated p => s!"(NOT {p.text name})"

def Measure.text : Measure → String
  | .rows => "COUNT(*)"
  | .count a => s!"COUNT(q.c{a})"
  | .sum a => s!"SUM(q.c{a})"
  | .least a => s!"MIN(q.c{a})"
  | .greatest a => s!"MAX(q.c{a})"

def commas (parts : List String) : String := String.intercalate ", " parts

/-- A select list that names the outputs `c0`, `c1` and so on. -/
def outputs (from_ : Nat) (parts : List String) : String := commas (parts.mapIdx fun i part => s!"{part} AS c{from_ + i}")

def side (name : String) (width : Nat) : List String := (List.range width).map fun i => s!"{name}.c{i}"

def cellText : Cell → String
  | none => "NULL"
  | some v => toString v

def tableText (width : Nat) (rows : List Row) : String :=
  let literal (row : Row) := s!"({commas (row.map cellText)})"
  let columns := commas ((List.range width).map fun i => s!"c{i}")
  let body := if rows.isEmpty then [List.replicate width (some 0)] else rows
  s!"SELECT {outputs 0 ((List.range width).map fun i => s!"CAST(t.c{i} AS BIGINT)")} FROM (VALUES {commas (body.map literal)}) t({columns})"
    ++ if rows.isEmpty then " WHERE FALSE" else ""

def Query.text : Query → String
  | .table width rows => tableText width rows
  | .filter c q => s!"SELECT {outputs 0 (side "q" q.width)} FROM ({q.text}) q WHERE {c.text fun i => s!"q.c{i}"}"
  | .pick columns q => s!"SELECT {outputs 0 (columns.map fun i => s!"q.c{i}")} FROM ({q.text}) q"
  | .join shape on l r =>
    let name (i : Nat) := if i < l.width then s!"l.c{i}" else s!"r.c{i - l.width}"
    let exists_ (word : String) :=
      s!"SELECT {outputs 0 (side "l" l.width)} FROM ({l.text}) l WHERE {word} (SELECT 1 FROM ({r.text}) r WHERE {on.text name})"
    let keeps (word : String) :=
      s!"SELECT {outputs 0 (side "l" l.width ++ side "r" r.width)} FROM ({l.text}) l {word} JOIN ({r.text}) r ON {on.text name}"
    match shape with
    | .semi => exists_ "EXISTS"
    | .anti => exists_ "NOT EXISTS"
    | .inner => keeps "INNER"
    | .left => keeps "LEFT"
    | .right => keeps "RIGHT"
    | .full => keeps "FULL"
  | .append l r => both "UNION ALL" l.text r.text l.width
  | .set op l r =>
    let word := match op with
      | .intersect => "INTERSECT"
      | .intersectAll => "INTERSECT ALL"
      | .except => "EXCEPT"
      | .exceptAll => "EXCEPT ALL"
    both word l.text r.text l.width
  | .distinct q => s!"SELECT DISTINCT {outputs 0 (side "q" q.width)} FROM ({q.text}) q"
  | .group keys measures q =>
    let named := keys.map fun i => s!"q.c{i}"
    s!"SELECT {outputs 0 (named ++ measures.map Measure.text)} FROM ({q.text}) q GROUP BY {commas named}"
  | .total measures q => s!"SELECT {outputs 0 (measures.map Measure.text)} FROM ({q.text}) q"
  | .member negated a b l r =>
    let word := if negated then "NOT IN" else "IN"
    s!"SELECT {outputs 0 (side "l" l.width)} FROM ({l.text}) l WHERE l.c{a} {word} (SELECT r.c{b} FROM ({r.text}) r)"
  | .page offset fetch q =>
    let order := commas ((side "q" q.width).map fun name => s!"{name} ASC NULLS FIRST")
    s!"SELECT {outputs 0 (side "q" q.width)} FROM ({q.text}) q ORDER BY {order} OFFSET {offset}"
      ++ match fetch with
        | some count => s!" LIMIT {count}"
        | none => ""
where
  both (word left right : String) (width : Nat) : String :=
    s!"SELECT {outputs 0 (side "l" width)} FROM ({left}) l {word} SELECT {outputs 0 (side "r" width)} FROM ({right}) r"

/-! ## Generated queries

The generator is a linear congruence, so the fixture is the same on every machine. -/

abbrev Draw := StateM Nat

def below_ (bound : Nat) : Draw Nat := do
  let next := ((← get) * 6364136223846793005 + 1442695040888963407) % 18446744073709551616
  set next
  pure (next / 4294967296 % bound)

def drawn {α : Type} (first : α) (more : List α) : Draw α := do
  pure ((first :: more).getD (← below_ (more.length + 1)) first)

def listed {α : Type} (count : Nat) (one : Draw α) : Draw (List α) := (List.range count).mapM fun _ => one

/-- Few values, so that rows meet, repeat and are absent often. -/
def drawCell : Draw Cell := drawn none [some 0, some 1, some 1, some 2, some (-1)]

def drawTable (width : Nat) : Draw Query := do
  pure (.table width (← listed (← drawn 0 [2, 3, 4, 5, 6, 7, 8, 9]) (listed width drawCell)))

def drawComparison : Draw Comparison := drawn .eq [.eq, .eq, .ne, .lt, .le, .gt, .ge]

def drawCondition (width : Nat) : Nat → Draw Condition
  | 0 => do
    match ← below_ 5 with
    | 0 => pure (.absent (← below_ width))
    | 1 | 2 => pure (.columns (← drawComparison) (← below_ width) (← below_ width))
    | _ => pure (.value (← drawComparison) (← below_ width) ((← below_ 4 : Nat) - 1))
  | fuel + 1 => do
    match ← below_ 6 with
    | 0 => pure (.both (← drawCondition width fuel) (← drawCondition width fuel))
    | 1 => pure (.either (← drawCondition width fuel) (← drawCondition width fuel))
    | 2 => pure (.negated (← drawCondition width fuel))
    | _ => drawCondition width 0

/-- A join condition: often an equation of the two sides, which a hash join reads as its key, and more beside it. -/
def drawOn (l r : Nat) : Draw Condition := do
  let equation := Condition.columns .eq (← below_ l) (l + (← below_ r))
  match ← below_ 5 with
  | 0 | 1 => pure equation
  | 2 | 3 => pure (.both equation (← drawCondition (l + r) 1))
  | _ => drawCondition (l + r) 1

def drawMeasure (width : Nat) : Draw Measure := do
  let column ← below_ width
  drawn .rows [.count column, .sum column, .least column, .greatest column]

/-- A query of the given width. -/
def drawQuery : Nat → Nat → Draw Query
  | 0, width => drawTable width
  | fuel + 1, width => do
    match ← below_ 16 with
    | 0 => drawTable width
    | 1 | 2 => pure (.filter (← drawCondition width 2) (← drawQuery fuel width))
    | 3 =>
      let inner := 1 + (← below_ 3)
      pure (.pick (← listed width (below_ inner)) (← drawQuery fuel inner))
    | 4 | 5 | 6 =>
      let l := 1 + (← below_ 2)
      let r := 1 + (← below_ 2)
      let shape ← drawn Shape.inner [.left, .right, .full]
      let joined := Query.join shape (← drawOn l r) (← drawQuery fuel l) (← drawQuery fuel r)
      pure (.pick (← listed width (below_ (l + r))) joined)
    | 7 | 8 =>
      let r := 1 + (← below_ 2)
      pure (.join (← drawn .semi [.anti]) (← drawOn width r) (← drawQuery fuel width) (← drawQuery fuel r))
    | 9 => pure (.append (← drawQuery fuel width) (← drawQuery fuel width))
    | 10 =>
      let op ← drawn SetOperator.intersect [.intersectAll, .except, .exceptAll]
      pure (.set op (← drawQuery fuel width) (← drawQuery fuel width))
    | 11 => pure (.distinct (← drawQuery fuel width))
    | 12 | 13 =>
      let r := 1 + (← below_ 2)
      pure (.member (← drawn true [false]) (← below_ width) (← below_ r) (← drawQuery fuel width) (← drawQuery fuel r))
    | 14 =>
      let inner := 1 + (← below_ 2)
      pure (.total (← listed width (drawMeasure inner)) (← drawQuery fuel inner))
    | _ =>
      if width < 2 then
        drawPage fuel width
      else
        let inner := 1 + (← below_ 2)
        pure (.group [← below_ inner] (← listed (width - 1) (drawMeasure inner)) (← drawQuery fuel inner))
where
  drawPage (fuel width : Nat) : Draw Query := do
    pure (.page (← below_ 3) (← drawn none [some 0, some 1, some 2, some 4]) (← drawQuery fuel width))

def drawTop : Draw Query := do
  let width := 1 + (← below_ 3)
  let q ← drawQuery 3 width
  if (← below_ 3) = 0 then
    pure (.page (← below_ 3) (← drawn none [some 1, some 3, some 5]) q)
  else
    pure q

def rowText (row : Row) : String := String.intercalate "," (row.map cellText)

def Query.line (q : Query) : String :=
  String.intercalate "\t" [if q.ordered then "ordered" else "bag", String.intercalate ";" (q.answer.map rowText), q.text]

/-- 300 queries that answer with rows and 100 that answer with none. -/
def fixture : String :=
  let drawn := ((List.range 1200).mapM fun _ => drawTop).run' 23
  let (empty, full) := drawn.partition fun q => q.answer.isEmpty
  String.intercalate "\n" ((full.take 300 ++ empty.take 100).map Query.line) ++ "\n"

end RTDB.Query.Exec

#print axioms RTDB.Query.Exec.the_answer
