import RTDB.Core.Relational

namespace RTDB.Query.OuterJoin

/-! Truth, admission and conjunction are those of `RTDB.Query.Relational`. -/

abbrev Truth := RTDB.Query.Relational.Truth

abbrev accepts : Truth → Bool := RTDB.Query.Relational.admits

abbrev conjunction : Truth → Truth → Truth := RTDB.Query.Relational.conj

theorem accepts_conjunction (left right : Truth) :
    accepts (conjunction left right) = (accepts left && accepts right) :=
  RTDB.Query.Relational.admits_conj left right

theorem an_unknown_predicate_does_not_accept : accepts none = false := by
  rfl

def matchFor (on : Left → Right → Truth) (left : Left) (right : List Right) : List (Option Right) :=
  match right.filter (fun row => accepts (on left row)) with
  | [] => [none]
  | head :: rest => (head :: rest).map some

def leftJoin (on : Left → Right → Truth) (left : List Left) (right : List Right) : List (Left × Option Right) :=
  left.flatMap fun row => (matchFor on row right).map (fun matched => (row, matched))

/-- A left join keeps every left row. -/
theorem left_join_keeps_every_left_row {Left Right : Type} (on : Left → Right → Truth) (left : List Left)
    (right : List Right) (row : Left) (kept : row ∈ left) : ∃ matched, (row, matched) ∈ leftJoin on left right := by
  have some_match : ∃ matched, matched ∈ matchFor on row right := by
    cases h : right.filter (fun item => accepts (on row item)) with
    | nil => exact ⟨none, by simp [matchFor, h]⟩
    | cons head rest => exact ⟨some head, by simp [matchFor, h]⟩
  obtain ⟨matched, found⟩ := some_match
  exact ⟨matched, List.mem_flatMap.mpr ⟨row, kept, List.mem_map.mpr ⟨matched, found, rfl⟩⟩⟩

/-- A left row that no right row matches is extended with NULL, once. -/
theorem unmatched_left_row_is_null_extended {Left Right : Type} (on : Left → Right → Truth) (row : Left)
    (right : List Right) (unmatched : ∀ item ∈ right, accepts (on row item) = false) :
    matchFor on row right = [none] := by
  have nothing_kept : right.filter (fun item => accepts (on row item)) = [] := by
    induction right with
    | nil => rfl
    | cons item rest ih =>
      rw [List.filter_cons, ite_eq_right (by simp [unmatched item (by simp)])]
      exact ih (fun other found => unmatched other (by simp [found]))
  unfold matchFor
  rw [nothing_kept]

/-! ## The hash join's null extension

A hash join probes one side against a table built from the other. It keeps a probe row by extending it with NULL when
nothing matched it (`extendsProbe`), and a build row by tracking whether a probe row matched it. Which sides are kept is
`JoinKind.extendsSide`. One kept probe row's output is `matchFor` (`probe_output_is_match`), and
`Semantics.hash_join_is_kept` proves the whole join for either build side.
Rust: `rtdb-query-operators` `join_sides` (Verus area and link area `join_sides`). -/

/-- A probe row is extended with NULL when its side is kept and no build row matched it. -/
def extendsProbe (keeps matched : Bool) : Bool := keeps && !matched

/-- What a hash join emits for one probe row: each accepted build row, then NULL if the row is kept unmatched. -/
def probeOutput {Left Right : Type} (keeps : Bool) (on : Left → Right → Truth) (row : Left) (build : List Right) :
    List (Option Right) :=
  (build.filter fun item => accepts (on row item)).map some ++
    (if extendsProbe keeps !(build.filter fun item => accepts (on row item)).isEmpty then [none] else [])

/-- A kept probe row's output is the left join's match for it. -/
theorem probe_output_is_match {Left Right : Type} (on : Left → Right → Truth) (row : Left) (build : List Right) :
    probeOutput true on row build = matchFor on row build := by
  unfold probeOutput matchFor
  cases build.filter (fun item => accepts (on row item)) with
  | nil => rfl
  | cons head rest => simp [extendsProbe]

/-- An unkept probe row emits its matches only: an inner join drops a row nothing matched. -/
theorem unkept_probe_output {Left Right : Type} (on : Left → Right → Truth) (row : Left) (build : List Right) :
    probeOutput false on row build = (build.filter fun item => accepts (on row item)).map some := by
  simp [probeOutput, extendsProbe]

/-! ## Semi and anti joins

A semi join emits a left row once when some right row's ON is true (`EXISTS`), an anti join when none is
(`NOT EXISTS`). The one decision is `keepsMember` (Rust `join_sides::keeps_member`, link area `join_sides`), which every
membership probe of `batch_join.rs` calls. The two joins split the left side between them (`semi_anti_partition`), a
semi join emits exactly the rows with a true match (`mem_semiJoin`), and an unknown ON is no match, so an anti join keeps
a row whose ON is unknown for every right row (`Controls.anti_keeps_unknown`). -/

/-- Whether a semi (`semi`) or anti join emits a left row, given whether some right row matched it. -/
def keepsMember : Bool → Bool → Bool
  | true, matched => matched
  | false, matched => !matched

/-- Whether a row of an index can still answer a search. With `all` a row answers once. Rust `take_once::stands_for`. -/
def standsFor (all taken : Bool) : Bool := !all || !taken

/-- Whether a row is taken once it answered. Rust `take_once::taken_after`. -/
def takenAfter (all taken : Bool) : Bool := all || taken

/-- Some right row's ON is true for `row`. -/
def matched {Left Right : Type} (on : Left → Right → Truth) (row : Left) (right : List Right) : Bool :=
  right.any fun item => accepts (on row item)

def semiJoin {Left Right : Type} (on : Left → Right → Truth) (left : List Left) (right : List Right) : List Left :=
  left.filter fun row => keepsMember true (matched on row right)

def antiJoin {Left Right : Type} (on : Left → Right → Truth) (left : List Left) (right : List Right) : List Left :=
  left.filter fun row => keepsMember false (matched on row right)

theorem filter_split {α : Type} (p : α → Bool) :
    ∀ l : List α, (l.filter p).length + (l.filter fun x => !p x).length = l.length
  | [] => rfl
  | x :: xs => by
    have ih := filter_split p xs
    cases h : p x
    · rw [List.filter_cons_of_neg (p := p) (a := x) (l := xs) (by simp [h]),
        List.filter_cons_of_pos (p := fun y => !p y) (a := x) (l := xs) (by simp [h])]
      simp only [List.length_cons]
      omega
    · rw [List.filter_cons_of_pos (p := p) (a := x) (l := xs) (by simp [h]),
        List.filter_cons_of_neg (p := fun y => !p y) (a := x) (l := xs) (by simp [h])]
      simp only [List.length_cons]
      omega

/-- Every left row goes to exactly one of the semi and the anti join. -/
theorem semi_anti_partition {Left Right : Type} (on : Left → Right → Truth) (left : List Left) (right : List Right) :
    (semiJoin on left right).length + (antiJoin on left right).length = left.length :=
  filter_split (fun row => matched on row right) left

/-- A semi join emits exactly the left rows some right row matches with a true ON. -/
theorem mem_semiJoin {Left Right : Type} (on : Left → Right → Truth) (left : List Left) (right : List Right)
    (row : Left) : row ∈ semiJoin on left right ↔ row ∈ left ∧ ∃ item ∈ right, accepts (on row item) = true := by
  unfold semiJoin
  simp [List.mem_filter, keepsMember, matched, List.any_eq_true]

/-! ### Marked joins

A marked join gives each probe row the truth of `x IN (build keys)`. It does not compare the row with every key: an index
answers whether a key equals it (`none` for a NULL probe key), and two facts of the build side say whether there is no key
and whether one is NULL. `marked` decides from these alone, and `marked_is_within` shows that it is the three-valued
disjunction of the comparisons, `Relational.within`. Rust: `join_sides::BuildKeys` (Verus area and link area
`join_sides`). -/

/-- The first bit records emptiness and the second records any NULL key. -/
def initialBuild : Bool × Bool := (true, false)

def extendBuild (held added : Bool) : Bool × Bool := (false, held || added)

def addBuildKey {α : Type} (facts : Bool × Bool) (key : Option α) : Bool × Bool :=
  extendBuild facts.2 key.isNone

/-- Every page extends the previous facts, including an empty page after a NULL. -/
theorem build_summary {α : Type} (values : List (Option α)) (facts : Bool × Bool) :
    values.foldl addBuildKey facts = (facts.1 && values.isEmpty, facts.2 || values.any Option.isNone) := by
  induction values generalizing facts with
  | nil => simp
  | cons key rest ih =>
    rw [List.foldl_cons, ih]
    simp [addBuildKey, extendBuild, List.any_cons, Bool.or_assoc]

/-- The mark of a probe row. -/
def marked (equal : Option Bool) (empty null : Bool) : Truth :=
  if empty then some false
  else match equal with
    | none => none
    | some found => if found then some true else if null then none else some false

/-- The mark is `x IN (values)`. -/
theorem marked_is_within {α : Type} (order : α → α → Ordering) (x : Option α) (values : List (Option α)) :
    marked (x.map fun _ => values.any fun v => RTDB.Query.Relational.compared order .eq x v == some true)
      values.isEmpty (values.any Option.isNone) = RTDB.Query.Relational.within order x values := by
  cases x with
  | none =>
    rw [RTDB.Query.Relational.within_absent]
    cases values <;> rfl
  | some a =>
    rw [RTDB.Query.Relational.within_present]
    cases values <;> rfl

/-- Computing the two build facts incrementally gives the SQL mark over the whole input. -/
theorem marked_from_fold {α : Type} (order : α → α → Ordering) (x : Option α) (values : List (Option α)) :
    marked (x.map fun _ => values.any fun v => RTDB.Query.Relational.compared order .eq x v == some true)
      (values.foldl addBuildKey initialBuild).1 (values.foldl addBuildKey initialBuild).2 =
        RTDB.Query.Relational.within order x values := by
  simpa [build_summary, initialBuild] using marked_is_within order x values

/-- A marked join that forgets the NULL build keys answers false where `NOT IN` must admit no row. -/
theorem a_forgotten_null_admits_a_row :
    marked (some false) false false = some false ∧ marked (some false) false true = none := ⟨rfl, rfl⟩

/-! ### Shared hash buckets of an anti join

An anti join with only `=` keys probes the build table's hash buckets directly when, for every key, the build
column's family and the probe column's family share buckets (`sharesBuckets`, Rust `join_sides::shares_buckets`,
link area `join_sides`); otherwise it reads every build row. A key value's family holds the order ranks of its values
(`inFamily`: Rust `order.rs` `family_rank`, integers and doubles both rank 2, text 10 and binary 11; a NULL key holds
none, as it equals nothing). Values equal under the ranked order share a rank (`ranked_eq_rank`), so families that
can hold equal values share buckets (`equal_keys_share_buckets`): the direct probe misses no match. Every sound rule
must let integers and doubles share (`Controls.sound_rule_shares_numbers`). Rust discharges the two premises the
direct probe reads. A column's family is verified `join_sides::reader_family` of its reader, whose contract is
`ranks` for every key the reader yields (`reader_rank`; that `ScalarColumn::visit` yields those keys is the reading
`scalar_key.rs` states beside `ScalarColumn::reader`). The key hash puts an integer and a double it equals together:
`KeyHash::scalar` hashes a double that is an integer as that integer, through verified `scalar_order::numeral`,
which is `Some n` whenever `int_float` (Lean `Binary64.intFloat`, link area `scalar_order`) ties `n` with it. -/

inductive KeyFamily where
  | null
  | bool
  | signed
  | float
  | bytes
  deriving DecidableEq

/-- Whether a value of the family can have order rank `rank`. -/
def inFamily : KeyFamily → Nat → Bool
  | .null, _ => false
  | .bool, rank => rank == 1
  | .signed, rank => rank == 2
  | .float, rank => rank == 2
  | .bytes, rank => rank == 10 || rank == 11

/-- The NULL reader has no present rank and contributes no candidate.
Every other reader's present rank must belong to its family. -/
def readerFits : Option Nat → KeyFamily → Prop
  | none, family => family = .null
  | some rank, family => inFamily family rank = true

/-- Whether a build key family and a probe key family share hash buckets. -/
def sharesBuckets : KeyFamily → KeyFamily → Bool
  | .null, _ => true
  | .bool, .null => true
  | .bool, .bool => true
  | .bool, _ => false
  | .signed, .null => true
  | .signed, .signed => true
  | .signed, .float => true
  | .signed, _ => false
  | .float, .null => true
  | .float, .signed => true
  | .float, .float => true
  | .float, _ => false
  | .bytes, .null => true
  | .bytes, .bytes => true
  | .bytes, _ => false

/-- Families with a common rank share buckets. -/
theorem share_of_common_rank (build probe : KeyFamily) (rank : Nat) (inBuild : inFamily build rank = true)
    (inProbe : inFamily probe rank = true) : sharesBuckets build probe = true := by
  cases build <;> cases probe <;> simp [inFamily, sharesBuckets] at * <;> omega

/-- Direct probing is safe when either reader is NULL-only or both present ranks coincide. -/
theorem compatible_readers_share (build probe : KeyFamily) (left right : Option Nat)
    (hb : readerFits left build) (hp : readerFits right probe)
    (compatible : left = none ∨ right = none ∨ left = right) :
    sharesBuckets build probe = true := by
  cases left with
  | none =>
    simp [readerFits] at hb
    subst build
    rfl
  | some rank =>
    cases right with
    | none =>
      simp [readerFits] at hp
      subst probe
      cases build <;> rfl
    | some other =>
      simp at compatible
      subst other
      exact share_of_common_rank build probe rank hb hp

/-- Keys equal under the ranked order have the same rank. -/
theorem ranked_eq_rank {β : Type} (rank : β → Nat) (within : β → β → Ordering) (x y : β)
    (equal : RTDB.Query.Relational.ranked rank within x y = .eq) : rank x = rank y := by
  unfold RTDB.Query.Relational.ranked RTDB.Query.Relational.byRank at equal
  by_cases below : rank x < rank y
  · simp [below] at equal
  · by_cases above : rank y < rank x
    · simp [below, above] at equal
    · omega

/-- A build key and a probe key equal under the ranked order have families that share buckets, so the anti join's
direct bucket probe finds every build row a probe row equals. -/
theorem equal_keys_share_buckets {β : Type} (rank : β → Nat) (within : β → β → Ordering) (family : β → KeyFamily)
    (ranks : ∀ x, inFamily (family x) (rank x) = true) (build probe : β)
    (equal : RTDB.Query.Relational.ranked rank within build probe = .eq) :
    sharesBuckets (family build) (family probe) = true := by
  have same := ranked_eq_rank rank within build probe equal
  have inProbe := ranks probe
  have inBuild := ranks build
  rw [same] at inBuild
  exact share_of_common_rank _ _ _ inBuild inProbe

namespace Controls

/-- An unknown ON is no match: `NOT EXISTS` keeps the row (the rule that read unknown as a match would drop it). -/
theorem anti_keeps_unknown : antiJoin (fun (_ : Unit) (_ : Unit) => (none : Truth)) [()] [()] = [()] := by
  decide

/-- Lower bound: a rule that lets every pair of families with a common rank share buckets lets integers and doubles
share, so `sharesBuckets` cannot keep the two numeric families apart. -/
theorem sound_rule_shares_numbers (rule : KeyFamily → KeyFamily → Bool)
    (sound : ∀ build probe rank, inFamily build rank = true → inFamily probe rank = true → rule build probe = true) :
    rule .signed .float = true ∧ rule .float .signed = true :=
  ⟨sound _ _ 2 rfl rfl, sound _ _ 2 rfl rfl⟩

end Controls

theorem preserved_side_group_filter (predicate : Left → Truth) (left : Left) (rows : List (Option Right)) :
    ((rows.map fun matched => (left, matched)).filter (fun pair => accepts (predicate pair.1))) =
      if accepts (predicate left) then rows.map (fun matched => (left, matched)) else [] := by
  induction rows with
  | nil => simp
  | cons matched rest ih =>
    cases accepted : accepts (predicate left) <;> simp [accepted] at ih ⊢ <;> simp [ih]

theorem preserved_side_where_filters_before_left_join (on : Left → Right → Truth) (predicate : Left → Truth)
    (left : List Left) (right : List Right) :
    (leftJoin on left right).filter (fun pair => accepts (predicate pair.1)) =
      leftJoin on (left.filter fun row => accepts (predicate row)) right := by
  induction left with
  | nil => rfl
  | cons first rest ih =>
    simp only [leftJoin, List.flatMap_cons, List.filter_append, preserved_side_group_filter]
    change ((if accepts (predicate first) then (matchFor on first right).map (fun matched => (first, matched)) else []) ++
      (leftJoin on rest right).filter (fun pair => accepts (predicate pair.1))) =
        leftJoin on ((first :: rest).filter fun row => accepts (predicate row)) right
    rw [ih]
    cases accepted : accepts (predicate first) <;> simp [accepted, leftJoin]

theorem unpreserved_side_on_filters_before_left_join (on : Left → Right → Truth) (predicate : Right → Truth)
    (left : List Left) (right : List Right) :
    leftJoin (fun l r => conjunction (on l r) (predicate r)) left right =
      leftJoin on left (right.filter fun row => accepts (predicate row)) := by
  have sameMatches (row : Left) : matchFor (fun l r => conjunction (on l r) (predicate r)) row right =
      matchFor on row (right.filter fun item => accepts (predicate item)) := by
    simp [matchFor, accepts_conjunction, List.filter_filter]
  simp [leftJoin, sameMatches]

def isNull : Option Unit → Truth
  | none => some true
  | some _ => some false

theorem moving_nullable_side_where_can_create_a_row :
    let on : Unit → Unit → Truth := fun _ _ => some true
    let left : List Unit := [()]
    let right : List Unit := [()]
    (leftJoin on left right).filter (fun pair => accepts (isNull pair.2)) ≠
      (leftJoin on left (right.filter fun item => accepts (isNull (some item)))).filter
        (fun pair => accepts (isNull pair.2)) := by
  decide

/-! ## Moving a selection below a join

A selection that reads one side's columns moves below a join when the join never extends that side with NULL
(`pushesInto`). Every such join emits, for each row of the side, pairs carrying that row, and a selection on the side
commutes with any join of that shape (`select_pushes_into_carried`). A left join is one (`left_join_carries`); so are
inner joins (`Relational.select_pushes_into_join`) and semi, anti and single-row joins, which emit a row, or a row with
one match, per left row. On a NULL-extended side the move is unsound (`moving_nullable_side_where_can_create_a_row`).
Rust: `rtdb-plan` `join_push` (Verus area and link area `join_push`), called by the optimizer's selection rule. -/

/-- The sides a join keeps whole. -/
inductive Preserved where
  | neither
  | left
  | right
  | both
  deriving DecidableEq

/-- Whether the join extends the left side (`true`) or the right side with NULL: the other side is kept whole. -/
def nullExtends : Preserved → Bool → Bool
  | .neither, _ => false
  | .left, left => !left
  | .right, left => left
  | .both, _ => true

/-- Whether a selection on the left side (`true`) or on the right side moves below the join. -/
def pushesInto (preserved : Preserved) (left : Bool) : Bool := !nullExtends preserved left

/-- Whether a conjunct of the join's condition that reads only the left side (`true`) or only the right side moves into
that side: the join must not keep the side whole, so it never extends the opposite one. Rust
`join_push::condition_pushes_into` (link area `join_push`). `Semantics.on_left_moves_iff` and
`Semantics.on_right_moves_iff` state that it allows exactly the sound moves. -/
def conditionPushesInto (preserved : Preserved) (left : Bool) : Bool := pushesInto preserved !left

/-- Which rows a join emits. Rust `rtdb-plan` `JoinKind`. -/
inductive JoinKind where
  | inner
  | left
  | right
  | full
  | semi
  | anti
  | cross
  | single
  deriving DecidableEq

/-- The sides a join of this kind keeps whole. Rust `join_push::preserved` (link area `join_push`). -/
def JoinKind.preserved : JoinKind → Preserved
  | .inner => .neither
  | .left => .left
  | .right => .right
  | .full => .both
  | .semi => .neither
  | .anti => .neither
  | .cross => .neither
  | .single => .left

/-- The sides whose rows the join emits even where its condition fails. An anti join emits exactly such left rows.
Rust `join_push::condition_keeps`. -/
def JoinKind.conditionKeeps : JoinKind → Preserved
  | .anti => .left
  | kind => kind.preserved

/-- Whether a join of this kind extends the left side (`true`) or the right side with NULL.
Rust `join_push::extends_side`; `Semantics.hash_join_is_kept` reads from it which rows a hash join keeps. -/
def JoinKind.extendsSide (kind : JoinKind) (isLeft : Bool) : Bool := nullExtends kind.preserved isLeft

/-- Whether a selection on the left side (`true`) or on the right side moves below a join of this kind.
Rust `join_push::selection_moves`; `Semantics.selection_on_left` and `selection_on_right` prove the moves sound. -/
def JoinKind.selectionMoves (kind : JoinKind) (left : Bool) : Bool := pushesInto kind.preserved left

/-- Whether a conjunct of the condition on the left side (`true`) or on the right side moves into that side of a join of
this kind. A single-row join takes none: its build must not evaluate rows past the second match.
Rust `join_push::condition_moves`; `Semantics.condition_on_left` and `condition_on_right` prove the moves sound. -/
def JoinKind.conditionMoves : JoinKind → Bool → Bool
  | .single, _ => false
  | kind, isLeft => conditionPushesInto kind.conditionKeeps isLeft

/-- The join of a selection on a mark (`false`) or on its negation. Rust `join_push::of_mark`. -/
def JoinKind.ofMark (negated : Bool) : JoinKind := if negated then .anti else .semi

/-- Whether that selection is that join, where `certain` says that no comparison of the mark is unknown.
`Semantics.a_selected_mark_is_its_join` proves it sound. Rust `join_push::mark_joins`. -/
def markJoins (negated certain : Bool) : Bool := !negated || certain

/-- Whether a key filter from a join above passes to the left side (`true`) or to the right side of a join of this kind.
A semi or anti join emits no right column, and a single-row join refuses a second match, so it must see each one.
Rust `join_push::filter_passes`; `Semantics.filter_on_left` and `filter_on_right` prove the passes sound. -/
def JoinKind.filterPasses : JoinKind → Bool → Bool
  | .semi, isLeft => isLeft
  | .anti, isLeft => isLeft
  | .single, isLeft => isLeft
  | _, _ => true

/-- A join can inherit equalities of both inputs only when each result is a matched pair. -/
def JoinKind.inheritsEqualities : JoinKind → Bool
  | .inner | .cross => true
  | _ => false

/-! ## An apply and the reader of its subquery

An apply evaluates its dependent relation for each input row. `Semantics.applyAnswer` is its answer, and
`Semantics.Enough` is what each reader of a subquery can tell apart. -/

/-- Rust `rtdb-plan` `ApplyKind`. -/
inductive ApplyKind where
  | inner
  | left
  | single
  | semi
  | anti
  | mark
  | scalar
  | present
  | pull
  | pullMany
  | leftUnnest

/-- Whether the kind refuses a second dependent row. -/
def ApplyKind.refuses : ApplyKind → Bool
  | .single => true
  | .scalar => true
  | .pull => true
  | _ => false

/-- Whether a selection on the input's columns (`true`) or on the dependent's moves beneath the apply.
Rust `apply_push::selection_moves`. -/
def ApplyKind.selectionMoves : ApplyKind → Bool → Bool
  | .inner, _ => true
  | .left, outer => outer
  | .semi, outer => outer
  | .anti, outer => outer
  | .present, outer => outer
  | .mark, outer => outer
  | _, _ => false

/-- Rust `row_need::Needed`. -/
inductive Needed where
  | existence
  | rowSet
  | rows

/-- What the reader of a selection needs of the selection's input. -/
def Needed.beneathSelection : Needed → Needed
  | .existence => .rowSet
  | need => need

/-- Whether a `DISTINCT` or a sort goes. Rust `row_need::drops_order`. -/
def Needed.dropsOrder : Needed → Bool
  | .rows => false
  | _ => true

/-- Whether a limit goes, where `skips` says that it has an offset and `takes` that its count is not zero.
Rust `row_need::drops_limit`. -/
def Needed.dropsLimit : Needed → Bool → Bool → Bool
  | .existence, skips, takes => !skips && takes
  | _, _, _ => false

/-! ## The four modes of a typed join

A typed equality join asks two questions of its mode: whether a match gives a pair that names its right row
(`JoinKind.showsRight`), and whether a left row is given alone (`JoinKind.standsAlone`). `rowOutput` is what the answers give
for one left row, and `mode_rows` shows that they give the four joins above. Rust: `rtdb-typed-engine` `query::join_mode`
(link area `join_mode`). -/

/-- Whether a match gives a pair that names its right row. -/
def JoinKind.showsRight : JoinKind → Bool
  | .semi => false
  | .anti => false
  | _ => true

/-- Whether a left row is given alone, once it is known whether some right row matched it. -/
def JoinKind.standsAlone : JoinKind → Bool → Bool
  | .left, matched => !matched
  | .full, matched => !matched
  | .single, matched => !matched
  | .anti, matched => !matched
  | .semi, matched => matched
  | .inner, _ => false
  | .right, _ => false
  | .cross, _ => false

/-- What the two answers give for one left row. -/
def rowOutput {Left Right : Type} (shows : Bool) (alone : Bool → Bool) (on : Left → Right → Truth) (row : Left)
    (right : List Right) : List (Option Right) :=
  match right.filter (fun item => accepts (on row item)) with
  | [] => if alone false then [none] else []
  | head :: rest => if shows then (head :: rest).map some else if alone true then [none] else []

/-- Whether some right row matches is whether the accepted rows are not empty. -/
theorem matched_is_found {Left Right : Type} (on : Left → Right → Truth) (row : Left) (right : List Right) :
    matched on row right = !(right.filter fun item => accepts (on row item)).isEmpty := by
  induction right with
  | nil => rfl
  | cons item rest ih =>
    cases h : accepts (on row item)
    · rw [List.filter_cons_of_neg (p := fun item => accepts (on row item)) (a := item) (l := rest) (by simp [h])]
      simpa [matched, List.any_cons, h] using ih
    · rw [List.filter_cons_of_pos (p := fun item => accepts (on row item)) (a := item) (l := rest) (by simp [h])]
      simp [matched, List.any_cons, h]

/-- A mode that shows no right row gives a left row at most once, by its one answer. -/
theorem lone_rows {Left Right : Type} (alone : Bool → Bool) (on : Left → Right → Truth) (row : Left) (right : List Right) :
    rowOutput false alone on row right = if alone (matched on row right) then [none] else [] := by
  rw [matched_is_found]
  unfold rowOutput
  cases right.filter (fun item => accepts (on row item)) with
  | nil => rfl
  | cons head rest => rfl

/-- The left rows given alone are those that the answer keeps. -/
theorem lone_rows_are_kept {Left Right : Type} (alone : Bool → Bool) (on : Left → Right → Truth) (left : List Left)
    (right : List Right) :
    left.flatMap (fun row => (rowOutput false alone on row right).map fun _ => row) =
      left.filter fun row => alone (matched on row right) := by
  induction left with
  | nil => rfl
  | cons row rest ih =>
    rw [List.flatMap_cons, ih, lone_rows]
    cases h : alone (matched on row right)
    · rw [List.filter_cons_of_neg (p := fun row => alone (matched on row right)) (a := row) (l := rest) (by simp [h])]
      simp
    · rw [List.filter_cons_of_pos (p := fun row => alone (matched on row right)) (a := row) (l := rest) (by simp [h])]
      simp

/-- The answers of each mode give its join: an inner join its matches, a left join `leftJoin`, a semi join `semiJoin` and an
anti join `antiJoin`. -/
theorem mode_rows {Left Right : Type} (on : Left → Right → Truth) (left : List Left) (right : List Right) :
    (∀ row, rowOutput JoinKind.inner.showsRight JoinKind.inner.standsAlone on row right =
      (right.filter fun item => accepts (on row item)).map some) ∧
    left.flatMap (fun row => (rowOutput JoinKind.left.showsRight JoinKind.left.standsAlone on row right).map
      fun matched => (row, matched)) = leftJoin on left right ∧
    left.flatMap (fun row => (rowOutput JoinKind.semi.showsRight JoinKind.semi.standsAlone on row right).map fun _ => row) =
      semiJoin on left right ∧
    left.flatMap (fun row => (rowOutput JoinKind.anti.showsRight JoinKind.anti.standsAlone on row right).map fun _ => row) =
      antiJoin on left right := by
  refine ⟨?_, ?_, lone_rows_are_kept _ on left right, lone_rows_are_kept _ on left right⟩
  · intro row
    unfold rowOutput
    cases right.filter (fun item => accepts (on row item)) with
    | nil => rfl
    | cons head rest => rfl
  · have same : ∀ row, rowOutput JoinKind.left.showsRight JoinKind.left.standsAlone on row right = matchFor on row right := by
      intro row
      unfold rowOutput matchFor
      cases right.filter (fun item => accepts (on row item)) with
      | nil => rfl
      | cons head rest => rfl
    unfold leftJoin
    simp only [same]

/-- A selection on the left side moves below exactly the joins that never extend the left side. -/
theorem pushes_into_left (preserved : Preserved) :
    pushesInto preserved true = true ↔ (preserved = .neither ∨ preserved = .left) := by
  cases preserved <;> simp [pushesInto, nullExtends]

/-- Pairs that all carry one row are kept whole or dropped whole by a selection on that row. -/
theorem carried_filter {Left X : Type} (predicate : Left → Truth) (row : Left) :
    ∀ (rows : List (Left × X)), (∀ pair ∈ rows, pair.1 = row) →
      rows.filter (fun pair => accepts (predicate pair.1)) = if accepts (predicate row) then rows else []
  | [], _ => by cases accepts (predicate row) <;> rfl
  | pair :: rest, carries => by
    have first : pair.1 = row := carries pair (by simp)
    have ih := carried_filter predicate row rest (fun other found => carries other (by simp [found]))
    cases accepted : accepts (predicate row) <;> simp [first, accepted, ih]

/-- A selection on a side commutes with any join that emits, for each row of the side, pairs carrying that row. -/
theorem select_pushes_into_carried {Left X : Type} (predicate : Left → Truth) (emit : Left → List (Left × X))
    (carries : ∀ row, ∀ pair ∈ emit row, pair.1 = row) (left : List Left) :
    (left.flatMap emit).filter (fun pair => accepts (predicate pair.1)) =
      (left.filter fun row => accepts (predicate row)).flatMap emit := by
  induction left with
  | nil => rfl
  | cons row rest ih =>
    rw [List.flatMap_cons, List.filter_append, carried_filter predicate row (emit row) (carries row), ih]
    cases accepted : accepts (predicate row) <;> simp [accepted]

/-- A left join emits, for each left row, pairs carrying it. -/
theorem left_join_carries {Left Right : Type} (on : Left → Right → Truth) (right : List Right) (row : Left) :
    ∀ pair ∈ (matchFor on row right).map (fun matched => (row, matched)), pair.1 = row := by
  intro pair found
  obtain ⟨matched, _, rfl⟩ := List.mem_map.mp found
  rfl

#print axioms accepts_conjunction
#print axioms an_unknown_predicate_does_not_accept
#print axioms preserved_side_where_filters_before_left_join
#print axioms unpreserved_side_on_filters_before_left_join
#print axioms moving_nullable_side_where_can_create_a_row
#print axioms probe_output_is_match
#print axioms pushes_into_left
#print axioms select_pushes_into_carried
#print axioms left_join_carries
#print axioms semi_anti_partition
#print axioms mem_semiJoin
#print axioms mode_rows

end RTDB.Query.OuterJoin
