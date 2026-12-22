import RTDB.Query.Relational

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
      rw [List.filter_cons, if_neg (by simp [unmatched item (by simp)])]
      exact ih (fun other found => unmatched other (by simp [found]))
  unfold matchFor
  rw [nothing_kept]

/-! ## The hash join's null extension

A hash join probes one side against a table built from the other. It keeps a probe row by extending it with NULL when
nothing matched it (`extendsProbe`), and a build row by tracking whether a probe row matched it (`tracksBuild`).
Which of the two a kept side is depends on which side was built (`keepsProbe`).
One probe row's output is `matchFor` (`probe_output_is_match`), so a left join probed from the left is `leftJoin`
(`left_probe_is_left_join`). Rust: `rtdb-query-operators` `join_sides` (Verus area and link area `join_sides`). -/

/-- The side a join keeps whole. A single-row join keeps its probe side, which holds the outer rows. -/
inductive Kept where
  | neither
  | left
  | right
  | both
  | probe
  deriving DecidableEq

/-- Whether the probe side is kept, for a table built from the left side or from the right. -/
def keepsProbe : Kept → Bool → Bool
  | .neither, _ => false
  | .left, buildLeft => !buildLeft
  | .right, buildLeft => buildLeft
  | .both, _ => true
  | .probe, _ => true

/-- Whether the build side is kept, so the join tracks which build rows a probe row matched. -/
def tracksBuild : Kept → Bool → Bool
  | .neither, _ => false
  | .left, buildLeft => buildLeft
  | .right, buildLeft => !buildLeft
  | .both, _ => true
  | .probe, _ => false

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

/-- A left join probed from its left side, with the table built from the right, is `leftJoin`. -/
theorem left_probe_is_left_join {Left Right : Type} (on : Left → Right → Truth) (left : List Left) (right : List Right) :
    left.flatMap (fun row => (probeOutput (keepsProbe .left false) on row right).map (fun matched => (row, matched))) =
      leftJoin on left right := by
  have kept : keepsProbe .left false = true := rfl
  rw [kept]
  unfold leftJoin
  simp only [probe_output_is_match]

/-- A left join built from its left side keeps the left rows by tracking them, not by extending probe rows. -/
theorem left_build_tracks_left : tracksBuild .left true = true ∧ keepsProbe .left true = false := ⟨rfl, rfl⟩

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

#print axioms accepts_conjunction
#print axioms an_unknown_predicate_does_not_accept
#print axioms preserved_side_where_filters_before_left_join
#print axioms unpreserved_side_on_filters_before_left_join
#print axioms moving_nullable_side_where_can_create_a_row
#print axioms probe_output_is_match
#print axioms left_probe_is_left_join

end RTDB.Query.OuterJoin
