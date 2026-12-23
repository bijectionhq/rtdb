import RTDB.Query.OuterJoin
import RTDB.Query.Aggregates

/-!
# Decorrelating an ungrouped aggregate (rule 9)

`R A⊗ (G F E) = G columns(R),F' (R A⟕ E)`: an apply of an ungrouped aggregate over a correlated relation is a left join
of its input with that relation, grouped by each input row, whose aggregates count only the rows the join matched
(Rust `rtdb-plan` `decorrelate::ungrouped_aggregate`, which ANDs the match marker into every aggregate's FILTER).

* The left join group of one input row, read back through the match marker, is exactly the rows the correlated
  predicate selects for it (`matched_of_left_join`); an unmatched row's group is its one null extension, which the
  marker rejects.
* An aggregate that reads only the rows its FILTER accepts (`filtered`) gives, over a group whose rows the filter
  rejects, its value over the empty input (`filtered_rejected`). This is the property `decorrelate::empty_group_safe`
  admits aggregates by: every aggregate it lists reads its FILTER-accepted rows only, and the collecting and ordered
  ones stay with the apply.
* Hence the rewrite: the filtered aggregate over the left join group is the apply's aggregate over the dependent rows,
  for every aggregate whatsoever (`rule9`), so the rule's soundness rests on the FILTER alone.
* The FILTER is needed: without it `COUNT(*)` counts an unmatched row's null extension
  (`Controls.unfiltered_count_star_counts_the_extension`). The aggregates that read present inputs only are blind to
  the extension even unfiltered (`count_absent`, `sum_absent`), since it carries no present input (`present_absent`).

The groups themselves: `ungrouped_aggregate` groups by the input columns and the row number. The number keeps two equal
input rows apart, and every value is in one group with itself (`Operators.together_refl`), so each input row has
exactly one group.
-/

namespace RTDB.Query.Decorrelate

open RTDB.Query.OuterJoin
open RTDB.Query.Aggregates

section Rule9

variable {Left Right α β γ ρ : Type}

/-- The rows the left join matched for `row`, read back through the match marker, are those `on` accepts. -/
theorem matched_of_left_join (on : Left → Right → Truth) (row : Left) (right : List Right) :
    (matchFor on row right).filterMap id = right.filter (fun item => accepts (on row item)) := by
  unfold matchFor
  cases right.filter (fun item => accepts (on row item)) with
  | nil => rfl
  | cons head rest => simp [List.filterMap_map]

/-- An aggregate with a FILTER: the plain aggregate over the inputs of the rows the filter accepts. -/
def filtered (agg : List β → γ) (accept : ρ → Bool) (input : ρ → β) (rows : List ρ) : γ :=
  agg ((rows.filter accept).map input)

/-- Over a group whose rows the filter rejects, a filtered aggregate is its value over the empty input. -/
theorem filtered_rejected (agg : List β → γ) (accept : ρ → Bool) (input : ρ → β) (rows : List ρ)
    (rejected : ∀ r ∈ rows, accept r = false) :
    filtered agg accept input rows = agg [] := by
  unfold filtered
  rw [List.filter_eq_nil_iff.mpr (fun r found => by simp [rejected r found])]
  rfl

/-- Rule 9 for one input row: the aggregate over its left join group, filtered by the match marker, is the apply's
aggregate over the dependent rows the correlated predicate selects, whatever the aggregate. -/
theorem rule9 (agg : List (Option α) → γ) (input : Right → Option α) (on : Left → Right → Truth) (row : Left)
    (right : List Right) :
    filtered agg Option.isSome (fun matched => matched.bind input) (matchFor on row right)
      = agg ((right.filter (fun item => accepts (on row item))).map input) := by
  unfold filtered matchFor
  cases right.filter (fun item => accepts (on row item)) with
  | nil => rfl
  | cons head rest =>
    have h : rest.filter (fun _ => true) = rest := by induction rest <;> simp [*]
    simp [List.filter_map, List.map_map, Function.comp_def, h]

/-- An unmatched input row aggregates as the empty input, as the apply gives it. -/
theorem unmatched_aggregates_empty (agg : List (Option α) → γ) (input : Right → Option α)
    (on : Left → Right → Truth) (row : Left) (right : List Right)
    (unmatched : ∀ item ∈ right, accepts (on row item) = false) :
    filtered agg Option.isSome (fun matched => matched.bind input) (matchFor on row right) = agg [] := by
  rw [unmatched_left_row_is_null_extended on row right unmatched]
  rfl

end Rule9

section Absent

variable {α : Type}

/-- Inputs that are all NULL hold no present input. -/
theorem present_absent (xs : List (Option α)) (absent : ∀ x ∈ xs, x = none) : present xs = [] := by
  induction xs with
  | nil => rfl
  | cons x rest ih =>
    rw [absent x (by simp)]
    exact ih (fun y found => absent y (by simp [found]))

theorem count_absent (xs : List (Option α)) (absent : ∀ x ∈ xs, x = none) : count xs = 0 := by
  unfold count
  rw [present_absent xs absent]
  rfl

theorem sum_absent (xs : List (Option Int)) (absent : ∀ x ∈ xs, x = none) : sum xs = none := by
  unfold sum
  rw [present_absent xs absent]
  rfl

end Absent

/-! ## What a rewrite may leave out, and what it may compute early

`decorrelate::exclude_null_keys` drops dependent rows below the join, and a single join refuses a second match.
Dropping rows that match nothing changes neither the matches nor the refusal (`excluding_keeps_matches`,
`excluding_keeps_the_refusal`). Dropping a match hides the refusal
(`Controls.a_dropped_match_hides_the_refusal`), so a join passes its key filters to no single join's dependent side.

A computation can fail. `decorrelate::settle` therefore selects first (`a_selection_guards_its_computation`), and moves
only a computation that never fails above a selection (`a_total_computation_moves_above_a_selection`). -/

section Early

variable {Left Right α γ : Type}

/-- Rows that `keep` drops match nothing, so the matches of `row` stay as they are. -/
theorem excluding_keeps_matches (on : Left → Right → Truth) (row : Left) (right : List Right) (keep : Right → Bool)
    (kept : ∀ item ∈ right, accepts (on row item) = true → keep item = true) :
    (right.filter keep).filter (fun item => accepts (on row item)) = right.filter (fun item => accepts (on row item)) := by
  rw [List.filter_filter]
  apply List.filter_congr
  intro item found
  cases matched : accepts (on row item) with
  | false => simp
  | true => simp [kept item found matched]

/-- The match of `row` in a single join, absent where there is none. `none` is the refusal of a second match. -/
def single (on : Left → Right → Truth) (row : Left) (right : List Right) : Option (Option Right) :=
  match right.filter (fun item => accepts (on row item)) with
  | [] => some none
  | [matched] => some (some matched)
  | _ => none

/-- Whether a row with `held` matches that gets `more` has two or more in a join that gives each row at most one. Rust
`join_sides::refuses_match`. -/
def refusesMatch (one : Bool) (held more : Nat) : Bool := one && decide (1 < held + more)

/-- The refusal is that of the count of matches. -/
theorem single_refuses (on : Left → Right → Truth) (row : Left) (right : List Right) :
    single on row right = none ↔ refusesMatch true 0 (right.filter fun item => accepts (on row item)).length = true := by
  unfold single refusesMatch
  generalize (right.filter fun item => accepts (on row item)) = found
  match found with
  | [] => simp
  | [_] => simp
  | _ :: _ :: rest =>
    refine ⟨fun _ => Bool.and_eq_true_iff.mpr ⟨rfl, decide_eq_true ?_⟩, fun _ => rfl⟩
    simp only [List.length_cons]
    omega

/-- A page whose matches are too many beside those of the rows before it decides the refusal. No later page is needed. -/
theorem a_page_refuses (on : Left → Right → Truth) (row : Left) (before page rest : List Right)
    (refused : refusesMatch true (before.filter fun item => accepts (on row item)).length
      (page.filter fun item => accepts (on row item)).length = true) :
    single on row (before ++ page ++ rest) = none := by
  rw [single_refuses, List.filter_append, List.filter_append, List.length_append, List.length_append]
  unfold refusesMatch at refused ⊢
  have many := of_decide_eq_true (Bool.and_eq_true_iff.mp refused).2
  exact Bool.and_eq_true_iff.mpr ⟨rfl, decide_eq_true (by omega)⟩

theorem excluding_keeps_the_refusal (on : Left → Right → Truth) (row : Left) (right : List Right) (keep : Right → Bool)
    (kept : ∀ item ∈ right, accepts (on row item) = true → keep item = true) :
    single on row (right.filter keep) = single on row right := by
  unfold single
  rw [excluding_keeps_matches on row right keep kept]

/-- `f` over every row, or `none` where it fails on one. -/
def computed (f : Right → Option γ) : List Right → Option (List γ)
  | [] => some []
  | row :: rest =>
    match f row, computed f rest with
    | some value, some values => some (value :: values)
    | _, _ => none

theorem computed_succeeds (f : Right → Option γ) (rows : List Right) (total : ∀ row ∈ rows, (f row).isSome = true) :
    (computed f rows).isSome = true := by
  induction rows with
  | nil => rfl
  | cons row rest ih =>
    have here := total row (by simp)
    have there := ih (fun other found => total other (by simp [found]))
    cases first : f row with
    | none => simp [first] at here
    | some value =>
      cases others : computed f rest with
      | none => simp [others] at there
      | some values => simp [computed, first, others]

/-- A computation after a selection fails on no row that the selection drops. -/
theorem a_selection_guards_its_computation (f : Right → Option γ) (keep : Right → Bool) (rows : List Right)
    (total : ∀ row ∈ rows, keep row = true → (f row).isSome = true) :
    (computed f (rows.filter keep)).isSome = true :=
  computed_succeeds f _ (fun row found => total row (List.mem_filter.mp found).1 (List.mem_filter.mp found).2)

/-- A computation that never fails gives the same rows on either side of a selection. -/
theorem a_total_computation_moves_above_a_selection (g : Right → γ) (keep : Right → Bool) (rows : List Right) :
    (rows.map (fun row => (row, g row))).filter (fun pair => keep pair.1)
      = (rows.filter keep).map (fun row => (row, g row)) := by
  rw [List.filter_map]
  rfl

/-- `decorrelate::filtered_left_unnest`: a predicate on the outer row alone keeps the whole list or none of it, which is
the list that the rewritten `CASE` gives the outer unnest. -/
theorem an_outer_predicate_keeps_all_or_none (predicate : Truth) (elements : List α) :
    elements.filter (fun _ => accepts predicate) = if accepts predicate then elements else [] := by
  cases accepts predicate with
  | false => induction elements <;> simp_all
  | true => induction elements <;> simp_all

/-- `optimize::fuse_bounds`: a projection of copies gives the same rows above its bounds and beneath them. -/
theorem bounds_move_beneath_copies (copy : Right → γ) (offset fetch : Nat) (rows : List Right) :
    ((rows.map copy).drop offset).take fetch = ((rows.drop offset).take fetch).map copy := by
  rw [List.map_take, List.map_drop]

end Early

namespace Controls

/-- A filter from outside that drops one of two matches turns the refusal into an answer. -/
theorem a_dropped_match_hides_the_refusal :
    single (fun (_ : Unit) (_ : Nat) => some true) () [1, 2] = none
      ∧ single (fun (_ : Unit) (_ : Nat) => some true) () ([1, 2].filter (fun value => value == 1)) = some (some 1) :=
  ⟨rfl, rfl⟩

/-- A quotient computed before its guard fails on the row that the guard drops. -/
theorem a_computation_before_its_guard_fails :
    computed (fun value : Nat => if value = 0 then none else some (10 / value)) [5, 0] = none
      ∧ computed (fun value : Nat => if value = 0 then none else some (10 / value)) ([5, 0].filter (fun value => value != 0))
        = some [2] :=
  ⟨rfl, rfl⟩

/-- Without the match marker, `COUNT(*)` counts an unmatched row's null extension: 1, where the apply gives 0. -/
theorem unfiltered_count_star_counts_the_extension {Left Right α : Type} (on : Left → Right → Truth) (row : Left)
    (input : Right → Option α) :
    countStar ((matchFor on row ([] : List Right)).map (fun matched => matched.bind input)) = 1
      ∧ countStar (([] : List Right).map input) = 0 :=
  ⟨rfl, rfl⟩

end Controls

end RTDB.Query.Decorrelate
