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

namespace Controls

/-- Without the match marker, `COUNT(*)` counts an unmatched row's null extension: 1, where the apply gives 0. -/
theorem unfiltered_count_star_counts_the_extension {Left Right α : Type} (on : Left → Right → Truth) (row : Left)
    (input : Right → Option α) :
    countStar ((matchFor on row ([] : List Right)).map (fun matched => matched.bind input)) = 1
      ∧ countStar (([] : List Right).map input) = 0 :=
  ⟨rfl, rfl⟩

end Controls

end RTDB.Query.Decorrelate
