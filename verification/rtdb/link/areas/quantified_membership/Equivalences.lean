import RTDB.Link.Generated
import RTDB.Query.Relational
import RTDB.Query.ScalarTrace

namespace RTDB.Link.quantified_membership

open RTDB.Query

/-- The result projection in `eval_id_eq_any_scan`. -/
def truthOf : IdEqAnyStep → Relational.Truth
  | .NoMatch => some false
  | .Unknown => none
  | .Matched => some true

theorem link_id_eq_any_fold_step_spec (found : IdEqAnyStep) (equal : Option Bool) :
    truthOf (id_eq_any_fold_step_spec found equal) = Relational.disj (truthOf found) equal := by
  cases equal with
  | none => cases found <;> rfl
  | some b => cases b <;> cases found <;> rfl

/-- The prefix state need not be the initial state, so the law composes across chunks. -/
theorem fold_exact (found : IdEqAnyStep) (comparisons : List Relational.Truth) :
    truthOf (comparisons.foldl id_eq_any_fold_step_spec found) =
      comparisons.foldl Relational.disj (truthOf found) := by
  induction comparisons generalizing found with
  | nil => rfl
  | cons equal rest ih => rw [List.foldl_cons, List.foldl_cons, ih, link_id_eq_any_fold_step_spec]

theorem match_is_terminal (rest : List Relational.Truth) :
    truthOf (rest.foldl id_eq_any_fold_step_spec .Matched) = some true := by
  rw [fold_exact]
  change rest.foldl Relational.disj (some true) = some true
  induction rest with
  | nil => rfl
  | cons equal rest ih =>
    have settles : Relational.disj (some true) equal = some true :=
      (Relational.disj_true _ _).mpr (.inl rfl)
    rw [List.foldl_cons, settles, ih]

/-- With the order's equality supplied for each item the scalar scan is SQL IN. -/
theorem scan_is_within {α : Type} (order : α → α → Ordering) (needle : Option α)
    (items : List (Option α)) :
    truthOf ((items.map (Relational.compared order .eq needle)).foldl
      id_eq_any_fold_step_spec .NoMatch) = Relational.within order needle items := by
  rw [fold_exact, List.foldl_map]
  exact Relational.fold_is_within order needle items

/-- The Verus fold supplies the exact state from which the scalar trace resumes.
The remaining comparisons may raise errors or find a match. -/
theorem scan_resume (next : Nat) (prior : List Relational.Truth)
    (later : List (Except ScalarTrace.Failure Relational.Truth)) (unmatched : some true ∉ prior) :
    ScalarTrace.membership next (some false) (prior.map Except.ok ++ later) =
      let tail := ScalarTrace.membership (next + prior.length)
        (truthOf (prior.foldl id_eq_any_fold_step_spec .NoMatch)) later
      (List.range' next prior.length ++ tail.1, tail.2) := by
  rw [fold_exact]
  exact ScalarTrace.membership_prefix prior later next (some false) unmatched (by decide)

#print axioms scan_resume
#print axioms link_id_eq_any_fold_step_spec
#print axioms fold_exact
#print axioms match_is_terminal
#print axioms scan_is_within

end RTDB.Link.quantified_membership
