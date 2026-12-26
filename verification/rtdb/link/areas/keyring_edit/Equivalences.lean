import RTDB.Link.Generated
import RTDB.Erase.OrdinalAllocation
import RTDB.Erase.PageSuccessors

/-! `keys/src/keyrings/edit_step.rs` `fresh_ordinal` and `edited`, the contracts of `next_ordinal` and `successor_step` in
Verus area `keyring_edit`. The fresh ordinal is one that `RTDB.Erase.OrdinalAllocation` lets a reservation take. A successor
that the leaf does not show is written or refused as `RTDB.Erase.PageSuccessors.swap` says. Rust keeps one that the leaf
shows, also under a later successor, where Lean refuses it. -/

namespace RTDB.Link.keyring_edit

private def nextOrZero : Option Nat → Nat
  | some g => g + 1
  | none => 0

/-- `greatest` bounds every ordinal that has a name, as the greatest of them does. -/
theorem link_fresh_ordinal {N : Type} (s : RTDB.Erase.OrdinalAllocation.State N) (greatest : Option Nat) (n : N)
    (bound : ∀ o m, s.names o = some m → ∃ g, greatest = some g ∧ o ≤ g) :
    (∀ o m, s.names o = some m → o < fresh_ordinal greatest) ↔
      RTDB.Erase.OrdinalAllocation.Step .reserved s
        { s with names := RTDB.Erase.OrdinalAllocation.setName s.names (nextOrZero greatest) n } := by
  constructor
  · intro _
    refine RTDB.Erase.OrdinalAllocation.Step.reserve s _ n ?_ rfl
    cases held : s.names (nextOrZero greatest) with
    | none => rfl
    | some m =>
      exfalso
      obtain ⟨g, same, le⟩ := bound _ m held
      rw [same] at le
      simp only [nextOrZero] at le
      omega
  · intro _ o m held
    obtain ⟨g, same, le⟩ := bound o m held
    rw [same]
    simp only [fresh_ordinal]
    omega

theorem fresh_ordinal_reserves {N : Type} (s : RTDB.Erase.OrdinalAllocation.State N) (greatest : Option Nat) (n : N)
    (bound : ∀ o m, s.names o = some m → ∃ g, greatest = some g ∧ o ≤ g) :
    RTDB.Erase.OrdinalAllocation.Step .reserved s
      { s with names := RTDB.Erase.OrdinalAllocation.setName s.names (fresh_ordinal greatest) n } := by
  have step : RTDB.Erase.OrdinalAllocation.Step .reserved s
      { s with names := RTDB.Erase.OrdinalAllocation.setName s.names (nextOrZero greatest) n } := by
    refine RTDB.Erase.OrdinalAllocation.Step.reserve s _ n ?_ rfl
    cases held : s.names (nextOrZero greatest) with
    | none => rfl
    | some m =>
      exfalso
      obtain ⟨g, same, le⟩ := bound _ m held
      rw [same] at le
      simp only [nextOrZero] at le
      omega
  have lt := (link_fresh_ordinal s greatest n bound).mpr step
  refine RTDB.Erase.OrdinalAllocation.Step.reserve s _ n ?_ rfl
  cases held : s.names (fresh_ordinal greatest) with
  | none => rfl
  | some m => exact absurd (lt _ m held) (Nat.lt_irrefl _)

open RTDB.Erase.PageSuccessors

theorem link_punctured (failure : Option Bool) :
    punctured failure ↔ RTDB.Erase.PageSuccessors.coverPunctured failure := by
  simp [punctured, coverPunctured]

theorem link_accepted (total : Nat) (bad : Option Nat) :
    accepted total bad = RTDB.Erase.PageSuccessors.validPrefix total bad := by
  cases bad with
  | none => simp [accepted, validPrefix]
  | some index =>
    by_cases earlier : index < total
    · simp [accepted, validPrefix, earlier, Nat.min_eq_right (Nat.le_of_lt earlier)]
    · simp [accepted, validPrefix, earlier, Nat.min_eq_left (Nat.le_of_not_gt earlier)]

theorem link_installed (count : Nat) :
    installed count = RTDB.Erase.PageSuccessors.storedPrefix count := by
  simp [installed, storedPrefix]

theorem link_replacement_spec (total : Nat) (bad : Option Nat) :
    replacement_spec total bad = RTDB.Erase.PageSuccessors.replacement total bad := by
  simp [replacement_spec, link_accepted, link_installed, replacement]

#print axioms link_punctured
#print axioms link_accepted
#print axioms link_installed
#print axioms link_replacement_spec

open scoped Classical in
/-- A candidate supplies this scope only on an exact match.
Otherwise the search continues at the next ancestor. -/
theorem link_same_scope_spec (scope database : Nat) (patch : Leaf) (ancestors : List Nat) :
    (if same_scope_spec scope database then some patch
     else nearest (fun s => if scope = s then some patch else none) ancestors) =
      RTDB.Erase.PageSuccessors.nearest (fun s => if scope = s then some patch else none)
        (database :: ancestors) := by
  by_cases same : scope = database <;> simp [same_scope_spec, nearest, same]

open scoped Classical in
theorem a_different_reader_reaches_the_matching_parent (scope database : Nat) (patch : Leaf)
    (ancestors : List Nat) (different : ¬ same_scope_spec scope database) :
    nearest (fun s => if scope = s then some patch else none) (database :: scope :: ancestors) =
      some patch := by
  rw [← link_same_scope_spec, ite_eq_right different]
  exact a_local_scope_precedes_ancestors _ _ _ _ (by simp)

#print axioms link_same_scope_spec
#print axioms a_different_reader_reaches_the_matching_parent

/-- The leaf that a step leaves, `none` for one that writes nothing. -/
def written (current : LeafState) (addition : RTDB.Erase.PageSuccessors.Link) (outside : Bool) :
    SuccessorStep → Option LeafState
  | .Write => some ⟨addition :: current.links, current.punctured || !outside⟩
  | .Keep => none
  | .Refuse => none

theorem link_edited (current : LeafState) (over : List RTDB.Erase.PageSuccessors.Link)
    (addition : RTDB.Erase.PageSuccessors.Link) (outside : Bool) (absent : addition ∉ current.links) :
    written current addition outside
        (edited (decide (addition ∈ current.links)) (decide (current.links = over))) =
      RTDB.Erase.PageSuccessors.swap current over addition outside := by
  have kept : current.links.filter (fun link => decide (link ≠ addition)) = current.links := by
    apply List.filter_eq_self.mpr
    intro link member
    simp only [decide_eq_true_eq]
    intro same
    exact absent (same ▸ member)
  unfold RTDB.Erase.PageSuccessors.swap
  simp only [kept]
  by_cases same : current.links = over
  · subst same
    simp [edited, written, absent]
  · simp [edited, written, absent, same]

#print axioms link_fresh_ordinal
#print axioms link_edited

def baseStepOf : RTDB.Erase.PageSuccessors.BaseDecision → BaseStep
  | .send => .Send
  | .retiring => .Retiring
  | .closed => .Closed
  | .exhausted => .Exhausted
  | .unsettled => .Unsettled

theorem link_base_decision (retiring closed spent inDoubt : Bool) :
    base_decision retiring closed spent inDoubt =
      baseStepOf (RTDB.Erase.PageSuccessors.baseDecision retiring closed spent inDoubt) := by
  cases retiring <;> cases closed <;> cases spent <;> cases inDoubt <;> rfl

theorem link_swap_closed_spec (generation : Option Nat) (floor : Nat) :
    swap_closed_spec generation floor ↔ RTDB.Erase.PageSuccessors.swapClosed generation floor := by
  cases generation <;> simp [swap_closed_spec, RTDB.Erase.PageSuccessors.swapClosed]

theorem link_read_back_spec (writes swap : Bool) :
    read_back_spec writes swap ↔ RTDB.Erase.PageSuccessors.mayReadBack writes swap := by
  cases writes <;> cases swap <;> simp [read_back_spec, RTDB.Erase.PageSuccessors.mayReadBack]

theorem link_wait_before_retry (attempt limit : Nat) :
    wait_before_retry attempt limit ↔ RTDB.Erase.PageSuccessors.waitBeforeRetry attempt limit := by
  simp [wait_before_retry, RTDB.Erase.PageSuccessors.waitBeforeRetry]

#print axioms link_base_decision
#print axioms link_swap_closed_spec
#print axioms link_read_back_spec
#print axioms link_wait_before_retry

end RTDB.Link.keyring_edit
