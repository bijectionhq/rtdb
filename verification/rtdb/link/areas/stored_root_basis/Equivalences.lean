import RTDB.Link.Generated
import RTDB.Log.RootBasis

namespace RTDB.Link.stored_root_basis

open RTDB.Log.RootBasis

theorem link_installed_fields_spec {B H : Type} [Nonempty B] [Nonempty H] (cursor : B × Nat) (digest : H) :
    installed_fields_spec cursor digest = installedFields cursor digest := by
  cases cursor
  rfl

variable {T D : Type}

/-- The caller interprets a cut as a checkpoint.
The root digest alone does not supply the chain.
There is no loss certificate in the stored representation. -/
def asLog (project : T → Checkpoint D) : StoredBasis T → RootBasis D Empty
  | .Empty => .empty
  | .Own own => .checkpoint (project own)
  | .Fork inherited => .fork (project inherited)

theorem link_basis_own_spec [Nonempty T] (project : T → Checkpoint D) (basis : StoredBasis T) :
    (basis_own_spec basis).map project = ownCheckpoint (asLog project basis) := by
  cases basis <;> rfl

theorem link_basis_parent_spec [Nonempty T] (project : T → Checkpoint D) (basis : StoredBasis T) :
    (basis_parent_spec basis).map project = parent (asLog project basis) := by
  cases basis <;> rfl

theorem link_basis_through_spec {C : Type} (zero : D) (basis : RootBasis D C) :
    basis_through_spec ((ownCheckpoint basis).map Checkpoint.through) = (cut zero basis).1 := by
  cases h : ownCheckpoint basis <;> simp [cut, h, basis_through_spec]

/-- Compose the two linked projections used by RootBasis::through. -/
theorem inherited_position_is_local_zero [Nonempty T] (project : T → Checkpoint D) (zero : D)
    (basis : StoredBasis T) (inherited : T) (h : basis_parent_spec basis = some inherited) :
    basis_through_spec (((basis_own_spec basis).map project).map Checkpoint.through) = 0 ∧
      cut zero (asLog project basis) = (0, zero) := by
  have p : parent (asLog project basis) = some (project inherited) :=
    (link_basis_parent_spec project basis).symm.trans (congrArg (Option.map project) h)
  have birth := a_parent_leaves_the_local_log_empty zero _ _ p
  refine ⟨?_, birth⟩
  rw [link_basis_own_spec, link_basis_through_spec zero, birth]

#print axioms link_installed_fields_spec
#print axioms installed_fields_identify_root
#print axioms link_basis_own_spec
#print axioms link_basis_parent_spec
#print axioms link_basis_through_spec
#print axioms inherited_position_is_local_zero

end RTDB.Link.stored_root_basis
