import RTDB.Link.Generated
import RTDB.System.Multi.FrozenGroup

/-! `writer/src/pipeline/flush/commit_step.rs` `judged`, the contract of `table_step` in Verus area `table_commit`, is Lean
`FrozenGroup.commit` for a group whose files are all recorded. In production the type `Stored<FileRecords>` holds only
such a group, so `incomplete` has no step. The lease margin is asked after the step, by `FlushRead::publishable`. -/

namespace RTDB.Link.table_commit

open RTDB.System.Multi
open RTDB.System.Multi.TableCommit (Basis Scope)
open RTDB.System.Multi.FrozenGroup (Disposition Ready Run collect ready receipts)

/-- Whether the pending cut is the one the group was prepared for. -/
def stands (s : Scope) : Option Basis → Bool
  | none => false
  | some p => decide (p.cutAt = s.basis.cutAt ∧ p.tip = s.basis.tip ∧ p.meta = s.basis.meta)

/-- Whether the catalog and the erase mark are those the group was planned with. -/
def unmoved (s : Scope) : Option Basis → Bool
  | none => false
  | some p => decide (p.catalog = s.basis.catalog ∧ p.erase = s.basis.erase)

def dispositionOf (runs : List Run) (margin : Bool) : TableStep → Disposition
  | .Stale => .stale
  | .Overtaken => .retry
  | .Settled => .settled
  | .Append => if margin then .append runs else .retry

theorem link_judged (s : Scope) (pending : Option Basis) (checked through : Nat) (rs runs : List Run)
    (done : List Ready) (collected : collect (ready s through rs) done = some runs) :
    FrozenGroup.commit s pending checked through rs done (receipts s through runs) =
      dispositionOf runs (RootPublication.margin s.issued checked)
        (judged (stands s pending) (unmoved s pending) runs.isEmpty) := by
  cases pending with
  | none => simp [FrozenGroup.commit, judged, stands, dispositionOf]
  | some p =>
    by_cases same : p.cutAt = s.basis.cutAt ∧ p.tip = s.basis.tip ∧ p.meta = s.basis.meta
    · by_cases still : p.catalog = s.basis.catalog ∧ p.erase = s.basis.erase
      · cases runs <;>
          simp [FrozenGroup.commit, judged, stands, unmoved, dispositionOf, collected, same, still]
      · have moved : p.catalog ≠ s.basis.catalog ∨ p.erase ≠ s.basis.erase :=
          (Decidable.em (p.catalog = s.basis.catalog)).elim
            (fun same => .inr fun mark => still ⟨same, mark⟩) .inl
        simp [FrozenGroup.commit, judged, stands, unmoved, dispositionOf, same, still, moved]
    · have other : p.cutAt ≠ s.basis.cutAt ∨ p.tip ≠ s.basis.tip ∨ p.meta ≠ s.basis.meta := by omega
      simp [FrozenGroup.commit, judged, stands, dispositionOf, same, other]

#print axioms link_judged

end RTDB.Link.table_commit
