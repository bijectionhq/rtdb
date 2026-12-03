import RTDB.Core.History
import RTDB.System.Sim.Oracle

set_option autoImplicit false

namespace RTDB.System.Sim

open RTDB.Core (Cut Incarnation)

structure LossDeclaration where
  successor : Incarnation
  predecessorCut : Cut

inductive LossResolution where
  | stopped
  | resumed (declaration : Option LossDeclaration) (predecessorPrefix : List (List UInt8))

structure SurvivorRecovery where
  predecessor : Incarnation
  verifiedSurvivors : List Cut
  predecessorHistory : List (List UInt8)
  resolution : LossResolution

private def covered (declaration : LossDeclaration) (survivor : Cut) : Prop :=
  survivor.incarnation = declaration.predecessorCut.incarnation ∧ survivor.through ≤ declaration.predecessorCut.through

private instance (declaration : LossDeclaration) (survivor : Cut) : Decidable (covered declaration survivor) := by
  unfold covered
  infer_instance

private def validRecovery (recovery : SurvivorRecovery) : Prop :=
  match recovery.resolution with
  | .stopped => True
  | .resumed none _ => False
  | .resumed (some declaration) restoredPrefix =>
    let restored := declaration.predecessorCut.through
    declaration.predecessorCut.incarnation = recovery.predecessor ∧ declaration.successor ≠ recovery.predecessor ∧
    declaration.predecessorCut ∈ recovery.verifiedSurvivors ∧
    (∀ survivor ∈ recovery.verifiedSurvivors, covered declaration survivor) ∧
    restoredPrefix.length = restored ∧ restoredPrefix = recovery.predecessorHistory.take restored

private instance (recovery : SurvivorRecovery) : Decidable (validRecovery recovery) := by
  unfold validRecovery
  cases recovery.resolution
  · infer_instance
  · rename_i declaration _
    cases declaration <;> infer_instance

def survivorRecovery : Oracle (List SurvivorRecovery) where
  name := .loss
  Holds := fun recoveries => ∀ recovery ∈ recoveries, validRecovery recovery
  check := fun recoveries => recoveries.all fun recovery => decide (validRecovery recovery)
  decides := by
    intro recoveries
    simp only [List.all_eq_true, decide_eq_true_eq]
  antecedent := fun recoveries => !recoveries.isEmpty

private def incarnation (byte : UInt8) : Incarnation := ⟨Vector.replicate 32 byte⟩
private def cut (through : Nat) : Cut := ⟨incarnation 1, through⟩
private def recovered : SurvivorRecovery :=
  ⟨incarnation 1, [cut 1, cut 2], [[5], [6], [7]], .resumed (some ⟨incarnation 2, cut 2⟩) [[5], [6]]⟩

example : survivorRecovery.check [recovered] = true := by decide
example : survivorRecovery.check [{ recovered with resolution := .stopped }] = true := by decide

theorem silent_loss_rejected : survivorRecovery.check
    [{ recovered with resolution := .resumed none [[5], [6]] }] = false := by decide

theorem below_surviving_cut_rejected : survivorRecovery.check
    [{ recovered with resolution := .resumed (some ⟨incarnation 2, cut 1⟩) [[5]] }] = false := by decide

theorem changed_survivor_prefix_rejected : survivorRecovery.check
    [{ recovered with resolution := .resumed (some ⟨incarnation 2, cut 2⟩) [[5], [7]] }] = false := by decide

end RTDB.System.Sim
