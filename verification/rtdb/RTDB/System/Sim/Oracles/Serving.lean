import RTDB.System.Sim.Oracle

set_option autoImplicit false

namespace RTDB.System.Sim

inductive ServingCause where
  | fenced
  | release (stoppingWriter releasedWriter : Nat)
  | ended
  | controlPlane

private def permittedCause : ServingCause → Prop
  | .fenced | .ended => True
  | .release stoppingWriter releasedWriter => stoppingWriter = releasedWriter
  | .controlPlane => False

private instance (cause : ServingCause) : Decidable (permittedCause cause) := by
  cases cause <;> unfold permittedCause <;> infer_instance

def servingCauses : Oracle (List ServingCause) where
  name := .serving
  Holds := fun causes => ∀ cause ∈ causes, permittedCause cause
  check := fun causes => causes.all (fun cause => decide (permittedCause cause))
  decides := by
    intro causes
    simp only [List.all_eq_true, decide_eq_true_eq]
  antecedent := fun causes => !causes.isEmpty

example : servingCauses.check [.fenced, .release 7 7, .ended] = true := by decide

theorem control_plane_stop_rejected :
    servingCauses.check [.fenced, .controlPlane] = false := by decide

example : servingCauses.check [.release 7 8] = false := by decide

end RTDB.System.Sim
