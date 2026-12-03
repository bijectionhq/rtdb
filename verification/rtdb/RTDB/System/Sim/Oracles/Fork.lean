import RTDB.Core.History
import RTDB.System.Sim.Oracle

set_option autoImplicit false

namespace RTDB.System.Sim

open RTDB.Core (ObjectName)

inductive ForkObjectEffect where
  | put (object : ObjectName)
  | copy (source destination : ObjectName)
  deriving DecidableEq

inductive ForkObservation where
  | forkEffects (effects : List ForkObjectEffect)
  | deleted (object : ObjectName) (reachable : List ObjectName)
  | collected (stored reachable : List ObjectName)

private def validForkEvent : ForkObservation → Prop
  | .forkEffects effects => effects = []
  | .deleted object reachable => object ∉ reachable
  | .collected stored reachable =>
    (∀ object ∈ stored, object ∈ reachable) ∧ ∀ object ∈ reachable, object ∈ stored

private instance (event : ForkObservation) : Decidable (validForkEvent event) := by
  cases event <;> unfold validForkEvent <;> infer_instance

def fork : Oracle (List ForkObservation) where
  name := .fork
  Holds := fun trace => ∀ event ∈ trace, validForkEvent event
  check := fun trace => trace.all fun event => decide (validForkEvent event)
  decides := by
    intro trace
    simp only [List.all_eq_true, decide_eq_true_eq]
  antecedent := fun trace => trace.any fun event =>
    match event with
    | .forkEffects _ => true
    | _ => false

private def object (seq : Nat) : ObjectName := ⟨⟨Vector.replicate 32 1⟩, seq⟩

example : fork.check [.forkEffects [], .deleted (object 2) [object 1], .collected [object 1] [object 1]]
    = true := by decide

theorem fork_copy_rejected : fork.check [.forkEffects [.copy (object 1) (object 2)]] = false := by decide

theorem reachable_delete_rejected : fork.check [.deleted (object 1) [object 1]] = false := by decide

theorem collection_with_unreachable_object_rejected :
    fork.check [.collected [object 1, object 2] [object 1]] = false := by decide

end RTDB.System.Sim
