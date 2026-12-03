import RTDB.System.Sim.Oracle

set_option autoImplicit false

namespace RTDB.System.Sim

inductive ObjectReadClass where
  | root | catalog | tail | data | archive
  deriving DecidableEq

private def installInput : ObjectReadClass → Prop
  | .root | .catalog | .tail => True
  | .data | .archive => False

private instance (object : ObjectReadClass) : Decidable (installInput object) := by
  cases object <;> unfold installInput <;> infer_instance

def wakeInstallReads : Oracle (List ObjectReadClass) where
  name := .idle
  Holds := fun reads => ∀ object ∈ reads, installInput object
  check := fun reads => reads.all fun object => decide (installInput object)
  decides := by
    intro reads
    simp only [List.all_eq_true, decide_eq_true_eq]
  antecedent := fun reads => !reads.isEmpty

structure InstallTwins where
  original : List ObjectReadClass
  largerHistory : List ObjectReadClass

def installTwinDataReads : Oracle (List InstallTwins) where
  name := .size
  Holds := fun twins => ∀ pair ∈ twins, .data ∉ pair.original ∧ .data ∉ pair.largerHistory
  check := fun twins => twins.all fun pair => decide (.data ∉ pair.original ∧ .data ∉ pair.largerHistory)
  decides := by
    intro twins
    simp only [List.all_eq_true, decide_eq_true_eq]
  antecedent := fun twins => !twins.isEmpty

example : wakeInstallReads.check [.root, .catalog, .tail] = true := by decide

theorem wake_hydration_rejected : wakeInstallReads.check [.root, .data] = false := by decide

example : installTwinDataReads.check [⟨[.root, .tail], [.root, .catalog, .tail]⟩] = true := by decide

theorem larger_history_twin_data_read_rejected :
    installTwinDataReads.check [⟨[.root], [.root, .data]⟩] = false := by decide

theorem common_data_read_rejected :
    installTwinDataReads.check [⟨[.root, .data], [.root, .data]⟩] = false := by decide

end RTDB.System.Sim
