import RTDB.System.Sim.Faults

set_option autoImplicit false

namespace RTDB.System.Sim

structure Oracle (Trace : Type) where
  name : OracleId
  Holds : Trace → Prop
  check : Trace → Bool
  decides : ∀ trace, check trace = true ↔ Holds trace
  antecedent : Trace → Bool

def verdict {Trace : Type} (admissible : Trace → Bool) (oracles : List (Oracle Trace))
    (trace : Trace) : Bool :=
  admissible trace && oracles.all (fun oracle => oracle.check trace)

theorem verdict_iff {Trace : Type} (admissible : Trace → Bool)
    (Admissible : Trace → Prop)
    (admissible_decides : ∀ trace, admissible trace = true ↔ Admissible trace)
    (oracles : List (Oracle Trace)) (trace : Trace) :
    verdict admissible oracles trace = true ↔
      Admissible trace ∧ ∀ oracle ∈ oracles, oracle.Holds trace := by
  simp only [verdict, Bool.and_eq_true, admissible_decides, List.all_eq_true]
  constructor
  · intro ⟨admitted, holds⟩
    exact ⟨admitted, fun oracle member => (oracle.decides trace).mp (holds oracle member)⟩
  · intro ⟨admitted, holds⟩
    exact ⟨admitted, fun oracle member => (oracle.decides trace).mpr (holds oracle member)⟩

structure ResourceObservation where
  configuredBytes : Nat
  accountedBytes : Nat

def resourceBudget : Oracle (List ResourceObservation) where
  name := .bounded
  Holds := fun rows => ∀ row ∈ rows, row.accountedBytes ≤ row.configuredBytes
  check := fun rows => rows.all (fun row => decide (row.accountedBytes ≤ row.configuredBytes))
  decides := by
    intro rows
    simp only [List.all_eq_true, decide_eq_true_eq]
  antecedent := fun rows => !rows.isEmpty

theorem controls_rejected :
    verdict (fun _ => true) [resourceBudget] [⟨4096, 4097⟩] = false := by decide

end RTDB.System.Sim
