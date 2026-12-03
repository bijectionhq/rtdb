import RTDB.System.Sim.Oracle

set_option autoImplicit false

namespace RTDB.System.Sim

inductive CanaryResult where
  | scanned (plaintext : Bool) (decryptingKey : Option String)
  | refused (code : String)
  deriving DecidableEq, Repr

structure CanaryScan where
  medium : String
  canary : String
  virtualMicros : Nat
  result : CanaryResult

structure ErasureObservation where
  canary : String
  committedAt : Nat
  erasureDelay : Nat
  physicalDelay : Nat
  observedThrough : Nat
  media : List String
  scans : List CanaryScan

private def deadline (observation : ErasureObservation) : Nat :=
  observation.committedAt + observation.erasureDelay + observation.physicalDelay

private def clearOfCanary : CanaryResult → Prop
  | .scanned plaintext decryptingKey => plaintext = false ∧ decryptingKey = none
  | .refused _ => False

private instance (result : CanaryResult) : Decidable (clearOfCanary result) := by
  cases result <;> unfold clearOfCanary <;> infer_instance

private def coveredAtDeadline (observation : ErasureObservation) (medium : String) (scan : CanaryScan) : Prop :=
  scan.medium = medium ∧ scan.canary = observation.canary ∧
  deadline observation ≤ scan.virtualMicros ∧ scan.virtualMicros ≤ observation.observedThrough

private instance (observation : ErasureObservation) (medium : String) (scan : CanaryScan) :
    Decidable (coveredAtDeadline observation medium scan) := by
  unfold coveredAtDeadline
  infer_instance

private def erasedFromMedia (observation : ErasureObservation) : Prop :=
  deadline observation ≤ observation.observedThrough →
    observation.media ≠ [] ∧
    (∀ medium ∈ observation.media, ∃ scan ∈ observation.scans, coveredAtDeadline observation medium scan) ∧
    ∀ scan ∈ observation.scans, scan.canary = observation.canary →
      deadline observation ≤ scan.virtualMicros →
      scan.virtualMicros ≤ observation.observedThrough ∧ clearOfCanary scan.result

private instance (observation : ErasureObservation) : Decidable (erasedFromMedia observation) := by
  unfold erasedFromMedia
  infer_instance

def erasedCanaries : Oracle (List ErasureObservation) where
  name := .erase
  Holds := fun trace => ∀ observation ∈ trace, erasedFromMedia observation
  check := fun trace => trace.all fun observation => decide (erasedFromMedia observation)
  decides := by
    intro trace
    simp only [List.all_eq_true, decide_eq_true_eq]
  antecedent := fun trace => trace.any fun observation => decide (deadline observation ≤ observation.observedThrough)

private def window : ErasureObservation :=
  ⟨"erased-row", 7, 10, 3, 21, ["object-store", "keeper-wal"],
    [⟨"object-store", "erased-row", 20, .scanned false none⟩,
     ⟨"keeper-wal", "erased-row", 21, .scanned false none⟩]⟩

example : erasedCanaries.check [window] = true := by decide

theorem missing_canary_scan_rejected : erasedCanaries.check
    [{ window with scans := [⟨"object-store", "erased-row", 20, .scanned false none⟩] }] = false := by decide

theorem live_decryption_after_erasure_rejected : erasedCanaries.check
    [{ window with scans := ⟨"keeper-wal", "erased-row", 20, .scanned false (some "generation-2")⟩ :: window.scans }]
    = false := by decide

theorem plaintext_after_erasure_rejected : erasedCanaries.check
    [{ window with scans := ⟨"object-store", "erased-row", 21, .scanned true none⟩ :: window.scans }] = false := by decide

example : erasedCanaries.check
    [{ window with scans := ⟨"object-store", "erased-row", 20, .refused "rtdb/unavailable"⟩ :: window.scans }]
    = false := by decide

example : erasedCanaries.check [{ window with canary := "different-row" }] = false := by decide

end RTDB.System.Sim
