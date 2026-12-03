import RTDB.System.Sim.Oracle

set_option autoImplicit false

namespace RTDB.System.Sim

structure ProgressBounds where
  quietMicros : Nat
  rateErrorPpm : Nat
  networkMicros : Nat
  eventMicros : Nat
  sealRounds : Nat
  catchUpMicros : Nat
  emptyTailMicros : Nat

structure ProgressWindow where
  observedThrough : Nat
  completedAt : Option Nat

inductive ProgressObservation where
  | unplanned (quietSince eligibleSince : Nat) (window : ProgressWindow)
  | planned (releasedAt : Nat) (window : ProgressWindow)
  | custodyRetake (fencedAt : Nat) (window : ProgressWindow)
  | liveWriter (maximumGap : Nat) (fenced : Bool)
  | admittedRequest (arrivedAt deadline : Nat) (window : ProgressWindow)

private def ppm : Nat := 1000000

private def quietElapsed (bounds : ProgressBounds) : Nat :=
  let minimumRate := ppm - bounds.rateErrorPpm
  (bounds.quietMicros * ppm + minimumRate - 1) / minimumRate

private def sealMicros (bounds : ProgressBounds) : Nat := bounds.sealRounds * bounds.networkMicros

private def workWindow (bounds : ProgressBounds) : ProgressObservation → Option (Nat × Nat × ProgressWindow)
  | .unplanned quietSince eligibleSince window =>
    let start := max quietSince eligibleSince
    let deadline := max (quietSince + quietElapsed bounds) eligibleSince +
      bounds.eventMicros + sealMicros bounds + bounds.catchUpMicros
    some (start, deadline, window)
  | .planned releasedAt window =>
    some (releasedAt, releasedAt + bounds.eventMicros + sealMicros bounds + bounds.emptyTailMicros, window)
  | .custodyRetake fencedAt window =>
    some (fencedAt, fencedAt + sealMicros bounds + bounds.emptyTailMicros, window)
  | .admittedRequest arrivedAt deadline window => some (arrivedAt, deadline, window)
  | .liveWriter .. => none

private def within (start deadline : Nat) (window : ProgressWindow) : Prop :=
  start ≤ deadline ∧ start ≤ window.observedThrough ∧
  match window.completedAt with
  | none => window.observedThrough < deadline
  | some completed => start ≤ completed ∧ completed ≤ window.observedThrough ∧ completed ≤ deadline

private instance (start deadline : Nat) (window : ProgressWindow) : Decidable (within start deadline window) := by
  unfold within
  cases window.completedAt <;> infer_instance

private def liveWriterBound (bounds : ProgressBounds) (maximumGap : Nat) (fenced : Bool) : Prop :=
  (maximumGap + bounds.networkMicros) * (ppm + bounds.rateErrorPpm) < bounds.quietMicros * ppm →
  fenced = false

private instance (bounds : ProgressBounds) (maximumGap : Nat) (fenced : Bool) :
    Decidable (liveWriterBound bounds maximumGap fenced) := by
  unfold liveWriterBound
  infer_instance

private def validProgress (bounds : ProgressBounds) (observation : ProgressObservation) : Prop :=
  match observation with
  | .liveWriter maximumGap fenced => liveWriterBound bounds maximumGap fenced
  | other => match workWindow bounds other with
    | none => False
    | some (start, deadline, window) => within start deadline window

private instance (bounds : ProgressBounds) (observation : ProgressObservation) :
    Decidable (validProgress bounds observation) := by
  cases observation <;> unfold validProgress workWindow <;> infer_instance

def progress (bounds : ProgressBounds) : Oracle (List ProgressObservation) where
  name := .progress
  Holds := fun trace => bounds.rateErrorPpm < ppm ∧ ∀ observation ∈ trace, validProgress bounds observation
  check := fun trace => decide (bounds.rateErrorPpm < ppm) &&
    trace.all (fun observation => decide (validProgress bounds observation))
  decides := by
    intro trace
    simp only [Bool.and_eq_true, decide_eq_true_eq, List.all_eq_true]
  antecedent := fun trace => trace.any fun observation =>
    match observation with
    | .liveWriter gap _ => decide ((gap + bounds.networkMicros) * (ppm + bounds.rateErrorPpm) < bounds.quietMicros * ppm)
    | other => match workWindow bounds other with
      | none => false
      | some (_, deadline, window) => window.completedAt.isSome || decide (deadline ≤ window.observedThrough)

private def testBounds : ProgressBounds := ⟨90, 100000, 10, 5, 2, 4, 2⟩

example : (progress testBounds).check [.unplanned 0 20 ⟨129, some 129⟩] = true := by decide
example : (progress testBounds).check [.planned 10 ⟨37, some 37⟩] = true := by decide
example : (progress testBounds).check [.custodyRetake 10 ⟨32, some 32⟩] = true := by decide

theorem late_failover_rejected : (progress testBounds).check [.unplanned 0 20 ⟨130, some 130⟩] = false := by decide
theorem timely_holder_fence_rejected : (progress testBounds).check [.liveWriter 30 true] = false := by decide
theorem uncompleted_admitted_request_rejected :
    (progress testBounds).check [.admittedRequest 10 20 ⟨20, none⟩] = false := by decide

example : (progress testBounds).check [.admittedRequest 10 20 ⟨19, none⟩] = true := by decide
example : (progress testBounds).antecedent [.admittedRequest 10 20 ⟨19, none⟩] = false := by decide

end RTDB.System.Sim
