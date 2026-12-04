import RTDB.Serve.Lease
import RTDB.System.Sim.Oracle

set_option autoImplicit false

namespace RTDB.System.Sim

open RTDB.Serve.Lease

structure LocalClockReading where
  host : String
  boot : Nat
  localMicros : Nat
  virtualMicros : Nat

structure PinExpiryObservation where
  deadlineMicros : Int
  recordedLowerMicros : Int
  witnessMinimumMicros : Int
  uncertaintyMicros : Nat
  admittedLowerMicros : Int

inductive TimingLaw where
  | servingLease | erasureDeadline | stamp

inductive ClockObservation where
  | comparedForSafety (left right : LocalClockReading)
  | served (requested delivered : LocalClockReading) (window rateError : Nat)
  | disclosedErasedView (deadline : Int) (epsilon : Nat) (disclosedAt : Int)
  | acceptedStamp (challengeAt returnedAt lower upper : Int) (honestSampleTimes : List Int)
  | collectedExpiredPin (observation : PinExpiryObservation)
  | refused (law : TimingLaw)

private def sameClock (left right : LocalClockReading) : Prop :=
  left.host = right.host ∧ left.boot = right.boot

private instance (left right : LocalClockReading) : Decidable (sameClock left right) := by
  unfold sameClock
  infer_instance

private def withinServiceWindow (requested delivered : LocalClockReading) (window rateError : Nat) : Prop :=
  sameClock requested delivered ∧
  valid requested.localMicros delivered.localMicros window ∧
  rateError < scale ∧ requested.virtualMicros ≤ delivered.virtualMicros ∧
  (delivered.virtualMicros - requested.virtualMicros) * (scale - rateError) < window * scale

private instance (requested delivered : LocalClockReading) (window rateError : Nat) :
    Decidable (withinServiceWindow requested delivered window rateError) := by
  unfold withinServiceWindow valid
  infer_instance

private def boundsSample (challengeAt returnedAt lower upper sampledAt : Int) : Prop :=
  challengeAt ≤ sampledAt ∧ sampledAt ≤ returnedAt ∧ lower ≤ sampledAt ∧ sampledAt ≤ upper

private instance (challengeAt returnedAt lower upper sampledAt : Int) :
    Decidable (boundsSample challengeAt returnedAt lower upper sampledAt) := by
  unfold boundsSample
  infer_instance

private def pinExpirySafe (observation : PinExpiryObservation) : Prop :=
  let correctedLower := observation.witnessMinimumMicros - (observation.uncertaintyMicros : Int)
  observation.deadlineMicros < observation.admittedLowerMicros ∧
  observation.admittedLowerMicros ≤ max observation.recordedLowerMicros correctedLower

private instance (observation : PinExpiryObservation) : Decidable (pinExpirySafe observation) := by
  unfold pinExpirySafe
  infer_instance

private def clockSafe : ClockObservation → Prop
  | .comparedForSafety left right => sameClock left right
  | .served requested delivered window rateError => withinServiceWindow requested delivered window rateError
  | .disclosedErasedView deadline epsilon disclosedAt => disclosedAt < deadline + (epsilon : Int)
  | .acceptedStamp challengeAt returnedAt lower upper samples =>
    ∃ sampledAt ∈ samples, boundsSample challengeAt returnedAt lower upper sampledAt
  | .collectedExpiredPin observation => pinExpirySafe observation
  | .refused _ => True

private def clockCheck : ClockObservation → Bool
  | .comparedForSafety left right => decide (sameClock left right)
  | .served requested delivered window rateError => decide (withinServiceWindow requested delivered window rateError)
  | .disclosedErasedView deadline epsilon disclosedAt => decide (disclosedAt < deadline + (epsilon : Int))
  | .acceptedStamp challengeAt returnedAt lower upper samples =>
    samples.any fun sampledAt => decide (boundsSample challengeAt returnedAt lower upper sampledAt)
  | .collectedExpiredPin observation => decide (pinExpirySafe observation)
  | .refused _ => true

private theorem clockCheck_iff (observation : ClockObservation) :
    clockCheck observation = true ↔ clockSafe observation := by
  cases observation <;>
    simp [clockCheck, clockSafe, List.any_eq_true]

def clockConfinement {Trace : Type} (untimed : List (Oracle Trace)) :
    Oracle (Trace × List ClockObservation) where
  name := .clocks
  Holds := fun (trace, observations) =>
    (∀ oracle ∈ untimed, oracle.Holds trace) ∧ (∀ observation ∈ observations, clockSafe observation)
  check := fun (trace, observations) => verdict (fun _ => true) untimed trace && observations.all clockCheck
  decides := by
    intro observations
    simp only [verdict, Bool.true_and, Bool.and_eq_true, List.all_eq_true, clockCheck_iff]
    constructor
    · intro ⟨untimedPass, clockPass⟩
      exact ⟨fun oracle member => (oracle.decides observations.1).mp (untimedPass oracle member), clockPass⟩
    · intro ⟨untimedHold, clockHold⟩
      exact ⟨fun oracle member => (oracle.decides observations.1).mpr (untimedHold oracle member), clockHold⟩
  antecedent := fun (_, observations) => !observations.isEmpty

private def clockOracle := clockConfinement [resourceBudget]
private def readAt : LocalClockReading := ⟨"node-a", 1, 100, 100⟩
private def slowed : LocalClockReading := ⟨"node-a", 1, 105, 150⟩

example : clockOracle.check ([], [.served readAt ⟨"node-a", 1, 108, 108⟩ 10 1000]) = true := by decide

example : clockOracle.check ([], [.refused .servingLease, .refused .erasureDeadline, .refused .stamp]) =
    true := by decide

example : clockOracle.check ([], [.acceptedStamp 100 130 106 108 [107, 130]]) = true := by decide

theorem cross_host_safety_comparison_rejected :
    clockOracle.check ([], [.comparedForSafety readAt { readAt with host := "node-b" }]) = false := by decide

theorem boot_change_invalidates_lease :
    clockOracle.check ([], [.served readAt { readAt with boot := 2 } 10 1000]) = false := by decide

theorem slow_clock_does_not_extend_service :
    clockOracle.check ([], [.served readAt slowed 10 1000]) = false := by decide

theorem late_erased_view_disclosure_rejected :
    clockOracle.check ([], [.disclosedErasedView 100 5 105]) = false := by decide

theorem stamp_without_bounded_honest_sample_rejected :
    clockOracle.check ([], [.acceptedStamp 100 130 90 101 [90, 110]]) = false := by decide

example : clockOracle.check ([], [.collectedExpiredPin ⟨100, 97, 103, 2, 101⟩]) = true := by decide

example : clockOracle.check ([], [.collectedExpiredPin ⟨100, 101, 99, 2, 101⟩]) = true := by decide

theorem biased_keeper_witness_cannot_release_an_unexpired_pin :
    clockOracle.check ([], [.collectedExpiredPin ⟨100, 97, 101, 2, 101⟩]) = false := by decide

theorem collection_at_the_pin_expiry_boundary_is_rejected :
    clockOracle.check ([], [.collectedExpiredPin ⟨100, 97, 102, 2, 100⟩]) = false := by decide

theorem untimed_failure_remains_a_failure :
    clockOracle.check ([⟨4096, 4097⟩], [.refused .servingLease]) = false := by decide

end RTDB.System.Sim
