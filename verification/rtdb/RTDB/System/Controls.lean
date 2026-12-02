import RTDB.Erase.Views
import RTDB.System.Assumptions

set_option autoImplicit false

namespace RTDB.System.Controls

open Units

example : (ofMillis 17).microseconds = 17000 ∧
    floorMillis ⟨17001⟩ = 17 ∧ ceilMillis ⟨17001⟩ = 18 := by decide

example : (StreamRole.journal.ensembleSize, StreamRole.rootControl.ensembleSize,
    StreamRole.activationControl.ensembleSize, StreamRole.application.ensembleSize) = (5, 5, 5, 3) := by
  decide

example : RtdbGuarantee.inScope .defaultMode (.g16 .supersededSilent) = true ∧
    RtdbGuarantee.inScope .defaultMode (.g16 .exactStart) = false ∧
    RtdbGuarantee.inScope .defaultMode (.g19 .labelObservations) = true := by decide

theorem two_members_are_insufficient_for_an_application_ensemble :
    ¬ AdmittedEnsemble .application ([0, 1] : List Nat) id := by
  intro admitted
  exact (by decide : ¬ 2 = 3) admitted.size

private def groupedApplicationMembers : List Nat := [0, 1, 2]

private def groupedApplicationZone (member : Nat) : Nat := member / 2

theorem a_shared_application_zone_can_exceed_the_loss_budget :
    ¬ AdmittedEnsemble .application groupedApplicationMembers groupedApplicationZone := by
  intro admitted
  exact (by decide : ¬ 2 ≤ 1) (admitted.zoneLimit 0)

theorem custody_quiet_without_the_margin_can_expire_during_writer_activity :
    ¬ ∀ (writerQuiet custodyQuiet idle : Nat), 0 < writerQuiet →
      idle < 4 * writerQuiet → idle < custodyQuiet := by
  intro preserves
  exact (by decide : ¬ 4 < 4) (preserves 2 4 4 (by decide) (by decide))

private def shortDeadline : Erase.Timed.ClockBound := ⟨4, 0, 2⟩

private def immediateArm : Erase.Timed.ArmAttempt := ⟨1, 1, 1, 3⟩

theorem short_erasure_deadline_allows_a_stale_lease :
    ¬ ErasureDeadlineMargin 0 ⟨4⟩ ⟨0⟩ ⟨2⟩ ∧ immediateArm.anchored shortDeadline ∧
      immediateArm.deadline + shortDeadline.skew ≤ 3 ∧
      Erase.Timed.leaseValid shortDeadline 0 3 ∧ (0 : Int) < immediateArm.committedAt ∧
      Erase.Views.withheld 1 1 2 true false false = false ∧
      Erase.Views.withheld 1 1 2 true true false = true := by
  unfold ErasureDeadlineMargin Erase.Timed.ArmAttempt.anchored Erase.Timed.leaseValid
  decide

private def diskBackedKafka : KafkaConfig := {
  acknowledgementsAll := true
  minInSyncReplicas := 2
  replicationFactor := 3
  declaredReplicationFactor := 3
  uncleanElection := false
  retention := .unlimitedDelete
  rackDiverseIsr := false
  flushMessages := some 1
  flushMillis := none
}

theorem unqualified_kafka_is_refused_at_open : diskBackedKafka.admitsOpen = true ∧
    ({diskBackedKafka with flushMessages := none} : KafkaConfig).admitsOpen = false ∧
    ({diskBackedKafka with acknowledgementsAll := false} : KafkaConfig).admitsOpen = false := by decide

end RTDB.System.Controls
