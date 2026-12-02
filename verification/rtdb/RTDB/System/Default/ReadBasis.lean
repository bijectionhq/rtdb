import RTDB.System.Default.Deployment
import RTDB.System.Execution.ErasureRead

set_option autoImplicit false

namespace RTDB.System.Default

open Compose

/-- Fresh readiness at a published Kafka barrier gives a basis for a cap through the next chronon. -/
theorem fresh_kafka_barrier_has_exact_basis {Value : Type} (run : Run (machine (Kafka.backend Value)))
    {time : Nat} {db : DatabaseId} {before after : List (Kafka.Produced Value)} {caller : SessionId}
    {seen appliedAtRequest invocation : Nat}
    (published : run.action time =
      .log (.partition db (.append (before ++ .barrier caller seen appliedAtRequest invocation :: after)))) :
    let view := ((run.state (time + 1)).database db).journal.view
    let position := barrierPosition run db time before
    let recorded := Execution.recordedTimeThrough view position
    view.history[position - 1]? = some none ∧
      ∃ invoked < time, Request.mk db caller (.head seen appliedAtRequest invocation) ∈
        emitted (run.state invoked) (run.action invoked) ∧
        ∀ (admission applied target : Nat) (sealedMine : Option Nat) (writer : Bool) (cap : Core.Time),
          admission ≤ invoked →
          Recovery.Readiness.readiness applied position true sealedMine target writer = .fresh applied →
          cap ≤ recorded + 1 →
          (∀ later ≥ time + 1, Execution.physicalReadBasis ((run.state later).database db).journal.view
            applied applied cap = some ⟨recorded, recorded, cap⟩) ∧
            ∀ ackTime through, ackTime < admission → AcknowledgedAt run db ackTime through → through ≤ applied := by
  let view := ((run.state (time + 1)).database db).journal.view
  let position := barrierPosition run db time before
  let recorded := Execution.recordedTimeThrough view position
  have step := run.next time
  rw [published] at step
  let returned := Kafka.barrierReadBack before after caller seen appliedAtRequest invocation step
  have inert : view.history[position - 1]? = some none := by
    change (Log.Kafka.committed ((run.state (time + 1)).log db).raw.history)[position - 1]? = some none
    simpa only [returned, position, Log.Kafka.BarrierReadBack.position, Kafka.barrierReadBack, barrierPosition,
      Log.View.head, Kafka.Produced.records_length] using Log.Kafka.barrier_slot_is_inert returned
  have positive : 0 < position := Nat.succ_pos _
  have within : position ≤ view.head := by
    have located := (List.getElem?_eq_some_iff.mp inert).1
    change position ≤ view.history.length
    omega
  obtain ⟨invoked, earlier, sent, covers⟩ := fresh_read_covers_kafka_acks run published
  refine ⟨inert, invoked, earlier, sent, ?_⟩
  intro admission applied target sealedMine writer cap original ready capBound
  refine ⟨?_, covers admission applied target sealedMine writer original ready⟩
  have exactPosition : applied = position :=
    (Recovery.Readiness.readiness_fresh_iff applied position target true writer sealedMine).mp ready |>.2.1
  have captured : Execution.physicalReadBasis view applied applied cap = some ⟨recorded, recorded, cap⟩ := by
    rw [exactPosition]
    exact ite_eq_left ⟨Nat.le_refl _, within, Int.le_refl _, capBound⟩
  intro later coversBarrier
  exact Execution.physical_read_basis_stable_at_old_pair
    ((logPort run db (Kafka.journal_grows run db)).grows coversBarrier) captured

theorem fresh_barrier_basis_uses_time_before_later_batch :
    let caller : SessionId := ⟨1, 1⟩
    let digest : Core.Digest := Vector.replicate 32 0
    let header : Core.Header := ⟨digest, none⟩
    let claim : Core.Framed Unit := ⟨1, header, ⟨.claim ⟨1, .writer⟩, digest⟩⟩
    let first : Core.Framed Unit := ⟨2, header, ⟨.batch ⟨6, [], none, none⟩, digest⟩⟩
    let later : Core.Framed Unit := ⟨4, header, ⟨.batch ⟨9, [], none, none⟩, digest⟩⟩
    let partition : Kafka.Partition Unit := ⟨[.claim caller 1 .none 0 claim,
      .write caller 1 0 0 first, .barrier caller 1 3 0, .write caller 1 1 0 later], 0, by decide⟩
    (partition.view.history[2]?) = some none ∧
      Execution.physicalReadBasis partition.view 3 3 7 = some ⟨6, 6, 7⟩ := by
  exact ⟨rfl, rfl⟩

end RTDB.System.Default
