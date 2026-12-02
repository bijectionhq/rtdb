import RTDB.System.Default.Deployment
import RTDB.Writer.Outcome

set_option autoImplicit false

namespace RTDB.System.Default

open Compose

private theorem native_group_replies_once_after_applied_commit (group : Writer.Outcome.Group)
    (applied : Nat) (covered : group.last ≤ applied) (later : List Writer.Outcome.Event) :
    Writer.Outcome.advance group (Writer.Outcome.begin group) (.committed true applied :: later) = [.ack] := by
  have commits : Writer.Session.ackIfApplied group.last applied true = true := by
    simp [Writer.Session.ackIfApplied, RTDB.Read.Ack.mayAcknowledge, covered, Nat.zero_lt_of_lt group.nonempty]
  have report : Writer.Outcome.step group (Writer.Outcome.begin group) (.committed true applied) =
      (.finished .ack, some .ack) := by
    change (if Writer.Session.ackIfApplied group.last applied true then _ else _) = _
    rw [commits]
    rfl
  have atMost := Writer.Outcome.at_most_one_reply group (Writer.Outcome.begin group)
    (.committed true applied :: later)
  simp only [Writer.Outcome.advance, report, Option.toList_some, List.singleton_append, List.length_cons] at atMost
  have silent : Writer.Outcome.advance group (.finished .ack) later = [] :=
    List.length_eq_zero_iff.mp (by omega)
  simp [Writer.Outcome.advance, report, silent]

/-- An applied own-write observation at the supplied group’s last position yields one native outcome. -/
theorem applied_kafka_readback_completes_native_group {Value : Type}
    (run : Run (machine (Kafka.backend Value))) (db : DatabaseId) (time : Nat) (group : Writer.Outcome.Group)
    (ack : AcknowledgedAt run db time group.last) :
    ∃ node boot replicas epoch digest frame,
      run.action time = .replica db node (.reply (.readBack epoch group.last digest true)) ∧
      (run.state time).nodes node = .running boot replicas ∧
      frame.pos = group.last ∧ frame.stored.digest = digest ∧
      (∀ later ≥ time, ((run.state later).database db).journal.view.history[group.last - 1]? = some (some frame)) ∧
      ∀ laterEvents, Writer.Outcome.advance group (Writer.Outcome.begin group)
        (.committed true (replicas db).writer.applied :: laterEvents) = [.ack] := by
  obtain ⟨node, command, boot, replicas, ran, running, emits⟩ := ack
  obtain ⟨_, applied, epoch, digest, frame, rfl, position, stored, durable⟩ :=
    acknowledgement_is_durable run ran running emits
  exact ⟨node, boot, replicas, epoch, digest, frame, ran, running, position, stored, durable,
    native_group_replies_once_after_applied_commit group (replicas db).writer.applied applied⟩

theorem repeated_commit_notice_yields_one_group_reply :
    let group : Writer.Outcome.Group := ⟨4, 6, by decide⟩
    Writer.Outcome.advance group (Writer.Outcome.begin group)
      [.committed true 6, .committed true 6, .authorityLost] = [.ack] :=
  native_group_replies_once_after_applied_commit _ 6 (Nat.le_refl _) _

end RTDB.System.Default
