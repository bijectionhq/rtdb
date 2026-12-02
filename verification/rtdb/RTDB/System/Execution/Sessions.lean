import RTDB.System.Compose.Kafka

set_option autoImplicit false

namespace RTDB.System.Execution

open Compose

private def bootNumber {Local : Type} : Node Local → Nat
  | .stopped boot | .running boot _ => boot

private theorem boot_step_mono {Value : Type} {backend : Backend Value}
    {before after : State backend} {action : Action backend}
    (step : Next before action after) (node : NodeId) :
    bootNumber (before.nodes node) ≤ bootNumber (after.nodes node) := by
  cases step with
  | @crash target boot replicas running =>
    by_cases same : node = target
    · subst node
      simp [bootNumber, running]
    · simp [same]
  | @restart target boot stopped =>
    by_cases same : node = target
    · subst node
      simp [bootNumber, stopped]
    · simp [same]
  | @replica db target boot replicas command running allowed within =>
    by_cases same : node = target
    · subst node
      simp [State.applyCommand, bootNumber, running]
    · simp [State.applyCommand, same]
  | idle | log | ledger | object => exact Nat.le_refl _

private theorem boot_monotone {Value : Type} {backend : Backend Value}
    (run : Run (machine backend)) (node : NodeId) {earlier later : Nat} (ordered : earlier ≤ later) :
    bootNumber ((run.state earlier).nodes node) ≤ bootNumber ((run.state later).nodes node) := by
  induction ordered with
  | refl => exact Nat.le_refl _
  | step ordered ih => exact Nat.le_trans ih (boot_step_mono (run.next _) node)

private theorem restart_advances_boot {Value : Type} {backend : Backend Value}
    {before after : State backend} {node : NodeId} (step : Next before (.restart node) after) :
    bootNumber (before.nodes node) < bootNumber (after.nodes node) := by
  cases step with
  | restart stopped => simp [bootNumber, stopped]

/-- A restart separates the session identities of all earlier and later running nodes at that address. -/
theorem restart_separates_running_sessions {Value : Type} {backend : Backend Value}
    (run : Run (machine backend)) (node : NodeId) {earlier restart later old new : Nat}
    {oldLocal newLocal : DatabaseId → Database.Replica}
    (before : earlier ≤ restart) (after : restart < later)
    (stoppedAndRestarted : run.action restart = .restart node)
    (oldSession : (run.state earlier).nodes node = .running old oldLocal)
    (newSession : (run.state later).nodes node = .running new newLocal) :
    old < new := by
  have actual := run.next restart
  rw [stoppedAndRestarted] at actual
  have advanced := restart_advances_boot actual
  have earlierBoot := boot_monotone run node before
  have laterBoot := boot_monotone run node (Nat.succ_le_of_lt after)
  rw [oldSession] at earlierBoot
  rw [newSession] at laterBoot
  exact Nat.lt_of_le_of_lt earlierBoot (Nat.lt_of_lt_of_le advanced laterBoot)


theorem restarted_kafka_session_cannot_observe_old_barrier {Value : Type}
    (run : Run (machine (Kafka.backend Value))) (db : DatabaseId) (node : NodeId)
    {earlier restart later old new epoch position seen appliedAtRequest invocation : Nat}
    {oldLocal newLocal : DatabaseId → Database.Replica}
    (before : earlier ≤ restart) (after : restart < later)
    (restarted : run.action restart = .restart node)
    (oldSession : (run.state earlier).nodes node = .running old oldLocal)
    (newSession : (run.state later).nodes node = .running new newLocal)
    (published : ((run.state later).log db).history[position - 1]? =
      some (.barrier ⟨node, old⟩ seen appliedAtRequest invocation)) :
    ¬ (Database.Command.reply (.head epoch position appliedAtRequest true invocation)).allows
      ((run.state later).database db).journal ((run.state later).database db).ledger
      ⟨node, new⟩ (newLocal db) := by
  intro allowed
  have observed : Kafka.Partition.observed ((run.state later).log db) ⟨node, new⟩
    (.head epoch position appliedAtRequest true invocation) := allowed.2
  obtain ⟨_, _, _, barrier, _⟩ := observed
  rw [published] at barrier
  have holder := (Kafka.Produced.barrier.inj (Option.some.inj barrier)).1
  have fresh := restart_separates_running_sessions run node before after restarted oldSession newSession
  exact Nat.ne_of_lt fresh (congrArg SessionId.boot holder)


theorem restarted_kafka_session_cannot_ack_old_write {Value : Type}
    (run : Run (machine (Kafka.backend Value))) (db : DatabaseId) (node : NodeId)
    {earlier restart later old new epoch through sequence proposal : Nat} {frame : Core.Framed Value}
    {oldLocal newLocal : DatabaseId → Database.Replica}
    (before : earlier ≤ restart) (after : restart < later)
    (restarted : run.action restart = .restart node)
    (oldSession : (run.state earlier).nodes node = .running old oldLocal)
    (newSession : (run.state later).nodes node = .running new newLocal)
    (published : ((run.state later).log db).history[through - 1]? =
      some (.write ⟨node, old⟩ epoch sequence proposal frame)) :
    ¬ (Database.Command.reply (.readBack epoch through frame.stored.digest true)).allows
      ((run.state later).database db).journal ((run.state later).database db).ledger
      ⟨node, new⟩ (newLocal db) := by
  intro allowed
  have observed : Kafka.Partition.observed ((run.state later).log db) ⟨node, new⟩
    (.readBack epoch through frame.stored.digest true) := allowed.2
  obtain ⟨_, producer, _, _, _, stored, _, matching⟩ := observed
  rw [published] at stored
  have issuer := (Kafka.Produced.write.inj (Option.some.inj stored)).1
  have producerMatches : producer = ⟨node, new⟩ := (of_decide_eq_true matching.symm).1
  have fresh := restart_separates_running_sessions run node before after restarted oldSession newSession
  exact Nat.ne_of_lt fresh (congrArg SessionId.boot (issuer.trans producerMatches))

end RTDB.System.Execution
