import RTDB.Liveness.Default
import RTDB.Read.Fresh
import RTDB.System.Compose.Kafka
import RTDB.Writer.Safety

set_option autoImplicit false

namespace RTDB.System.Default

open Compose

private theorem ack_command {command : Database.Command} {replica : Database.Replica} {through : Nat}
    (ack : Writer.Session.Effect.ack through ∈ command.effects replica) :
    ∃ epoch digest, command = .reply (.readBack epoch through digest true) ∧
      through ≤ replica.writer.applied := by
  unfold Database.Command.effects at ack
  cases event : command.event with
  | none => simp [event] at ack
  | some delivered =>
    simp only [event, Option.elim_some] at ack
    obtain ⟨epoch, _, _, readBack, applied⟩ :=
      Writer.Safety.ack_only_committed_applied_own replica.writer delivered through ack
    rw [readBack] at event
    cases command <;> simp [Database.Command.event] at event
    case reply observation =>
      cases observation <;> simp [Database.Observation.event] at event
      case readBack observedEpoch observedThrough digest own =>
        obtain ⟨rfl, rfl, rfl⟩ := event
        exact ⟨_, digest, rfl, applied⟩

private theorem replica_permits {Value : Type} {before after : State (Kafka.backend Value)}
    {db : DatabaseId} {node : NodeId} {boot : Nat} {replicas : DatabaseId → Database.Replica}
    {command : Database.Command} (step : Next before (.replica db node command) after)
    (running : before.nodes node = .running boot replicas) :
    command.allows (before.database db).journal (before.database db).ledger ⟨node, boot⟩ (replicas db) := by
  cases step with
  | replica runningHere allowed _ =>
    rw [running] at runningHere
    cases runningHere
    exact allowed

/-- The acknowledgement belongs to a concrete Kafka read-back and survives later publications. -/
theorem acknowledgement_is_durable {Value : Type} (run : Run (machine (Kafka.backend Value)))
    {time : Nat} {db : DatabaseId} {node : NodeId} {command : Database.Command} {through boot : Nat}
    {replicas : DatabaseId → Database.Replica}
    (executed : run.action time = .replica db node command)
    (running : (run.state time).nodes node = .running boot replicas)
    (ack : Writer.Session.Effect.ack through ∈ command.effects (replicas db)) :
    0 < through ∧ through ≤ (replicas db).writer.applied ∧
      ∃ epoch digest frame, command = .reply (.readBack epoch through digest true) ∧
        frame.pos = through ∧ frame.stored.digest = digest ∧
        ∀ later ≥ time, ((run.state later).database db).journal.view.history[through - 1]? =
          some (some frame) := by
  have step := run.next time
  rw [executed] at step
  have allowed := replica_permits step running
  obtain ⟨epoch, digest, rfl, applied⟩ := ack_command ack
  obtain ⟨_, observed⟩ := allowed
  obtain ⟨retained, producer, sequence, proposal, frame, _, published, matching⟩ := observed
  have digestMatches : frame.stored.digest = digest := (of_decide_eq_true matching.symm).2
  refine ⟨Nat.lt_of_le_of_lt (Nat.zero_le _) retained, applied, epoch, digest,
    { frame with pos := through }, rfl, rfl, digestMatches, ?_⟩
  intro later ordered
  have growing := (logPort run db (Kafka.journal_grows run db)).grows ordered
  obtain ⟨suffix, history⟩ := growing.1
  have index := (List.getElem?_eq_some_iff.mp published).1
  change through - 1 < ((run.state time).database db).journal.view.history.length at index
  change ((run.state time).database db).journal.view.history ++ suffix =
    ((run.state later).database db).journal.view.history at history
  rw [← history, List.getElem?_append_left index]
  exact published

def AcknowledgedAt {Value : Type} (run : Run (machine (Kafka.backend Value))) (db : DatabaseId)
    (time through : Nat) : Prop :=
  ∃ (node : NodeId) (command : Database.Command) (boot : Nat) (replicas : DatabaseId → Database.Replica),
    run.action time = .replica db node command ∧ (run.state time).nodes node = .running boot replicas ∧
      Writer.Session.Effect.ack through ∈ command.effects (replicas db)

/-- An acknowledged slot is at or before the recovery base or is returned exactly in its suffix. -/
theorem recovery_cut_covers_kafka_ack {Value : Type} (run : Run (machine (Kafka.backend Value)))
    {db : DatabaseId} {ackTime through recoveryTime : Nat}
    (ack : AcknowledgedAt run db ackTime through) (beforeRecovery : ackTime ≤ recoveryTime)
    (page : Log.Page ((run.state recoveryTime).database db).journal.view)
    (atHead : page.through = ((run.state recoveryTime).database db).journal.view.head) :
    ∃ node epoch digest frame,
      run.action ackTime = .replica db node (.reply (.readBack epoch through digest true)) ∧
      frame.pos = through ∧ frame.stored.digest = digest ∧
      (through ≤ page.after ∨ page.records[through - page.after - 1]? = some (some frame)) := by
  obtain ⟨node, command, boot, replicas, executed, running, emittedAck⟩ := ack
  obtain ⟨positive, _, epoch, digest, frame, reply, position, digestMatches, present⟩ :=
    acknowledgement_is_durable run executed running emittedAck
  refine ⟨node, epoch, digest, frame, reply ▸ executed, position, digestMatches, ?_⟩
  by_cases covered : through ≤ page.after
  · exact Or.inl covered
  refine Or.inr ?_
  have retained := present recoveryTime beforeRecovery
  have withinHead := (List.getElem?_eq_some_iff.mp retained).1
  change through - 1 < ((run.state recoveryTime).database db).journal.view.head at withinHead
  rw [← atHead] at withinHead
  unfold Log.Page.records
  rw [List.getElem?_take, ite_eq_left (by omega), List.getElem?_drop]
  rw [show page.after + (through - page.after - 1) = through - 1 by omega]
  exact retained

def barrierPosition {Value : Type} (run : Run (machine (Kafka.backend Value))) (db : DatabaseId)
    (time : Nat) (before : List (Kafka.Produced Value)) : Nat :=
  ((run.state time).log db).raw.head + before.length + 1

/-- The published barrier uses the actual invocation and covers the run's earlier acknowledgements. -/
theorem fresh_read_covers_kafka_acks {Value : Type} (run : Run (machine (Kafka.backend Value)))
    {time : Nat} {db : DatabaseId} {before after : List (Kafka.Produced Value)} {caller : SessionId}
    {seen appliedAtRequest invocation : Nat}
    (published : run.action time =
      .log (.partition db (.append (before ++ .barrier caller seen appliedAtRequest invocation :: after)))) :
    ∃ invoked < time, Request.mk db caller (.head seen appliedAtRequest invocation) ∈
      emitted (run.state invoked) (run.action invoked) ∧
      ∀ (admission applied target : Nat) (sealedMine : Option Nat) (writer : Bool), admission ≤ invoked →
        Recovery.Readiness.readiness applied (barrierPosition run db time before) true sealedMine target writer =
          .fresh applied →
        ∀ ackTime through, ackTime < admission → AcknowledgedAt run db ackTime through → through ≤ applied := by
  obtain ⟨invoked, beforePublication, actualInvocation⟩ := Kafka.barrier_has_earlier_invocation run published
  refine ⟨invoked, beforePublication, actualInvocation, ?_⟩
  intro admission applied target sealedMine writer ordered fresh
  apply Read.Fresh.fresh_read_covers (view := ⟨invoked, barrierPosition run db time before⟩)
    ordered _ fresh
  intro ackTime through earlier ack
  obtain ⟨node, command, boot, replicas, executed, running, emittedAck⟩ := ack
  obtain ⟨positive, _, _, _, _, _, _, _, retained⟩ :=
    acknowledgement_is_durable run executed running emittedAck
  have present := (List.getElem?_eq_some_iff.mp (retained ackTime (Nat.le_refl _))).1
  have fits : through ≤ ((Kafka.rawPort run db).view ackTime).head := by
    change through - 1 < ((run.state ackTime).log db).view.history.length at present
    simp only [Kafka.Partition.view, Log.Kafka.committed, Log.Kafka.committedFrom_length] at present
    change through ≤ ((run.state ackTime).log db).raw.history.length
    omega
  exact Nat.le_of_lt (Kafka.barrier_covers_earlier_ack run published
    (Nat.le_of_lt (Nat.lt_trans earlier beforePublication)) fits)

/-- A token above a read-back Kafka barrier is evidence of regression. -/
theorem observed_barrier_detects_regressed_token {Value : Type}
    (run : Run (machine (Kafka.backend Value))) {time : Nat} {db : DatabaseId} {node : NodeId}
    {boot epoch position appliedAtRequest invocation token : Nat} {linearizable : Bool}
    {replicas : DatabaseId → Database.Replica}
    (executed : run.action time = .replica db node
      (.reply (.head epoch position appliedAtRequest linearizable invocation)))
    (running : (run.state time).nodes node = .running boot replicas) (ahead : position < token) :
    (∃ seen, ((run.state time).log db).history[position - 1]? =
      some (.barrier ⟨node, boot⟩ seen appliedAtRequest invocation)) ∧
      Recovery.Readiness.readiness token position linearizable none token false = .regressed := by
  have step := run.next time
  rw [executed] at step
  have allowed := replica_permits step running
  obtain ⟨_, linearized, _, seen, barrier, _⟩ := allowed
  exact ⟨⟨seen, barrier⟩, linearized ▸ Read.Fresh.token_above_head_detected token position ahead⟩

/-- Local writer events in the deployment after selecting one live boot. -/
structure WriterProjection {Value : Type} (run : Run (machine (Kafka.backend Value))) (db : DatabaseId) where
  node : NodeId
  boot : Nat
  atStep : Nat → Nat
  replica : Nat → Database.Replica
  delivered : Nat → Writer.Session.Event
  ordered : ∀ step, atStep step < atStep (step + 1)
  live : ∀ step, ((run.state (atStep step)).database db).replicas node = .running boot (replica step)
  afterDelivery : ∀ step, (((run.state (atStep step + 1)).database db).replicas node).map Database.Replica.writer =
    .running boot (replica (step + 1)).writer
  delivery : ∀ step, ∃ command, run.action (atStep step) = .replica db node command ∧
    command.event = some (delivered step)

private theorem replica_advances {Value : Type} {before after : Database.State Value}
    {node : NodeId} {command : Database.Command} {proposal boot : Nat} {replica : Database.Replica}
    (step : Database.Next before (.replica node command proposal) after)
    (running : before.replicas node = .running boot replica) :
    after.replicas node = .running boot (command.step replica proposal).1 := by
  cases step with
  | replica runningHere _ =>
    rw [running] at runningHere
    cases runningHere
    exact update_at _ _ _

theorem WriterProjection.transition {Value : Type} {run : Run (machine (Kafka.backend Value))}
    {db : DatabaseId} (writer : WriterProjection run db) (step : Nat) :
    (writer.replica (step + 1)).writer =
      (Writer.Session.step (writer.replica step).writer (writer.delivered step)).1 := by
  obtain ⟨command, executed, event⟩ := writer.delivery step
  have actual := (databaseRun run db (Kafka.journal_grows run db)).next (writer.atStep step)
  change Database.Next _ ((run.action (writer.atStep step)).database db
    (run.state (writer.atStep step)).nextProposal) _ at actual
  rw [executed] at actual
  simp only [Action.database, ite_true] at actual
  have advanced := replica_advances actual (writer.live step)
  change ((run.state (writer.atStep step + 1)).database db).replicas writer.node = _ at advanced
  have writerAdvanced := congrArg (fun (localState : Node Database.Replica) => localState.map Database.Replica.writer) advanced
  rw [writer.afterDelivery step] at writerAdvanced
  have agrees := (Node.running.inj writerAdvanced).2
  rw [agrees]
  unfold Database.Command.step
  rw [event]

/-- L6 gives eventual writability in the Kafka deployment under fair contention. -/
theorem writer_recovers {Value : Type} {run : Run (machine (Kafka.backend Value))} {db : DatabaseId}
    (writer : WriterProjection run db)
    (stableFrom : Nat)
    (offers : ∀ t, stableFrom ≤ t → (∀ future ≥ t, ¬ Liveness.Default.Writable (writer.replica future).writer) →
      ∃ start, t ≤ start ∧ ∃ window : Liveness.Default.ElectionWindow,
        (writer.replica start).writer = window.state ∧
          ∀ i (inWindow : i < window.events.length), writer.delivered (start + i) = window.events[i]) :
    ∀ after, ∃ time ≥ after, ∃ replica,
      ((run.state time).database db).replicas writer.node = .running writer.boot replica ∧
      Liveness.Default.Writable replica.writer := by
  have covered (step : Nat) : step ≤ writer.atStep step := by
    induction step with
    | zero => exact Nat.zero_le _
    | succ step ih => exact Nat.succ_le_of_lt (Nat.lt_of_le_of_lt ih (writer.ordered step))
  intro after
  obtain ⟨step, following, writable⟩ :=
    Liveness.Default.default_converges ⟨stableFrom, writer.transition, offers⟩ after
  exact ⟨writer.atStep step, Nat.le_trans following (covered step), writer.replica step,
    writer.live step, writable⟩

/-- An idle database with no pending requests emits no records, even as other databases keep working. -/
theorem idle_interval_has_no_publications {Value : Type} (run : Run (machine (Kafka.backend Value)))
    (db : DatabaseId) (start length : Nat)
    (settled : ∀ request ∈ (run.state start).pending, request.database ≠ db)
    (idle : ∀ i < length, ∀ request ∈ emitted (run.state (start + i)) (run.action (start + i)),
      request.database ≠ db) :
    ∀ i < length, ∀ first rest,
      run.action (start + i) ≠ .log (.partition db (.append (first :: rest))) := by
  have pending (i : Nat) (within : i ≤ length) :
      ∀ request ∈ (run.state (start + i)).pending, request.database ≠ db := by
    induction i with
    | zero => exact settled
    | succ i ih =>
      intro request present
      obtain before | justEmitted := (run.next (start + i)).pending_source present
      · exact ih (by omega) request before
      · exact idle i (by omega) request justEmitted
  intro i within first rest published
  have step := run.next (start + i)
  rw [published] at step
  have required : first.request db ∈ (Kafka.backend Value).requires (run.state (start + i)).log
      (.partition db (.append (first :: rest))) (run.state (start + i + 1)).log := by
    simp [Kafka.backend]
  exact pending i (Nat.le_of_lt within) _ (step.required_pending required) (by cases first <;> rfl)

end RTDB.System.Default
