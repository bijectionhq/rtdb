import RTDB.System.Default.Deployment

set_option autoImplicit false

namespace RTDB.System.Default

open Compose

def DemandsJournal : Database.Command → Prop
  | .claim .. | .submit .. | .head => True
  | .reply .. | .installed .. | .replay .. => False

private theorem silent_command_emits_no_requests {command : Database.Command}
    (quiet : ¬ DemandsJournal command) (replica : Database.Replica) (proposal : Nat) :
    (command.step replica proposal).2 = [] := by
  cases command with
  | claim _ _ | submit _ _ | head => exact False.elim (quiet trivial)
  | reply observation =>
    cases observation <;> cases phase : replica.writer.phase <;>
      simp [Database.Command.step, Database.Command.event, Database.Observation.event,
        Writer.Session.step, phase, Database.Command.logRequest]
    all_goals
      intro effect member
      split at member <;> try (split at member)
      all_goals first
        | exact False.elim (List.not_mem_nil member)
        | have same := List.mem_singleton.mp member
          subst effect
          rfl
  | installed _ | replay _ =>
    all_goals
      cases phase : replica.writer.phase <;>
        simp [Database.Command.step, Database.Command.event, Writer.Session.step, phase,
          Database.Command.logRequest, Writer.Session.ready_eq]

    all_goals
      intro effect member
      split at member <;> try (split at member) <;> try (split at member)
      all_goals first
        | exact False.elim (List.not_mem_nil member)
        | have same := List.mem_singleton.mp member
          subst effect
          rfl

private theorem emitted_request_has_demand {Value : Type} {backend : Backend Value}
    {state : State backend} {action : Action backend} {request : Request}
    (present : request ∈ emitted state action) :
    ∃ node command, action = .replica request.database node command ∧ DemandsJournal command := by
  cases action <;> try simp [emitted] at present
  case replica db node command =>
    split at present
    next boot replicas running =>
      obtain ⟨entry, queued, rfl⟩ := List.mem_map.mp present
      refine ⟨node, command, rfl, ?_⟩
      apply Classical.byContradiction
      intro quiet
      rw [silent_command_emits_no_requests quiet (replicas db) state.nextProposal] at queued
      exact List.not_mem_nil queued
    next stopped stoppedAt => exact False.elim (List.not_mem_nil present)

/-- A database with no pending requests and no new claim, submit or head commands publishes no Kafka records. -/
theorem quiescent_interval_has_no_publications {Value : Type} (run : Run (machine (Kafka.backend Value)))
    (db : DatabaseId) (start length : Nat)
    (settled : ∀ request ∈ (run.state start).pending, request.database ≠ db)
    (quiet : ∀ i < length, ∀ node command, run.action (start + i) = .replica db node command →
      ¬ DemandsJournal command) :
    ∀ i < length, ∀ first rest,
      run.action (start + i) ≠ .log (.partition db (.append (first :: rest))) := by
  apply idle_interval_has_no_publications run db start length settled
  intro i within request sent sameDb
  obtain ⟨node, command, ran, demand⟩ := emitted_request_has_demand sent
  rw [sameDb] at ran
  exact quiet i within node command ran demand

private theorem kafka_step_keeps_quiet_history {Value : Type} {before after : Kafka.State Value}
    {action : Kafka.Action Value} (advanced : Kafka.Next before action after) (db : DatabaseId)
    (quiet : ∀ first rest, action ≠ .partition db (.append (first :: rest))) :
    (after db).history = (before db).history := by
  cases advanced with
  | idle => rfl
  | @partition target action destination step =>
    by_cases same : db = target
    · subst target
      rw [update_at]
      cases step with
      | trim => rfl
      | append records =>
        cases records with
        | nil => exact List.append_nil _
        | cons first rest => exact False.elim (quiet first rest rfl)
    · rw [update_elsewhere _ same]

/-- Quiescent work cannot advance the raw Kafka journal, even if other partitions append. -/
theorem quiescent_kafka_history_is_stable {Value : Type} (run : Run (machine (Kafka.backend Value)))
    (db : DatabaseId) (start length : Nat)
    (settled : ∀ request ∈ (run.state start).pending, request.database ≠ db)
    (quiet : ∀ i < length, ∀ node command, run.action (start + i) = .replica db node command →
      ¬ DemandsJournal command) :
    ((run.state (start + length)).log db).history = ((run.state start).log db).history := by
  induction length with
  | zero => rfl
  | succ length ih =>
    have prior := ih (fun i inside => quiet i (Nat.lt_trans inside (Nat.lt_succ_self _)))
    have noAppend := quiescent_interval_has_no_publications run db start (length + 1) settled quiet length
      (Nat.lt_succ_self _)
    have last := kafka_step_keeps_quiet_history ((logRun run).next (start + length)) db (by
      intro first rest advances
      apply noAppend first rest
      cases label : run.action (start + length) <;>
        simp [logRun, Run.project, Action.logLabel, Kafka.backend, label] at advances ⊢
      exact congrArg Action.log advances)
    exact last.trans prior

theorem finishing_replay_serves_without_a_publication :
    let replica := { Database.freshReplica with writer := ⟨.installed 1 4, 1, 3⟩ }
    let replay := Database.Command.replay 4
    replay.effects replica = [.serve 4] ∧ (replay.step replica 0).2 = [] := by
  exact ⟨rfl, rfl⟩

end RTDB.System.Default
