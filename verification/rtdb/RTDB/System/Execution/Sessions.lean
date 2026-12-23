import RTDB.System.Compose.Provenance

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

def DemandsJournal : Database.Command → Prop
  | .claim .. | .submit .. | .head => True
  | .reply .. | .installed .. | .checkpoint .. | .replay .. | .failed .. => False

private theorem silent_command_emits_no_requests {command : Database.Command}
    (quiet : ¬ DemandsJournal command) (replica : Database.Replica) (proposal : Nat) :
    (command.step replica proposal).2 = [] := by
  cases command with
  | claim _ _ | submit _ _ _ _ | head => exact False.elim (quiet trivial)
  | reply observation =>
    cases observation <;> cases phase : replica.writer.phase <;>
      simp [Database.Command.step, Database.Command.event, Database.Observation.event,
        Writer.Session.step, Writer.Session.recovered, phase, Database.Command.logRequest] <;>
      repeat' first | (solve | simp_all) | split
  | installed _ | checkpoint _ | replay _ | failed _ =>
    cases phase : replica.writer.phase <;>
      simp [Database.Command.step, Database.Command.event, Writer.Session.step, phase,
        Database.Command.logRequest, Writer.Session.ready_eq] <;>
      repeat' first | (solve | simp_all) | split

theorem emitted_request_has_demand {Value : Type} {backend : Backend Value}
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

theorem finishing_replay_serves_without_a_publication :
    let replica := { Database.freshReplica with writer := ⟨.installed 1 4, 1, 3⟩ }
    let replay := Database.Command.replay 4
    replay.effects replica = [.serve 4] ∧ (replay.step replica 0).2 = [] := by
  exact ⟨rfl, rfl⟩

end RTDB.System.Execution
