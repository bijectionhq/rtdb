import RTDB.System.Compose.Deployment
import RTDB.Writer.Safety

set_option autoImplicit false

namespace RTDB.System.Multi

open Compose

/-- The selected session emits a serve effect while processing a command in the deployment. -/
def ServedAt {Value : Type} {backend : Backend Value} (run : Run (machine backend))
    (db : DatabaseId) (session : SessionId) (time cover : Nat) : Prop :=
  ∃ command replica, run.action time = .replica db session.node command ∧
    ((run.state time).database db).replicas session.node = .running session.boot replica ∧
    .serve cover ∈ command.effects replica

private theorem ready_selects_writable (state : Writer.Session.State) (epoch bound cover : Nat)
    (output : .serve cover ∈ (Writer.Session.ready state epoch bound).2) :
    bound = cover ∧ (Writer.Session.ready state epoch bound).1.phase = .writable epoch cover [] := by
  by_cases caughtUp : state.applied = bound
  · simp [Writer.Session.ready_eq, caughtUp] at output
    simp [Writer.Session.ready_eq, caughtUp, output]
  · by_cases passed : state.applied > bound <;>
      simp [Writer.Session.ready_eq, caughtUp, passed] at output

private theorem serve_from_same_epoch (state : Writer.Session.State) (event : Writer.Session.Event) (cover : Nat)
    (output : .serve cover ∈ (Writer.Session.step state event).2) :
    ∃ epoch, (state.phase = .install epoch cover ∨ state.phase = .installed epoch cover) ∧
      (Writer.Session.step state event).1.phase = .writable epoch cover [] := by
  cases phase : state.phase <;> cases event <;>
    simp [Writer.Session.step, phase] at output ⊢
  all_goals repeat' first | (solve | simp_all) | split at output
  all_goals try simp_all

  all_goals
    obtain ⟨equal, writable⟩ := ready_selects_writable _ _ _ _ output
    exact ⟨_, ⟨rfl, equal⟩, writable⟩

private theorem serve_step_advances_same_boot {Value : Type} {backend : Backend Value} {before after : State backend}
    {db : DatabaseId} {session : SessionId} {command : Database.Command} {replica : Database.Replica}
    {cover : Nat} (advanced : Next before (.replica db session.node command) after)
    (running : (before.database db).replicas session.node = .running session.boot replica)
    (output : .serve cover ∈ command.effects replica) :
    ∃ ready, (after.database db).replicas session.node = .running session.boot ready ∧
      ready.writer.applied = cover ∧
      ∃ epoch, (replica.writer.phase = .install epoch cover ∨
        replica.writer.phase = .installed epoch cover) ∧ ready.writer.phase = .writable epoch cover [] := by
  cases advanced with
  | @replica _ _ boot replicas _ live _ _ =>
    have localLive : (before.database db).replicas session.node = .running boot (replicas db) := by
      simp [State.database, live, Node.map]
    have same := localLive.symm.trans running
    injection same with sameBoot sameReplica
    subst boot
    subst replica
    refine ⟨(command.step (replicas db) before.nextProposal).1, ?_, ?_⟩
    · simp [State.database, State.applyCommand, Node.map]
    · unfold Database.Command.effects at output
      unfold Database.Command.step
      cases selected : command.event with
      | none => simp [selected] at output
      | some event =>
        simp only [selected, Option.elim_some] at output
        exact ⟨by simpa [selected] using Writer.Safety.serve_after_catch_up (replicas db).writer event cover output,
          by simpa [selected] using serve_from_same_epoch (replicas db).writer event cover output⟩

/-- The selected session becomes writable at its installation epoch and advertised cover when it emits serve, with nothing in flight. -/
theorem served_cover_is_writable {Value : Type} {backend : Backend Value} {run : Run (machine backend)}
    {db : DatabaseId} {session : SessionId} {time cover : Nat} (served : ServedAt run db session time cover) :
    ∃ before after epoch, ((run.state time).database db).replicas session.node = .running session.boot before ∧
      ((run.state (time + 1)).database db).replicas session.node = .running session.boot after ∧
      (before.writer.phase = .install epoch cover ∨ before.writer.phase = .installed epoch cover) ∧
      after.writer.phase = .writable epoch cover [] ∧ after.writer.applied = cover := by
  obtain ⟨command, replica, action, running, output⟩ := served
  have advanced := run.next time
  rw [action] at advanced
  obtain ⟨ready, live, applied, epoch, installed, writable⟩ := serve_step_advances_same_boot advanced running output
  exact ⟨replica, ready, epoch, running, live, installed, writable, applied⟩

/-- The selected session's applied cursor equals its advertised cover after it emits serve. -/
theorem served_cover_is_applied {Value : Type} {backend : Backend Value} {run : Run (machine backend)}
    {db : DatabaseId} {session : SessionId} {time cover : Nat} (served : ServedAt run db session time cover) :
    ∃ replica, ((run.state (time + 1)).database db).replicas session.node = .running session.boot replica ∧
      replica.writer.applied = cover := by
  obtain ⟨_, replica, _, _, live, _, _, applied⟩ := served_cover_is_writable served
  exact ⟨replica, live, applied⟩

theorem replay_serves_only_after_the_checkpoint_cover :
    let replica := { Database.freshReplica with writer := ⟨.installed 2 4, 2, 3⟩ }
    .serve 4 ∉ (Database.Command.replay 3).effects replica ∧
      .serve 4 ∈ (Database.Command.replay 4).effects replica ∧
      ((Database.Command.replay 4).step replica 0).1.writer.phase = .writable 2 4 [] := by decide

end RTDB.System.Multi
