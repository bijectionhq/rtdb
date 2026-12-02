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

private theorem applied_at_serve {Value : Type} {backend : Backend Value} {before after : State backend}
    {db : DatabaseId} {session : SessionId} {command : Database.Command} {replica : Database.Replica}
    {cover : Nat} (advanced : Next before (.replica db session.node command) after)
    (running : (before.database db).replicas session.node = .running session.boot replica)
    (output : .serve cover ∈ command.effects replica) :
    ∃ replica, (after.database db).replicas session.node = .running session.boot replica ∧
      replica.writer.applied = cover := by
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
        simpa [selected] using Writer.Safety.serve_after_catch_up (replicas db).writer event cover output

/-- The selected session's applied cursor equals its advertised cover after it emits serve. -/
theorem served_cover_is_applied {Value : Type} {backend : Backend Value} {run : Run (machine backend)}
    {db : DatabaseId} {session : SessionId} {time cover : Nat} (served : ServedAt run db session time cover) :
    ∃ replica, ((run.state (time + 1)).database db).replicas session.node = .running session.boot replica ∧
      replica.writer.applied = cover := by
  obtain ⟨command, replica, action, running, output⟩ := served
  have advanced := run.next time
  rw [action] at advanced
  exact applied_at_serve advanced running output

theorem replay_serves_only_after_the_checkpoint_cover :
    let replica := { Database.freshReplica with writer := ⟨.installed 2 4, 2, 3⟩ }
    .serve 4 ∉ (Database.Command.replay 3).effects replica ∧
      .serve 4 ∈ (Database.Command.replay 4).effects replica := by decide

end RTDB.System.Multi
