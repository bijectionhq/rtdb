import RTDB.System.Default.Deployment

set_option autoImplicit false

namespace RTDB.System.Default

open Compose

def mayUpdateWriter {Value : Type} (db : DatabaseId) (node : NodeId) : Action (Kafka.backend Value) → Prop
  | .crash target | .restart target => node = target
  | .replica target process command => db = target ∧ node = process ∧ command.event.isSome = true
  | _ => False

private theorem unrelated_step_preserves_writer {Value : Type} {db : DatabaseId} {node : NodeId}
    {before after : State (Kafka.backend Value)} {action : Action (Kafka.backend Value)}
    (step : Next before action after) (unrelated : ¬ mayUpdateWriter db node action) :
    ((after.database db).replicas node).map Database.Replica.writer =
      ((before.database db).replicas node).map Database.Replica.writer := by
  cases step with
  | idle | log _ _ | ledger _ _ _ | object _ _ => rfl
  | crash _ | restart _ => simp only [State.database, update_elsewhere _ unrelated]
  | @replica target process boot replicas command running allowed bounded =>
    by_cases same : node = process
    · subst process
      by_cases sameDb : db = target
      · subst target
        have silent : command.event = none := by
          cases event : command.event with
          | none => rfl
          | some item => exact False.elim (unrelated ⟨rfl, rfl, by rw [event]; rfl⟩)
        simp [State.database, State.applyCommand, Database.Command.step, silent, running, Node.map]
      · simp [State.database, State.applyCommand, Node.map, running, update_elsewhere _ sameDb]
    · simp only [State.database, State.applyCommand, update_elsewhere _ same]

private theorem writer_stable_between_deliveries {Value : Type} (run : Run (machine (Kafka.backend Value)))
    (db : DatabaseId) (node : NodeId) {start finish : Nat} (ordered : start ≤ finish)
    (unrelated : ∀ time, start ≤ time → time < finish → ¬ mayUpdateWriter db node (run.action time)) :
    (((run.state finish).database db).replicas node).map Database.Replica.writer =
      (((run.state start).database db).replicas node).map Database.Replica.writer := by
  induction ordered with
  | refl => rfl
  | @step time earlier ih =>
    have stable := unrelated_step_preserves_writer (node := node) (db := db) (run.next time)
      (unrelated time earlier (Nat.lt_succ_self _))
    exact stable.trans (ih fun moment lower upper => unrelated moment lower (Nat.lt_succ_of_lt upper))

/-- Sample strictly increasing writer events on one live boot.
The gaps contain no writer events for this replica or resets of its node. -/
def WriterProjection.ofSchedule {Value : Type} {run : Run (machine (Kafka.backend Value))} {db : DatabaseId}
    (node : NodeId) (boot : Nat) (atStep : Nat → Nat) (replicas : Nat → Database.Replica)
    (events : Nat → Writer.Session.Event) (ordered : ∀ step, atStep step < atStep (step + 1))
    (live : ∀ step, ((run.state (atStep step)).database db).replicas node = .running boot (replicas step))
    (delivery : ∀ step, ∃ command, run.action (atStep step) = .replica db node command ∧
      command.event = some (events step))
    (complete : ∀ step time, atStep step < time → time < atStep (step + 1) →
      ¬ mayUpdateWriter db node (run.action time)) : WriterProjection run db where
  node := node
  boot := boot
  atStep := atStep
  replica := replicas
  delivered := events
  ordered := ordered
  live := live
  delivery := delivery
  afterDelivery step := by
    have unchanged := writer_stable_between_deliveries run db node (Nat.succ_le_of_lt (ordered step))
      (fun time lower upper => complete step time lower upper)
    exact unchanged.symm.trans (congrArg (fun state => Node.map state Database.Replica.writer) (live (step + 1)))

theorem requesting_head_advances_the_ordinal_without_a_writer_event :
    let db : DatabaseId := ⟨Vector.replicate 32 0⟩
    let replica := { Database.freshReplica with nextHead := 4 }
    let after := (Database.Command.head.step replica 0).1
    after.nextHead = 5 ∧ after.writer = replica.writer ∧
      ¬ mayUpdateWriter db 1 (.replica (backend := Kafka.backend Unit) db 1 .head) := by
  refine ⟨rfl, rfl, ?_⟩
  simp [mayUpdateWriter, Database.Command.event]

end RTDB.System.Default
