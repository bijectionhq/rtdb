import RTDB.System.Compose.Kafka
import RTDB.System.Compose.Provenance

set_option autoImplicit false

namespace RTDB.System.Compose

private def first : Request := ⟨⟨Vector.replicate 32 7⟩, ⟨1, 2⟩, .claim 4 .none 8⟩
private def second : Request := ⟨⟨Vector.replicate 32 9⟩, ⟨1, 2⟩, .claim 4 .none 9⟩

example : Request.consume [first] [first, first] = none := rfl

example : Request.consume [first, second] [second, first] = some [] := rfl

example (boot : Nat) (replica : Database.Replica) :
    (Node.crash (.running boot replica)).bind (Node.restart Database.freshReplica) =
      some (.running (boot + 1) Database.freshReplica) := rfl

example :
    ((Database.Command.claim .none none).step Database.freshReplica 8).2 = [.claim 1 .none 8] := rfl

example :
    let first := Database.Command.head.step Database.freshReplica 0
    let second := Database.Command.head.step first.1 0
    first.2 = [.head 0 0 0] ∧ second.2 = [.head 0 0 1] := ⟨rfl, rfl⟩

example (before : Ledger) (epoch : Nat) :
    Ledger.Next (some before) (.update (before.version + 1) none (.install epoch)) (some before) :=
  .lostCAS (by simp)

example (caller : SessionId) :
    let records : List (Kafka.Produced Unit) := [.barrier caller 0 0 0, .barrier caller 9 1 1]
    let partition : Kafka.Partition Unit := ⟨records, 0, Nat.zero_le _⟩
    partition.view.history = [none, none] ∧ partition.view.head = 2 := ⟨rfl, rfl⟩

example (caller : SessionId) (frame : Core.Framed Unit) :
    let records := [Kafka.Produced.barrier caller 0 0 0, .claim caller 1 .none 0 frame]
    let partition : Kafka.Partition Unit := ⟨records, 0, Nat.zero_le _⟩
    partition.view.history = [none, some { frame with pos := 2 }] := rfl

example (caller : SessionId) (frame : Core.Framed Unit) :
    let records := [Kafka.Produced.claim caller 2 .none 0 frame, .barrier caller 0 0 0]
    let partition : Kafka.Partition Unit := ⟨records, 0, Nat.zero_le _⟩
    partition.observed caller (.head 2 2 0 true 0) := ⟨rfl, by decide, 0, rfl, rfl⟩

end RTDB.System.Compose
