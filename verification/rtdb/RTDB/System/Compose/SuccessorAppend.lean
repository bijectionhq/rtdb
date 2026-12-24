import RTDB.System.Compose.Provenance

set_option autoImplicit false

namespace RTDB.System.Compose.SuccessorAppend

open Database (Replica Command)

variable {V : Type} {backend : Backend V}

def request (db : DatabaseId) (id : SessionId) (epoch basis proposal : Nat)
    (f : Core.Framed V) : Request :=
  ⟨db, id, .append epoch (basis + 1) proposal f.stored.digest⟩

def reply (epoch basis : Nat) (f : Core.Framed V) : Command :=
  .reply (.readBack epoch (basis + 1) f.stored.digest true)

/-- The same readback can be delivered before replay, but it cannot acknowledge.
A different identity still cannot acknowledge after replay. -/
theorem readback (r : Replica) (epoch cover basis : Nat) (f : Core.Framed V) {flight : List Nat}
    (phase : r.writer.phase = .writable epoch cover flight) :
    (reply epoch basis f).effects r =
      (if basis + 1 ≤ r.writer.applied then [.ack (basis + 1)] else []) ∧
    (Command.reply (.readBack epoch (basis + 1) f.stored.digest false)).effects r = [] := by
  by_cases h : basis + 1 ≤ r.writer.applied <;>
    simp [reply, Command.effects, Command.event, Database.Observation.event,
      Writer.Session.step, phase, Writer.Session.ackIfApplied, Read.Ack.mayAcknowledge, h]

/-- A single routed demand suffices even with unrelated requests left by a crash.
The proposal comes from the seated ballot, never the next allocation counter.
Nothing else is in flight when this record goes out, and nothing is after its replay. `Execution.GroupsInFlight` sends two. -/
theorem execute (s : State backend) (db : DatabaseId) (id : SessionId)
    (apps : DatabaseId → Replica) (epoch cover proposal : Nat) (f : Core.Framed V)
    (action : backend.Action) (log : backend.State)
    (running : s.nodes id.node = .running id.boot apps)
    (fresh : request db id epoch (backend.journal s.log db).view.head proposal f ∉ s.pending)
    (phase : (apps db).writer.phase = .writable epoch cover [])
    (cursor : (apps db).writer.applied = (backend.journal s.log db).view.head)
    (ballot : (apps db).ballot = some ⟨epoch, proposal⟩)
    (room : (backend.journal s.log db).view.head < 2 ^ 64 - 1)
    (step : backend.machine.next s.log action log)
    (demand : backend.requires s.log action log =
      [request db id epoch (backend.journal s.log db).view.head proposal f])
    (growth : (backend.journal log db).view.history =
      (backend.journal s.log db).view.history ++ [some f])
    (floor : (backend.journal log db).view.floor ≤ (backend.journal s.log db).view.head)
    (decoded : (backend.journal log db).replayError (backend.journal s.log db).view.head
      ((backend.journal s.log db).view.head + 1) = none)
    (observed : (backend.journal log db).observed id
      (.readBack epoch ((backend.journal s.log db).view.head + 1) f.stored.digest true)) :
    let n := (backend.journal s.log db).view.head
    let req := request db id epoch n proposal f
    let submit := Command.submit n f.stored.digest
    let sent := s.applyCommand db id apps submit
    let waiting := update apps db (submit.step (apps db) s.nextProposal).1
    let placed := { sent with log, pending := s.pending }
    let replay := Command.replay (n + 1)
    let played := placed.applyCommand db id waiting replay
    let ready := update waiting db (replay.step (waiting db) placed.nextProposal).1
    let answer := reply epoch n f
    Next s (.replica db id.node submit) sent ∧
    emitted s (.replica db id.node submit) = [req] ∧
    sent.pending = s.pending ++ [req] ∧
    Next sent (.log action) placed ∧
    answer.allows (backend.journal log db) (placed.store.ledgers db) id (waiting db) ∧
    answer.effects (waiting db) = [] ∧
    Next placed (.replica db id.node replay) played ∧
    (ready db).writer.applied = n + 1 ∧
    Next played (.replica db id.node answer) (played.applyCommand db id ready answer) ∧
    answer.effects (ready db) = [.ack (n + 1)] := by
  intro n req submit sent waiting placed replay played ready answer
  have issued : (submit.step (apps db) s.nextProposal).2 =
      [.append epoch (n + 1) proposal f.stored.digest] :=
    (Command.submit_iff _ _ _ _ _ _).mpr ⟨⟨cover, [], phase, cursor⟩, room, ballot⟩
  have pending : sent.pending = s.pending ++ [req] := by
    simp [sent, State.applyCommand, issued, req, request]
  have stepped : submit.step (apps db) s.nextProposal =
      ({ apps db with writer := { (apps db).writer with phase := .writable epoch cover [n + 1] },
                      writes := (apps db).writes ++ [(epoch, f.stored.digest)] },
        [.append epoch (n + 1) proposal f.stored.digest]) :=
    Command.submit_step (apps db) n f.stored.digest s.nextProposal epoch cover [] proposal phase cursor room ballot
  have sentReplica : waiting db =
      { apps db with writer := { (apps db).writer with phase := .writable epoch cover [n + 1] },
                     writes := (apps db).writes ++ [(epoch, f.stored.digest)] } :=
    (update_at _ _ _).trans (congrArg Prod.fst stepped)
  have recorded : (epoch, f.stored.digest) ∈ (waiting db).writes := by
    rw [sentReplica]
    exact List.mem_append_right _ List.mem_cons_self
  have live : placed.nodes id.node = .running id.boot waiting := update_at _ _ _
  have early : answer.allows (backend.journal log db) (placed.store.ledgers db) id (waiting db) :=
    ⟨recorded, observed⟩
  have atBasis : (waiting db).writer.applied = n := by
    rw [sentReplica]
    exact cursor
  have writable : (waiting db).writer.phase = .writable epoch cover [n + 1] :=
    congrArg (fun r : Replica => r.writer.phase) sentReplica
  have landed : replay.step (waiting db) placed.nextProposal =
      ({ waiting db with
          writer := { (waiting db).writer with applied := n + 1, phase := .writable epoch cover [] } }, []) :=
    Command.replay_lands (waiting db) n placed.nextProposal epoch cover writable atBasis
  have readyReplica : ready db =
      { waiting db with
          writer := { (waiting db).writer with applied := n + 1, phase := .writable epoch cover [] } } :=
    (update_at _ _ _).trans (congrArg Prod.fst landed)
  have applied : (ready db).writer.applied = n + 1 := congrArg (fun r : Replica => r.writer.applied) readyReplica
  have still : (ready db).writer.phase = .writable epoch cover [] :=
    congrArg (fun r : Replica => r.writer.phase) readyReplica
  have writes : (ready db).writes = (waiting db).writes := by
    have same := congrArg Database.Replica.writes readyReplica
    exact same
  have replayed : played.nodes id.node = .running id.boot ready := update_at _ _ _
  refine ⟨.replica running trivial ?_, ?_, pending, .log step ?_, early, ?_,
    .replica live ?_ ?_, applied, .replica replayed ?_ ?_, ?_⟩
  · rw [issued]
    intro h
    contradiction
  · simp [emitted, running, issued, req, request]
  · change Request.consume sent.pending (backend.requires s.log action log) = some s.pending
    rw [pending, demand]
    exact Request.consume_fresh _ _ fresh
  · unfold answer
    rw [(readback _ _ _ n f writable).1, atBasis]
    simp
  · change ((backend.journal log db).view.floor ≤ (waiting db).writer.applied ∧
        (backend.journal log db).replayError (waiting db).writer.applied (n + 1) = none) ∧
      (waiting db).writer.applied ≤ n + 1 ∧ n + 1 ≤ (backend.journal log db).view.head
    rw [atBasis]
    exact ⟨⟨floor, decoded⟩, Nat.le_succ _, by simp [Log.View.head, growth, n]⟩
  · rw [landed]
    intro h
    contradiction
  · exact ⟨by rw [writes]; exact recorded, observed⟩
  · simp [answer, reply, Command.step, Command.event, Database.Observation.event,
      Writer.Session.step, still, Writer.Session.ackIfApplied, Read.Ack.mayAcknowledge,
      applied, Command.logRequest]
  · unfold answer
    rw [(readback _ _ _ n f still).1, applied]
    simp

end RTDB.System.Compose.SuccessorAppend
