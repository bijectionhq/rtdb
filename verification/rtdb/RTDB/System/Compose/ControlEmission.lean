import RTDB.System.Compose.SuccessorAppend

set_option autoImplicit false

namespace RTDB.System.Compose.ControlEmission

open Database (Replica Command)
open SuccessorAppend (request reply)

variable {V : Type} {backend : Backend V}

/-- Transport readiness at a particular cut, with nothing in flight. The current ledger is checked
separately because local submit does not read it. This is not a Serving grant. -/
structure Ready (s : State backend) (db : DatabaseId) (id : SessionId)
    (apps : DatabaseId → Replica) (epoch cover proposal : Nat) : Prop where
  running : s.nodes id.node = .running id.boot apps
  phase : (apps db).writer.phase = .writable epoch cover []
  cursor : (apps db).writer.applied = (backend.journal s.log db).view.head
  ballot : (apps db).ballot = some ⟨epoch, proposal⟩
  active : ∃ ledger, s.store.ledgers db = some ledger ∧ Reclaim.Installed ledger.image epoch

variable {s : State backend} {db : DatabaseId} {id : SessionId}
  {apps : DatabaseId → Replica} {epoch cover proposal : Nat}

/-- No log step, future journal, or reply is needed to derive the send. -/
theorem Ready.emit (h : Ready s db id apps epoch cover proposal) (f : Core.Framed V)
    (room : (backend.journal s.log db).view.head < 2 ^ 64 - 1) :
    let n := (backend.journal s.log db).view.head
    let cmd := Command.submit n f.stored.digest
    Next s (.replica db id.node cmd) (s.applyCommand db id apps cmd) ∧
    emitted s (.replica db id.node cmd) = [request db id epoch n proposal f] := by
  intro n cmd
  have issued : (cmd.step (apps db) s.nextProposal).2 =
      [.append epoch (n + 1) proposal f.stored.digest] :=
    (Command.submit_iff _ _ _ _ _ _).mpr ⟨⟨cover, [], h.phase, h.cursor⟩, room, h.ballot⟩
  refine ⟨.replica h.running trivial ?_, ?_⟩
  · rw [issued]
    intro opens
    contradiction
  · simp [emitted, h.running, issued, request]

/-- Match the producer's reservation to this turn, including the first
position of a table group. The writer projection and grant must be current
at this turn. An earlier reservation cannot be reused at the new head. -/
theorem Ready.reserved (h : Ready s db id apps epoch cover proposal)
    {ack : Nat} (r : Multi.RootPublication.Reservation epoch ack)
    (f : Core.Framed V) (position : f.pos = r.window.position)
    (room : (backend.journal s.log db).view.head < 2 ^ 64 - 1)
    (atHead : ack = (backend.journal s.log db).view.head := by rfl) :
    let n := (backend.journal s.log db).view.head
    let cmd := Command.submit n f.stored.digest
    f.pos = n + 1 ∧ r.writer.phase = .serving ∧
    Next s (.replica db id.node cmd) (s.applyCommand db id apps cmd) ∧
    emitted s (.replica db id.node cmd) =
      [Request.mk db id (.append epoch r.window.position proposal f.stored.digest)] := by
  intro n cmd
  have slot : r.window.position = n + 1 := r.next.trans (congrArg Nat.succ atHead)
  obtain ⟨submit, issued⟩ := h.emit f room
  refine ⟨position.trans slot, Multi.Schedule.seatPhase_serving r.held.1, submit, ?_⟩
  rw [slot]
  exact issued

/-- Local Compose state may survive withdrawal unchanged. No reservation
for that withdrawn writer can justify a send, even at the same cursor. -/
theorem withdrawn {w : Multi.Schedule.W} (vacant : w.phase = .withdrawn)
    (epoch ack : Nat) :
    ¬ ∃ r : Multi.RootPublication.Reservation epoch ack, r.writer = w := by
  rintro ⟨r, rfl⟩
  have serving := Multi.Schedule.seatPhase_serving r.held.1
  rw [vacant] at serving
  contradiction

theorem Ready.origin (run : Run (machine backend)) (time : Nat)
    (h : Ready (run.state time) db id apps epoch cover proposal) (f : Core.Framed V)
    (room : (backend.journal (run.state time).log db).view.head < 2 ^ 64 - 1)
    (label : run.action time = .replica db id.node
      (.submit (backend.journal (run.state time).log db).view.head f.stored.digest)) :
    ∃ earlier < time, ∃ guard,
      Request.mk db id (.claim epoch guard proposal) ∈ emitted (run.state earlier) (run.action earlier) := by
  apply append_follows_claim run (time := time)
    (position := (backend.journal (run.state time).log db).view.head + 1) (digest := f.stored.digest)
  rw [label, (h.emit f room).2]
  exact List.mem_cons_self

/-- A single placed frame advances the applied basis by one. The covered
frontier can remain arbitrarily far behind. No claim ticket is allocated.
The operation-specific producer must justify the body before this transport. -/
theorem execute (s : State backend) (db : DatabaseId) (id : SessionId)
    (apps : DatabaseId → Replica) (epoch cover proposal : Nat) (f : Core.Framed V)
    (action : backend.Action) (log : backend.State)
    (h : Ready s db id apps epoch cover proposal)
    (position : f.pos = (backend.journal s.log db).view.head + 1)
    (fresh : request db id epoch (backend.journal s.log db).view.head proposal f ∉ s.pending)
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
    let done := played.applyCommand db id ready answer
    let finalApps := update ready db (answer.step (ready db) played.nextProposal).1
    Next s (.replica db id.node submit) sent ∧
    emitted s (.replica db id.node submit) = [req] ∧
    sent.pending = s.pending ++ [req] ∧
    Next sent (.log action) placed ∧
    answer.allows (backend.journal log db) (placed.store.ledgers db) id (waiting db) ∧
    answer.effects (waiting db) = [] ∧
    Next placed (.replica db id.node replay) played ∧
    (ready db).writer.applied = n + 1 ∧
    Next played (.replica db id.node answer) done ∧
    answer.effects (ready db) = [.ack (n + 1)] ∧
    Ready done db id finalApps epoch cover proposal ∧
    done.pending = s.pending ∧ done.store = s.store ∧ done.nextProposal = s.nextProposal ∧
    (backend.journal done.log db).view.head = n + 1 ∧ f.pos = (finalApps db).writer.applied := by
  intro n req submit sent waiting placed replay played ready answer done finalApps
  obtain ⟨send, emission, queued, append, allowed, early, play, applied, deliver, ack⟩ :=
    SuccessorAppend.execute s db id apps epoch cover proposal f action log h.running fresh
      h.phase h.cursor h.ballot room step demand growth floor decoded observed
  change (ready db).writer.applied = n + 1 at applied
  have issued : (submit.step (apps db) s.nextProposal).2 =
      [.append epoch (n + 1) proposal f.stored.digest] :=
    (Command.submit_iff _ _ _ _ _ _).mpr ⟨⟨cover, [], h.phase, h.cursor⟩, room, h.ballot⟩
  have stepped : submit.step (apps db) s.nextProposal =
      ({ apps db with writer := { (apps db).writer with phase := .writable epoch cover [n + 1] },
                      writes := (apps db).writes ++ [(epoch, f.stored.digest)] },
        [.append epoch (n + 1) proposal f.stored.digest]) :=
    Command.submit_step (apps db) n f.stored.digest s.nextProposal epoch cover [] proposal h.phase h.cursor room
      h.ballot
  have sentReplica : waiting db =
      { apps db with writer := { (apps db).writer with phase := .writable epoch cover [n + 1] },
                     writes := (apps db).writes ++ [(epoch, f.stored.digest)] } :=
    (update_at _ _ _).trans (congrArg Prod.fst stepped)
  have waitingBallot : (waiting db).ballot = some ⟨epoch, proposal⟩ :=
    (congrArg Database.Replica.ballot sentReplica).trans h.ballot
  have landed : replay.step (waiting db) placed.nextProposal =
      ({ waiting db with
          writer := { (waiting db).writer with applied := n + 1, phase := .writable epoch cover [] } }, []) :=
    Command.replay_lands (waiting db) n placed.nextProposal epoch cover
      (congrArg (fun r : Replica => r.writer.phase) sentReplica)
      ((congrArg (fun r : Replica => r.writer.applied) sentReplica).trans h.cursor)
  have readyReplica : ready db =
      { waiting db with
          writer := { (waiting db).writer with applied := n + 1, phase := .writable epoch cover [] } } :=
    (update_at _ _ _).trans (congrArg Prod.fst landed)
  have replaySeat : (ready db).writer.phase = .writable epoch cover [] ∧
      (ready db).ballot = some ⟨epoch, proposal⟩ ∧
      (replay.step (waiting db) placed.nextProposal).2 = [] :=
    ⟨congrArg (fun r : Replica => r.writer.phase) readyReplica,
      (congrArg Database.Replica.ballot readyReplica).trans waitingBallot, congrArg Prod.snd landed⟩
  have unchanged : answer.step (ready db) played.nextProposal = (ready db, []) := by
    simp [answer, reply, Command.step, Command.event, Database.Observation.event,
      Writer.Session.step, replaySeat.1, Writer.Session.ackIfApplied, Read.Ack.mayAcknowledge,
      applied, List.filterMap, Command.logRequest]
  have same : finalApps = ready := by simp [finalApps, unchanged]
  have head : (backend.journal done.log db).view.head = n + 1 := by
    change (backend.journal log db).view.head = n + 1
    simp [Log.View.head, growth, n]
  refine ⟨send, emission, queued, append, allowed, early, play, applied, deliver, ack,
    ⟨update_at _ _ _, ?_, ?_, ?_, h.active⟩, ?_, rfl, ?_, head, ?_⟩
  · rw [same, replaySeat.1]
  · rw [same, applied, head]
  · rw [same, replaySeat.2.1]
  · have quiet : done.pending = played.pending := by simp [done, State.applyCommand, unchanged]
    rw [quiet]
    change played.pending = placed.pending
    simp [played, State.applyCommand, replaySeat.2.2]
  · have quiet : done.nextProposal = played.nextProposal := by simp [done, State.applyCommand, unchanged]
    have kept : played.nextProposal = placed.nextProposal := by
      simp [played, State.applyCommand, replaySeat.2.2]
    rw [quiet, kept]
    change sent.nextProposal = _
    simp [sent, State.applyCommand, issued, Request.Kind.opens, Request.Kind.ticket]
  · rw [same, applied]
    exact position

/-- An outstanding claim, installation or replay cannot send even with
an old digest in writes and a ticket still attached to this boot. -/
theorem unsettled (running : s.nodes id.node = .running id.boot apps)
    (waiting : ∀ e c flight, (apps db).writer.phase ≠ .writable e c flight)
    (basis : Nat) (digest : Core.Digest) (rest : List Core.Digest) (burst : Writer.Session.Burst) :
    emitted s (.replica db id.node (.submit basis digest rest burst)) = [] := by
  simp [emitted, running,
    Command.unsettled_submit (apps db) basis digest s.nextProposal (rest := rest) (burst := burst) waiting]

/-- Changing only the ledger leaves the local request identical. Rechecking
the current epoch excludes that request from the installed path. -/
theorem stale (h : Ready s db id apps epoch cover proposal)
    (store : Store) (ledger : Ledger) (current : store.ledgers db = some ledger)
    (replaced : ledger.image.epoch ≠ some epoch) (f : Core.Framed V)
    (room : (backend.journal s.log db).view.head < 2 ^ 64 - 1) :
    let t := { s with store }
    let n := (backend.journal s.log db).view.head
    emitted t (.replica db id.node (.submit n f.stored.digest)) =
      [request db id epoch n proposal f] ∧
    ¬ Ready t db id apps epoch cover proposal := by
  intro t n
  refine ⟨(h.emit f room).2, ?_⟩
  intro live
  obtain ⟨actual, stored, installed⟩ := live.active
  have same : ledger = actual := Option.some.inj (current.symm.trans stored)
  subst actual
  exact replaced installed

/-- The command and readback erase the body. The backend history equation
in execute distinguishes two such candidates without digest injectivity. -/
theorem wrong_body (db : DatabaseId) (id : SessionId) (epoch basis proposal : Nat)
    (f g : Core.Framed V) (same : f.stored.digest = g.stored.digest)
    (different : f.stored.entry ≠ g.stored.entry)
    (prior after : List (Database.Slot V)) (placed : after = prior ++ [some f]) :
    request db id epoch basis proposal f = request db id epoch basis proposal g ∧
    reply epoch basis f = reply epoch basis g ∧
    after ≠ prior ++ [some g] := by
  refine ⟨by simp [request, same], by simp [reply, same], ?_⟩
  intro other
  have equal : [some f] = [some g] := List.append_cancel_left (placed.symm.trans other)
  have frames : f = g := by simpa using equal
  exact different (congrArg (fun frame => frame.stored.entry) frames)

end RTDB.System.Compose.ControlEmission
