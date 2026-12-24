import RTDB.System.Compose.Provenance

set_option autoImplicit false

namespace RTDB.System.Multi.WriterOpening

open Compose

def installed (r : Database.Replica) (epoch cover : Nat) : Database.Replica :=
  { r with writer := { r.writer with phase := .installed epoch cover } }

def writable (r : Database.Replica) (epoch cover : Nat) : Database.Replica :=
  { r with writer := { r.writer with phase := .writable epoch cover [], applied := cover } }

def advance (before : Ledger) (epoch : Nat) : Ledger :=
  ⟨before.version + 1, { before.image with epoch := some epoch }⟩

theorem installImage (before : Ledger) (epoch : Nat) (inv : before.image.inv)
    (fresh : ∀ old, before.image.epoch = some old → old ≤ epoch) :
    Reclaim.apply before.image none (.install epoch) = .ok (advance before epoch).image := by
  refine Reclaim.apply_of_draft (op := .install epoch) (epoch := none) rfl ?_ ?_ ?_
  · have ok : ¬ ∃ old, before.image.epoch = some old ∧ epoch < old := by
      rintro ⟨old, same, lt⟩
      exact Nat.not_lt_of_ge (fresh old same) lt
    simp [Reclaim.draft, ok, advance]
  · exact inv
  · exact fun h => h

theorem installLedger (before : Ledger) (epoch : Nat) (inv : before.image.inv)
    (fresh : ∀ old, before.image.epoch = some old → old ≤ epoch) :
    Ledger.Next (some before) (.update before.version none (.install epoch))
      (some (advance before epoch)) := by
  exact .update (installImage before epoch inv fresh)

theorem atCover (r : Database.Replica) (epoch cover p : Nat)
    (phase : r.writer.phase = .install epoch cover) (caught : r.writer.applied = cover) :
    (Database.Command.installed epoch).effects r = [.serve cover] ∧
    (Database.Command.installed epoch).step r p = (writable r epoch cover, []) := by
  subst cover
  simp [Database.Command.effects, Database.Command.step, Database.Command.event,
    Writer.Session.step, Writer.Session.ready_eq, phase, writable,
    Database.Command.logRequest, List.filterMap_cons, List.filterMap_nil]

theorem catchUp (r : Database.Replica) (epoch cover p : Nat)
    (phase : r.writer.phase = .install epoch cover) (behind : r.writer.applied < cover) :
    (Database.Command.installed epoch).effects r = [.readThrough cover] ∧
    (Database.Command.installed epoch).step r p = (installed r epoch cover, []) ∧
    (Database.Command.replay cover).effects (installed r epoch cover) = [.serve cover] ∧
    (Database.Command.replay cover).step (installed r epoch cover) p =
      (writable r epoch cover, []) := by
  simp [Database.Command.effects, Database.Command.step, Database.Command.event,
    Writer.Session.step, Writer.Session.ready_eq, phase, Nat.ne_of_lt behind,
    Nat.not_lt_of_ge (Nat.le_of_lt behind), Nat.max_eq_right (Nat.le_of_lt behind),
    installed, writable, Database.Command.logRequest, List.filterMap_cons, List.filterMap_nil]

variable {V : Type} {backend : Backend V}

/-- A cold successor that has received its claim reply.
The ledger CAS, local installation and replay are three different turns.
In particular, unrelated outstanding requests survive all three. -/
theorem activate (s : State backend) (db : DatabaseId) (id : SessionId)
    (rs : DatabaseId → Database.Replica) (epoch cover : Nat) (before : Ledger)
    (running : s.nodes id.node = .running id.boot rs)
    (phase : (rs db).writer.phase = .install epoch cover)
    (behind : (rs db).writer.applied < cover)
    (stored : s.store.ledgers db = some before) (inv : before.image.inv)
    (fresh : ∀ old, before.image.epoch = some old → old ≤ epoch)
    (floor : (backend.journal s.log db).view.floor ≤ (rs db).writer.applied)
    (decoded : (backend.journal s.log db).replayError (rs db).writer.applied cover = none)
    (visible : cover ≤ (backend.journal s.log db).view.head) :
    ∃ a b c : State backend,
      Next s (.ledger db id.node (.update before.version none (.install epoch))) a ∧
      Next a (.replica db id.node (.installed epoch)) b ∧
      Next b (.replica db id.node (.replay cover)) c ∧
      (Database.Command.installed epoch).effects (rs db) = [.readThrough cover] ∧
      (Database.Command.replay cover).effects (installed (rs db) epoch cover) = [.serve cover] ∧
      c.nodes id.node = .running id.boot
        (update (update rs db (installed (rs db) epoch cover)) db (writable (rs db) epoch cover)) ∧
      c.store.ledgers db = some (advance before epoch) ∧ c.log = s.log ∧
      c.pending = s.pending ∧ c.nextProposal = s.nextProposal := by
  let op := Ledger.Action.update before.version none (.install epoch)
  have cas : Ledger.Next (s.store.ledgers db) op (some (advance before epoch)) := by
    rw [stored]
    exact installLedger before epoch inv fresh
  let a := { s with store := s.store.updateLedger db cas }
  let waiting := update rs db (installed (rs db) epoch cover)
  let b := a.applyCommand db id rs (.installed epoch)
  let c := b.applyCommand db id waiting (.replay cover)
  have current : a.store.ledgers db = some (advance before epoch) := by
    simp [a, Store.updateLedger]
  obtain ⟨read, install, serve, replay⟩ := catchUp (rs db) epoch cover s.nextProposal phase behind
  have waitingAt : waiting db = installed (rs db) epoch cover := update_at _ _ _
  have live : b.nodes id.node = .running id.boot waiting := by
    simp [b, State.applyCommand, a, install, waiting]
  have next : b.nextProposal = s.nextProposal := by
    simp [b, State.applyCommand, a, install]
  refine ⟨a, b, c, .ledger (action := op) running ⟨cover, phase⟩ cas (by trivial), ?_, ?_,
    read, serve, ?_, current, rfl, ?_, ?_⟩
  · apply Next.replica (s := a) (replicas := rs) (boot := id.boot) running
    · exact ⟨advance before epoch, current, rfl⟩
    · change ((Database.Command.installed epoch).step (rs db) s.nextProposal).2.any _ = true → _
      simp [install]
  · apply Next.replica live
    · rw [waitingAt]
      exact ⟨⟨floor, decoded⟩, Nat.le_of_lt behind, visible⟩
    · simp [next, waitingAt, replay]
  · simp [c, State.applyCommand, next, replay, waiting]
  · have unchanged : b.pending = s.pending := by simp [b, State.applyCommand, a, install]
    simp [c, State.applyCommand, next, waitingAt, replay, unchanged]
  · simp [c, State.applyCommand, next, waitingAt, replay]

/-- The restarted follower already applied the six retained members.
The session would issue an append at seven immediately after installation.
Only the schedule below puts the visible control before the application. -/
theorem claimedAtSix (s : State backend) (db : DatabaseId) (id : SessionId)
    (rs : DatabaseId → Database.Replica) (proposal : Nat) (before : Ledger)
    (running : s.nodes id.node = .running id.boot rs)
    (waiting : (rs db).writer = ⟨.claiming 2 none 6, 2, 6⟩)
    (ballot : (rs db).ballot = some ⟨2, proposal⟩)
    (observed : (backend.journal s.log db).observed id (.claimed 2 6 proposal))
    (stored : s.store.ledgers db = some before) (inv : before.image.inv)
    (fresh : ∀ old, before.image.epoch = some old → old ≤ 2) :
    ∃ a b c : State backend, ∃ ready : DatabaseId → Database.Replica,
      Next s (.replica db id.node (.reply (.claimed 2 6 proposal))) a ∧
      Next a (.ledger db id.node (.update before.version none (.install 2))) b ∧
      Next b (.replica db id.node (.installed 2)) c ∧
      (Database.Command.installed 2).effects
        (((Database.Command.reply (.claimed 2 6 proposal)).step (rs db) s.nextProposal).1) =
          [.serve 6] ∧
      c.nodes id.node = .running id.boot ready ∧
      (ready db).writer.phase = .writable 2 6 [] ∧ (ready db).writer.applied = 6 ∧
      (ready db).ballot = some ⟨2, proposal⟩ ∧
      c.store.ledgers db = some (advance before 2) ∧ c.log = s.log ∧
      c.pending = s.pending ∧ c.nextProposal = s.nextProposal ∧
      ∀ digest, ((Database.Command.submit 6 digest).step (ready db) c.nextProposal).2 =
        [.append 2 7 proposal digest] := by
  let cmd := Database.Command.reply (.claimed 2 6 proposal)
  let r := (cmd.step (rs db) s.nextProposal).1
  let apps := update rs db r
  let a := s.applyCommand db id rs cmd
  obtain ⟨accepted, phase, ticket, _⟩ := SuccessorClaim.accept (s := s) (db := db)
    (id := id) running waiting ballot (Nat.le_refl 6) observed
  have quiet : (cmd.step (rs db) s.nextProposal).2 = [] := by
    simp [cmd, Database.Command.step, Database.Command.event, Database.Observation.event,
      waiting, Writer.Session.step, Writer.Session.claimAdmission, Writer.Session.handoffOk,
      Database.Command.logRequest]
  have live : a.nodes id.node = .running id.boot apps := by
    simp [a, State.applyCommand, apps, r]
  have active : (apps db).writer = ⟨.install 2 6, 2, 6⟩ := by
    rw [show apps db = r from update_at _ _ _]
    exact phase
  have cas : Ledger.Next (a.store.ledgers db) (.update before.version none (.install 2))
      (some (advance before 2)) := by
    change Ledger.Next (s.store.ledgers db) _ _
    rw [stored]
    exact installLedger before 2 inv fresh
  let b := { a with store := a.store.updateLedger db cas }
  let c := b.applyCommand db id apps (.installed 2)
  let ready := update apps db (writable (apps db) 2 6)
  have current : b.store.ledgers db = some (advance before 2) := by simp [b, Store.updateLedger]
  obtain ⟨serve, done⟩ := atCover (apps db) 2 6 b.nextProposal
    (by rw [active]) (by rw [active])
  have same : ready db = writable (apps db) 2 6 := update_at _ _ _
  have ticket' : (ready db).ballot = some ⟨2, proposal⟩ := by
    rw [same, show apps db = r from update_at _ _ _]
    exact ticket
  have writableNow : (ready db).writer.phase = .writable 2 6 [] := by rw [same] <;> rfl
  have applied : (ready db).writer.applied = 6 := by rw [same] <;> rfl
  refine ⟨a, b, c, ready, accepted,
    .ledger (action := .update before.version none (.install 2)) live ⟨6, by rw [active]⟩ cas (by trivial),
    .replica (s := b) live ⟨_, current, rfl⟩ (by simp [done]), ?_, ?_,
    writableNow, applied, ticket', current, rfl, ?_, ?_, ?_⟩
  · rw [show apps db = r from update_at _ _ _] at serve
    exact serve
  · simp [c, State.applyCommand, done, ready]
  · have old : b.pending = s.pending := by simp [b, a, State.applyCommand, quiet]
    simp [c, State.applyCommand, done, old]
  · have old : b.nextProposal = s.nextProposal := by simp [b, a, State.applyCommand, quiet]
    simp only [c, State.applyCommand, done]
    exact old
  · intro digest
    exact (Database.Command.submit_iff _ _ _ _ _ _).mpr
      ⟨⟨6, [], writableNow, applied⟩, by decide, ticket'⟩

/-- After the backend exposes the control, replay advances the cursor
without a second serve or a new ballot. -/
theorem afterBoundary (s : State backend) (db : DatabaseId) (id : SessionId)
    (rs : DatabaseId → Database.Replica) (proposal : Nat)
    (running : s.nodes id.node = .running id.boot rs)
    (phase : (rs db).writer.phase = .writable 2 6 []) (applied : (rs db).writer.applied = 6)
    (ballot : (rs db).ballot = some ⟨2, proposal⟩)
    (floor : (backend.journal s.log db).view.floor ≤ 6)
    (decoded : (backend.journal s.log db).replayError 6 7 = none)
    (visible : 7 ≤ (backend.journal s.log db).view.head) :
    let cmd := Database.Command.replay 7
    let r := (cmd.step (rs db) s.nextProposal).1
    let t := s.applyCommand db id rs cmd
    Next s (.replica db id.node cmd) t ∧ cmd.effects (rs db) = [] ∧
    t.nodes id.node = .running id.boot (update rs db r) ∧
    t.store = s.store ∧ t.log = s.log ∧ t.pending = s.pending ∧ t.nextProposal = s.nextProposal ∧
    r.writer.phase = .writable 2 6 [] ∧ r.writer.applied = 7 ∧ r.ballot = some ⟨2, proposal⟩ ∧
    ∀ digest, ((Database.Command.submit 7 digest).step r t.nextProposal).2 =
      [.append 2 8 proposal digest] := by
  intro cmd r t
  have step : cmd.step (rs db) s.nextProposal =
      ({ rs db with writer := { (rs db).writer with applied := 7 } }, []) := by
    simp [cmd, Database.Command.step, Database.Command.event, Writer.Session.step, phase, applied]
  have p : r.writer.phase = .writable 2 6 [] := by simp [r, step, phase]
  have h : r.writer.applied = 7 := by simp [r, step]
  have q : r.ballot = some ⟨2, proposal⟩ := by simp [r, step, ballot]
  refine ⟨.replica running ?_ (by simp [step]), ?_, ?_, rfl, rfl, ?_, ?_, p, h, q, ?_⟩
  · simp only [cmd, Database.Command.allows, applied]
    exact ⟨⟨floor, decoded⟩, by decide, visible⟩
  · simp [cmd, Database.Command.effects, Database.Command.event, Writer.Session.step, phase]
  · simp [t, State.applyCommand, r]
  · simp [t, State.applyCommand, step]
  · simp [t, State.applyCommand, step]
  · intro digest
    exact (Database.Command.submit_iff _ _ _ _ _ _).mpr ⟨⟨6, [], p, h⟩, by decide, q⟩

end RTDB.System.Multi.WriterOpening
