import RTDB.System.Compose.Deployment

set_option autoImplicit false

namespace RTDB.System.Multi.WriterOpening

open Compose

def installed (r : Database.Replica) (epoch cover : Nat) : Database.Replica :=
  { r with writer := { r.writer with phase := .installed epoch cover } }

def writable (r : Database.Replica) (epoch cover : Nat) : Database.Replica :=
  { r with writer := { r.writer with phase := .writable epoch cover, applied := cover } }

def advance (before : Ledger) (epoch : Nat) : Ledger :=
  ⟨before.version + 1, { before.image with epoch := some epoch }⟩

theorem installLedger (before : Ledger) (epoch : Nat) (inv : before.image.inv)
    (fresh : ∀ old, before.image.epoch = some old → old ≤ epoch) :
    Ledger.Next (some before) (.update before.version none (.install epoch))
      (some (advance before epoch)) := by
  apply Ledger.Next.update
  refine Reclaim.apply_of_draft (op := .install epoch) (epoch := none) rfl ?_ ?_ ?_
  · have ok : ¬ ∃ old, before.image.epoch = some old ∧ epoch < old := by
      rintro ⟨old, same, lt⟩
      exact Nat.not_lt_of_ge (fresh old same) lt
    simp [Reclaim.draft, ok]
  · exact inv
  · exact fun h => h

theorem atCover (r : Database.Replica) (epoch cover p : Nat)
    (phase : r.writer.phase = .install epoch cover) (caught : r.writer.applied = cover) :
    (Database.Command.installed epoch).effects r = [.serve cover] ∧
    (Database.Command.installed epoch).step r p = (writable r epoch cover, []) := by
  subst cover
  simp [Database.Command.effects, Database.Command.step, Database.Command.event,
    Writer.Session.step, Writer.Session.ready_eq, phase, writable,
    Database.Command.logRequest]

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
    installed, writable, Database.Command.logRequest]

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
  refine ⟨a, b, c, .ledger running ⟨cover, phase⟩ cas (by trivial), ?_, ?_,
    read, serve, ?_, current, rfl, ?_, ?_⟩
  · apply Next.replica (s := a) (replicas := rs) (boot := id.boot) running
    · exact ⟨advance before epoch, current, rfl⟩
    · change ((Database.Command.installed epoch).step (rs db) s.nextProposal).2.any _ = true → _
      simp [install]
  · apply Next.replica live
    · rw [waitingAt]
      exact ⟨⟨floor, decoded⟩, Nat.le_of_lt behind, visible⟩
    · simp [next, waitingAt, replay]
  · simp [c, State.applyCommand, next, waitingAt, replay]
  · have unchanged : b.pending = s.pending := by simp [b, State.applyCommand, a, install]
    simp [c, State.applyCommand, next, waitingAt, replay, unchanged]
  · simp [c, State.applyCommand, next, waitingAt, replay]

end RTDB.System.Multi.WriterOpening
