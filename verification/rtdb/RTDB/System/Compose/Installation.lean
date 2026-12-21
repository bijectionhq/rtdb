import RTDB.System.Compose.Deployment

set_option autoImplicit false

namespace RTDB.System.Compose.Installation

variable {V A B : Type} {backend : Backend V}

/-- A local fold result belongs to one session at one physical cursor.
The deployment itself stores only the cursor. -/
structure Snapshot (A : Type) where
  session : SessionId
  db : DatabaseId
  through : Nat
  image : A

/-- Only a follower can take this path. In particular a checkpoint is
not permission to skip an inaccessible interval of the backend journal. -/
def replay (s : State backend) (id : SessionId) (db : DatabaseId) (start target : Nat) :
    Option (State backend) :=
  match s.nodes id.node with
  | .stopped _ => none
  | .running boot replicas =>
    let j := backend.journal s.log db
    let writer := (replicas db).writer
    if boot = id.boot ∧ writer.phase = .follower ∧ writer.applied = start ∧
        j.view.floor ≤ start ∧ j.replayError start target = none ∧
        start ≤ target ∧ target ≤ j.view.head then
      some (s.applyCommand db id replicas (.replay target))
    else none

theorem replay_next {s t : State backend} {id : SessionId} {db : DatabaseId} {start target : Nat}
    (moved : replay s id db start target = some t) :
    Next s (.replica db id.node (.replay target)) t := by
  unfold replay at moved
  cases live : s.nodes id.node with
  | stopped => rw [live] at moved; cases moved
  | running boot replicas =>
    simp only [live] at moved
    split at moved
    · rename_i ok
      obtain ⟨same, phase, cursor, floor, clean, forward, bound⟩ := ok
      subst boot
      cases moved
      refine Next.replica live ?_ ?_
      · exact ⟨⟨cursor.symm ▸ floor, cursor.symm ▸ clean⟩, cursor.symm ▸ forward, bound⟩
      · simp [Database.Command.step, Database.Command.event, Writer.Session.step, phase]
    · cases moved

/-- The selected opening has already been authenticated by the store reader. -/
def load (s : State backend) (id : SessionId) (db : DatabaseId) (cut : Nat)
    (opening : Option A) : Option (State backend × Snapshot A) := do
  let image ← opening
  let .running boot replicas := s.nodes id.node | none
  let view := (backend.journal s.log db).view
  if boot = id.boot ∧ replicas db = Database.freshReplica ∧ view.floor ≤ cut ∧ cut ≤ view.head then
    return (s.applyCommand db id replicas (.checkpoint cut), ⟨id, db, cut, image⟩)
  else none

theorem load_next {s t : State backend} {id : SessionId} {db : DatabaseId} {cut : Nat}
    {image : A} {snap : Snapshot A}
    (cert : Database.Checkpoint (backend.journal s.log db) cut)
    (loaded : load s id db cut (some image) = some (t, snap)) :
    Next s (.replica db id.node (.checkpoint cut)) t := by
  cases live : s.nodes id.node with
  | stopped => simp [load, live] at loaded
  | running boot replicas =>
    simp only [load, Option.bind_some, live] at loaded
    split at loaded
    · rename_i ok
      obtain ⟨same, fresh, floor, bound⟩ := ok
      subst boot
      cases loaded
      refine Next.replica live ⟨fresh, cert, floor, bound⟩ ?_
      rw [fresh]
      intro opens
      cases opens
    · cases loaded

/-- The decoder sees only the installed checkpoint and the delivered slots.
The caller supplies evidence that these are the selected journal bytes. -/
def resume (s : State backend) (base : Snapshot A) (page : Option (List (Database.Slot V)))
    (decode : A → List (Database.Slot V) → Option B) : Option (State backend × Snapshot B) := do
  let bytes ← page
  let target := (backend.journal s.log base.db).view.head
  if base.through + bytes.length = target then
    let image ← decode base.image bytes
    let t ← replay s base.session base.db base.through target
    return (t, ⟨base.session, base.db, target, image⟩)
  else none

/-- An offered inquiry samples the live replica, including its boot.
A new head invalidates even a previously complete snapshot for this inquiry. -/
def current (s : State backend) (snap : Snapshot A) : Option A :=
  match s.nodes snap.session.node with
  | .stopped _ => none
  | .running boot replicas =>
    if boot = snap.session.boot ∧ (replicas snap.db).writer.applied = snap.through ∧
        snap.through = (backend.journal s.log snap.db).view.head then some snap.image
    else none

theorem stale {s : State backend} {snap : Snapshot A} {boot : Nat}
    {replicas : DatabaseId → Database.Replica}
    (running : s.nodes snap.session.node = .running boot replicas)
    (changed : boot ≠ snap.session.boot) : current s snap = none := by
  simp [current, running, changed]

#print axioms replay_next
#print axioms load_next
#print axioms stale

end RTDB.System.Compose.Installation
