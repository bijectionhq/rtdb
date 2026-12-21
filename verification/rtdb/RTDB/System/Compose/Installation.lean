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
    simp only [load, live] at loaded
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

/-! A quiet restart determines every intermediate state, including all
other nodes and every outstanding request. No log step is taken here. -/

open Database (Command Replica freshReplica)

def afterRestart (s : State backend) (n b : Nat) : State backend :=
  { s with nodes := update s.nodes n (.running (b + 1) (fun _ => freshReplica)) }

def followerAt (point asks : Nat) : Replica :=
  ⟨⟨.follower, 0, point⟩, none, [], asks⟩

def atCursor (s : State backend) (n b : Nat) (db : DatabaseId) (point : Nat) : State backend :=
  { s with
    nodes := update s.nodes n (.running (b + 1) (update (fun _ => freshReplica) db (followerAt point 0))) }

def afterBoot (s : State backend) (n b : Nat) (db : DatabaseId) (head : Nat) : State backend :=
  { s with
    nodes := update s.nodes n (.running (b + 1) (update (fun _ => freshReplica) db (followerAt head 1)))
    pending := s.pending ++ [⟨db, ⟨n, b + 1⟩, .head 0 head 0⟩] }

private theorem overwrite {K D : Type} [DecidableEq K] (f : K → D) (key : K) (a b : D) :
    update (update f key a) key b = update f key b := by
  funext k
  by_cases same : k = key <;> simp [same]

section
variable {s s1 s2 s3 t : State backend} {n b cut head : Nat} {db : DatabaseId}

theorem restart_iff (stopped : s.nodes n = .stopped b) :
    Next s (.restart n) t ↔ t = afterRestart s n b := by
  constructor
  · intro step
    cases step with
    | restart was => rw [stopped] at was; cases was; rfl
  · rintro rfl
    exact .restart stopped

/-- Given a running node, any ordinary command has at most one result.
Neither replay failures nor the proposal counter can be bypassed. -/
theorem command_iff {rs : DatabaseId → Replica} {cmd : Command}
    (live : s.nodes n = .running b rs) :
    Next s (.replica db n cmd) t ↔
      cmd.allows (backend.journal s.log db) (s.store.ledgers db) ⟨n, b⟩ (rs db) ∧
      ((cmd.step (rs db) s.nextProposal).2.any Request.Kind.opens = true →
        s.nextProposal ≤ maxProposal) ∧
      t = s.applyCommand db ⟨n, b⟩ rs cmd := by
  constructor
  · intro step
    cases step with
    | replica was ok bound =>
      rw [live] at was
      cases was
      exact ⟨ok, bound, rfl⟩
  · rintro ⟨ok, bound, rfl⟩
    exact .replica live ok bound

theorem checkpoint_iff :
    Next (afterRestart s n b) (.replica db n (.checkpoint cut)) t ↔
      Database.Checkpoint (backend.journal s.log db) cut ∧
      (backend.journal s.log db).view.floor ≤ cut ∧ cut ≤ (backend.journal s.log db).view.head ∧
      t = atCursor s n b db cut := by
  have live : (afterRestart s n b).nodes n = .running (b + 1) (fun _ => freshReplica) := by
    simp [afterRestart]
  rw [command_iff live]
  simp [afterRestart, Command.allows, State.applyCommand, Command.step, Command.event,
    Writer.Session.step, freshReplica, overwrite, atCursor, followerAt, and_assoc]

theorem replay_iff :
    Next (atCursor s n b db cut) (.replica db n (.replay head)) t ↔
      (backend.journal s.log db).view.floor ≤ cut ∧
      (backend.journal s.log db).replayError cut head = none ∧
      cut ≤ head ∧ head ≤ (backend.journal s.log db).view.head ∧
      t = atCursor s n b db head := by
  have live : (atCursor s n b db cut).nodes n =
      .running (b + 1) (update (fun _ => freshReplica) db (followerAt cut 0)) := by simp [atCursor]
  rw [command_iff live]
  by_cases within : cut ≤ head
  · simp [atCursor, Command.allows, State.applyCommand, Command.step, Command.event,
      Writer.Session.step, followerAt, within, Nat.max_eq_right within, overwrite, and_assoc]
  · simp [Command.allows, followerAt, within]

theorem ask_iff :
    Next (atCursor s n b db head) (.replica db n .head) t ↔ t = afterBoot s n b db head := by
  have live : (atCursor s n b db head).nodes n =
      .running (b + 1) (update (fun _ => freshReplica) db (followerAt head 0)) := by simp [atCursor]
  rw [command_iff live]
  simp [atCursor, Command.allows, State.applyCommand, Command.step, Command.event,
    followerAt, Request.Kind.opens, Request.Kind.ticket, overwrite, afterBoot]

/-- Complete characterization of the four ordinary actions. The requested
replay head may be below the journal head, and the checkpoint and replay
cursors may coincide. No information at other nodes is discarded. -/
theorem boot_iff (stopped : s.nodes n = .stopped b) :
    (Next s (.restart n) s1 ∧
      Next s1 (.replica db n (.checkpoint cut)) s2 ∧
      Next s2 (.replica db n (.replay head)) s3 ∧
      Next s3 (.replica db n .head) t) ↔
    (Database.Checkpoint (backend.journal s.log db) cut ∧
      (backend.journal s.log db).view.floor ≤ cut ∧ cut ≤ head ∧
      head ≤ (backend.journal s.log db).view.head ∧
      (backend.journal s.log db).replayError cut head = none ∧
      s1 = afterRestart s n b ∧ s2 = atCursor s n b db cut ∧
      s3 = atCursor s n b db head ∧ t = afterBoot s n b db head) := by
  constructor
  · rintro ⟨step, load, replayed, asked⟩
    obtain rfl := (restart_iff stopped).mp step
    obtain ⟨cert, floor, _, rfl⟩ := checkpoint_iff.mp load
    obtain ⟨_, clean, forward, within, rfl⟩ := replay_iff.mp replayed
    exact ⟨cert, floor, forward, within, clean, rfl, rfl, rfl, ask_iff.mp asked⟩
  · rintro ⟨cert, floor, forward, within, clean, rfl, rfl, rfl, rfl⟩
    exact ⟨(restart_iff stopped).mpr rfl,
      checkpoint_iff.mpr ⟨cert, floor, Nat.le_trans forward within, rfl⟩,
      replay_iff.mpr ⟨floor, clean, forward, within, rfl⟩, ask_iff.mpr rfl⟩

/-- Every snapshot is classified, even for an old issuer or an unrelated
database. Other nodes retain exactly the same observations. -/
theorem snapshot_afterBoot (s : State backend) (n b : Nat) (db : DatabaseId)
    (head : Nat) (snap : Snapshot A) :
    current (afterBoot s n b db head) snap =
      if snap.session.node = n then
        if b + 1 = snap.session.boot ∧ (if snap.db = db then head else 0) = snap.through ∧
            snap.through = (backend.journal s.log snap.db).view.head then some snap.image else none
      else current s snap := by
  by_cases same : snap.session.node = n
  · by_cases localDb : snap.db = db <;>
      simp [current, afterBoot, same, localDb, followerAt, freshReplica]
  · simp [current, afterBoot, same]
    rfl

theorem current_afterBoot (s : State backend) (n b : Nat) (db : DatabaseId)
    (head : Nat) (issuer : SessionId) (value : A) :
    current (afterBoot s n b db head) ⟨issuer, db, head, value⟩ =
      if issuer.node = n then
        if b + 1 = issuer.boot ∧ head = (backend.journal s.log db).view.head then some value else none
      else current s ⟨issuer, db, head, value⟩ := by
  simp [snapshot_afterBoot]

end

#print axioms replay_next
#print axioms load_next
#print axioms stale
#print axioms command_iff
#print axioms boot_iff
#print axioms snapshot_afterBoot
#print axioms current_afterBoot

end RTDB.System.Compose.Installation
