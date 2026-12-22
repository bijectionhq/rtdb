import Logkeeper.PhysicalRetirement
import RTDB.Reclaim.Log
import RTDB.System.Compose.AppliedAdvance
import RTDB.System.Compose.Reacquisition

set_option autoImplicit false

/-!
One system state. It is the deployment on its own served keeper
(`Reacquisition.backend`), and the other two models are projections of it.
The keeper is `s.log.keeper`, a `Logkeeper.Ideal` state. The reader graph is
the image of the ledger stored for the database, a `Reclaim.State`.

The deployment's `Next` relates neither to the other. A keeper move may erase
a segment or raise a member's trim base whatever the stored graph says, and
the ledger has no operation that installs a trim floor. `Step` adds only the
missing order: the native trim commits its floor in the stored graph
(`Ledger.AppliedTrim`), and a row may be forgotten only at or below that floor.

A graph on which the trim is safe does not suffice. Until the floor is
installed, a later reader may still retain a row above the old floor
(`Lawful.late` fails for it). At or below the installed floor no reader is
live, and none can become live.

The guard restricts the model. Production does not supply it: segment deletion
there consults no reader census and no trim floor, and a reader below the cut
is refused and restarts from the published image. So `Step` is not a
refinement of production, and `Lawful` is a law of the reader graph only.

`Forgotten` counts a row as soon as one member trimmed it, although another
member may still serve it. A member that lost its disk is a fault, not a
decision to forget, so `gone` is not part of it. No theorem here states that a
forgotten or lost row is covered by an image. That licence is separate.
-/

namespace RTDB.System.Compose

variable {V : Type} {backend : Backend V}

/-! ## The acting process -/

/-- The process `id` is running and writable at `epoch`, and the stored graph
has that epoch installed. -/
structure Acts (s : State backend) (db : DatabaseId) (id : SessionId) (epoch : Nat) : Prop where
  running : ∃ apps cover, s.nodes id.node = .running id.boot apps ∧
    (apps db).writer.phase = .writable epoch cover
  installed : ∃ l, s.store.ledgers db = some l ∧ l.image.epoch = some epoch

/-- Every deployment step leaves a ledger alone or is that ledger's own step. -/
theorem Next.ledger_step {s t : State backend} {a : Action backend} (next : Next s a t)
    (key : DatabaseId) :
    t.store.ledgers key = s.store.ledgers key ∨
      ∃ node act, a = .ledger key node act ∧
        Ledger.Next (s.store.ledgers key) act (t.store.ledgers key) := by
  cases next with
  | idle => exact .inl rfl
  | log _ _ => exact .inl rfl
  | crash _ => exact .inl rfl
  | restart _ => exact .inl rfl
  | replica _ _ _ => exact .inl (by first | rfl | simp [State.applyCommand])
  | @ledger _ target node boot replicas action ledger running allowed applied ready =>
    by_cases same : key = target
    · subst key
      refine .inr ⟨node, action, rfl, ?_⟩
      show Ledger.Next (s.store.ledgers target) action
        (update s.store.ledgers target ledger target)
      rw [update_at]
      exact applied
    · exact .inl (update_elsewhere _ same _)
  | object _ stored => exact .inl (congrFun stored.ledgers_unchanged key)

/-- A writer-only operation that takes effect presented the installed epoch. -/
theorem Ledger.Next.fenced {before after : Option Ledger} {expected : Nat} {epoch : Option Nat}
    {op : Reclaim.Op} (step : Ledger.Next before (.update expected epoch op) after)
    (bound : op.writerOnly = true) (effect : after ≠ before) :
    ∃ l e, before = some l ∧ epoch = some e ∧ l.image.epoch = some e := by
  cases epoch with
  | none =>
    cases step with
    | update applied =>
      have free := (Reclaim.apply_step_fn_sound.mp applied).1
      simp [Reclaim.Op.fenced, bound] at free
    | lostCAS _ => exact (effect rfl).elim
    | refused _ => exact (effect rfl).elim
  | some e =>
    cases step with
    | update applied =>
      have free := (Reclaim.apply_step_fn_sound.mp applied).1
      refine ⟨_, e, rfl, rfl, ?_⟩
      symm
      simpa [Reclaim.Op.fenced, bound] using free
    | lostCAS _ => exact (effect rfl).elim
    | refused _ => exact (effect rfl).elim

/-- Whoever registers a root, a grant or a clip acts as the installed writer.
The node of the action and its current boot name the process. -/
theorem Next.registers {s t : State backend} {db : DatabaseId} {node expected : Nat}
    {epoch : Option Nat} {op : Reclaim.Op}
    (next : Next s (.ledger db node (.update expected epoch op)) t)
    (bound : op.writerOnly = true) (effect : t.store.ledgers db ≠ s.store.ledgers db) :
    ∃ boot e, epoch = some e ∧ Acts s db ⟨node, boot⟩ e := by
  cases next with
  | @ledger _ _ _ boot replicas _ ledger running allowed applied ready =>
    have permit : ∃ e cover, (replicas db).writer.phase = .writable e cover ∧ epoch = some e := by
      cases op <;> first
        | exact allowed bound
        | simp [Reclaim.Op.writerOnly] at bound
    obtain ⟨e, cover, phase, presented⟩ := permit
    have changed : ledger ≠ s.store.ledgers db := fun same => effect (by
      show update s.store.ledgers db ledger db = s.store.ledgers db
      rw [update_at]
      exact same)
    obtain ⟨l, e', stored, presented', installed⟩ := applied.fenced bound changed
    have same : e' = e := Option.some.inj (presented'.symm.trans presented)
    rw [same] at installed
    exact ⟨boot, e, presented, ⟨⟨replicas, cover, running, phase⟩, ⟨l, stored, installed⟩⟩⟩

/-- A crash and a restart each advance this count, so equal counts name one
uninterrupted process. -/
def Node.tick {L : Type} : Node L → Nat
  | .running boot _ => 2 * boot
  | .stopped boot => 2 * boot + 1

theorem Next.tick {s t : State backend} {a : Action backend} (next : Next s a t) (n : NodeId) :
    (s.nodes n).tick ≤ (t.nodes n).tick := by
  cases next with
  | idle => exact Nat.le_refl _
  | log _ _ => exact Nat.le_refl _
  | @crash _ node boot replicas running =>
    show (s.nodes n).tick ≤ (update s.nodes node (.stopped boot) n).tick
    by_cases same : n = node
    · rw [same, update_at, running]
      exact Nat.le_succ _
    · exact Nat.le_of_eq (congrArg Node.tick (update_elsewhere _ same _)).symm
  | @restart _ node boot stopped =>
    show (s.nodes n).tick ≤
      (update s.nodes node (.running (boot + 1) (fun _ => Database.freshReplica)) n).tick
    by_cases same : n = node
    · rw [same, update_at, stopped]
      show 2 * boot + 1 ≤ 2 * (boot + 1)
      omega
    · exact Nat.le_of_eq (congrArg Node.tick (update_elsewhere _ same _)).symm
  | @replica _ db node boot replicas command running _ _ =>
    by_cases same : n = node
    · rw [same, running]
      simp [State.applyCommand, Node.tick]
    · simp [State.applyCommand, update_elsewhere _ same]
  | ledger _ _ _ _ => exact Nat.le_refl _
  | object _ _ => exact Nat.le_refl _

/-- The count only grows, so a node that runs one boot at both ends of an
interval ran that boot inside it. -/
theorem Node.uninterrupted {L : Type} {a b c : Node L} {boot : Nat} {before after : L}
    (low : a.tick ≤ b.tick) (high : b.tick ≤ c.tick) (start : a = .running boot before)
    (finish : c = .running boot after) : ∃ apps, b = .running boot apps := by
  subst start
  subst finish
  cases b with
  | running other apps =>
    simp only [Node.tick] at low high
    have same : other = boot := by omega
    exact ⟨apps, by rw [same]⟩
  | stopped other =>
    simp only [Node.tick] at low high
    exfalso
    omega

theorem Run.tick (run : Run (machine backend)) (n : NodeId) {i j : Nat} (later : i ≤ j) :
    ((run.state i).nodes n).tick ≤ ((run.state j).nodes n).tick := by
  induction later with
  | refl => exact Nat.le_refl _
  | @step k _ ih => exact Nat.le_trans ih (Next.tick (run.next k) n)

/-- One process in any run of the deployment. An uploader and a registrar with
the same node and boot are one process, with no crash between the two acts. -/
theorem Run.one_process (run : Run (machine backend)) {n : NodeId} {boot i j k : Nat}
    {before after : DatabaseId → Database.Replica} (first : i ≤ j) (rest : j ≤ k)
    (start : (run.state i).nodes n = .running boot before)
    (finish : (run.state k).nodes n = .running boot after) :
    ∃ apps, (run.state j).nodes n = .running boot apps :=
  Node.uninterrupted (run.tick n first) (run.tick n rest) start finish

/-! ## The missing ledger transition -/

namespace Ledger

/-- Only the version and the trim floor change. -/
def atFloor (before : Ledger) (cut : Nat) : Ledger :=
  ⟨before.version + 1, { before.image with floor := cut }⟩

/-- A native `trimReplica` of the acting writer, persisted in the ledger the
deployment stores. `safe` is the graph's own judgment at this very commit. -/
structure AppliedTrim (s : State backend) (db : DatabaseId) (id : SessionId)
    (before : Ledger) (native : Reclaim.Native.Ledger) (cas : Reclaim.Native.CAS) (cut : Nat)
    (t : State backend) : Prop where
  stored : s.store.ledgers db = some before
  writer : ∃ epoch, cas.epoch = some epoch ∧ Acts s db id epoch
  expected : cas.expected = before.version
  consecutive : cas.replacement = before.version + 1
  edit : cas.edit = .trimReplica cut
  revision : native.revision = before.version
  installed : native.epoch = before.image.epoch
  frontier : native.head = before.image.head
  floor : native.replicaFloor = before.image.floor
  monotone : before.image.floor ≤ cut
  commit : native.commit cas = .ok { native with revision := cas.replacement, replicaFloor := cut }
  safe : Reclaim.TrimSafe before.image cut
  result : t = place s (before.atFloor cut)

theorem AppliedTrim.persisted {s t : State backend} {db : DatabaseId} {id : SessionId}
    {before : Ledger} {native : Reclaim.Native.Ledger} {cas : Reclaim.Native.CAS} {cut : Nat}
    (step : AppliedTrim s db id before native cas cut t) :
    t.store.ledgers db = some (before.atFloor cut) := by
  have key := s.store.ledgerKeys db before step.stored
  rw [step.result]
  change update s.store.ledgers before.image.database (some (before.atFloor cut)) db = _
  rw [key, update_at]

/-- An acting writer can raise the floor to any applied cut that no live root
reaches. The native commit is computed here, not supplied. -/
theorem AppliedTrim.raise {s : State backend} {db : DatabaseId} {id : SessionId} {epoch : Nat}
    {before : Ledger} {cut : Nat} (stored : s.store.ledgers db = some before)
    (acts : Acts s db id epoch) (grows : before.image.floor ≤ cut)
    (applied : cut ≤ before.image.head) (safe : Reclaim.TrimSafe before.image cut) :
    ∃ native cas, AppliedTrim s db id before native cas cut (place s (before.atFloor cut)) := by
  obtain ⟨l, found, installed⟩ := acts.installed
  have same : l = before := Option.some.inj (found.symm.trans stored)
  rw [same] at installed
  refine ⟨{ revision := before.version, epoch := some epoch, head := before.image.head,
      replicaFloor := before.image.floor },
    ⟨0, before.version, before.version + 1, some epoch, before.image.head, .trimReplica cut⟩,
    { stored, writer := ⟨epoch, rfl, acts⟩, expected := rfl, consecutive := rfl, edit := rfl,
      revision := rfl, installed := installed.symm, frontier := rfl, floor := rfl,
      monotone := grows, commit := ?_, safe, result := rfl }⟩
  simp [Reclaim.Native.Ledger.commit, Reclaim.Native.guard, grows, applied, Bind.bind,
    Except.bind, Pure.pure, Except.pure]

end Ledger

namespace SystemState

open _root_.Logkeeper.Ideal (Steps Genesis SealRec Agree history upd)
open _root_.Logkeeper.Composition.Published (eraseSegment)
open Reacquisition (Served)

/-! ## The reader graph's projection -/

/-- No operation of the graph moves its trim floor. -/
theorem apply_floor {before after : Reclaim.State} {epoch : Option Nat} {op : Reclaim.Op}
    (applied : Reclaim.apply before epoch op = .ok after) : after.floor = before.floor := by
  have drafted := (Reclaim.apply_sound applied).2.2
  cases op <;> simp only [Reclaim.draft] at drafted
  all_goals repeat' first | contradiction | split at drafted
  all_goals cases drafted <;> rfl

/-- A retain that is accepted starts above the installed floor. -/
theorem retain_above {before after : Reclaim.State} {epoch : Option Nat} {owner : Reclaim.Owner}
    {id : Reclaim.RootId} {target : Reclaim.Target} {first : Nat}
    (applied : Reclaim.apply before epoch (.retain owner id target) = .ok after)
    (suffix : target.suffix = some first) : before.floor < first := by
  have drafted := (Reclaim.apply_sound applied).2.2
  simp only [Reclaim.draft] at drafted
  split at drafted
  · contradiction
  · split at drafted
    · contradiction
    · split at drafted
      · contradiction
      · rename_i accepted
        have valid : target.valid before := Classical.byContradiction accepted
        exact valid.1 first suffix

/-- A retain that is accepted leaves its root live, at the same head. -/
theorem retain_live {before after : Reclaim.State} {epoch : Option Nat} {owner : Reclaim.Owner}
    {id : Reclaim.RootId} {target : Reclaim.Target}
    (applied : Reclaim.apply before epoch (.retain owner id target) = .ok after) :
    after.live id ⟨owner, target⟩ ∧ after.head = before.head := by
  have drafted := (Reclaim.apply_sound applied).2.2
  simp only [Reclaim.draft] at drafted
  split at drafted
  · contradiction
  · rename_i active
    split at drafted
    · contradiction
    · rename_i unused
      split at drafted
      · contradiction
      · split at drafted
        · contradiction
        · cases drafted
          exact ⟨⟨Reclaim.put_here _ _ _, active,
            Classical.byContradiction fun used => unused (Or.inr used)⟩, rfl⟩

/-- What one system step may do to the reader graph. -/
inductive Reads (before : Reclaim.State) : Reclaim.State → Prop
  | same : Reads before before
  | op {epoch : Option Nat} {op : Reclaim.Op} {after : Reclaim.State} :
      Reclaim.apply before epoch op = .ok after → Reads before after
  | head {cut : Nat} : before.head ≤ cut → ({ before with head := cut } : Reclaim.State).inv →
      Reads before { before with head := cut }
  | floor {cut : Nat} : before.floor ≤ cut → Reclaim.TrimSafe before cut →
      Reads before { before with floor := cut }

theorem Reads.keeps {before after : Reclaim.State} (reads : Reads before after)
    (valid : before.inv) : after.inv ∧ before.floor ≤ after.floor := by
  cases reads with
  | same => exact ⟨valid, Nat.le_refl _⟩
  | op applied =>
    exact ⟨(Reclaim.apply_sound applied).1, Nat.le_of_eq (apply_floor applied).symm⟩
  | head _ valid' => exact ⟨valid', Nat.le_refl _⟩
  | floor grows safe =>
    exact ⟨⟨valid.1, fun p pos within => safe p pos within, valid.2.2⟩, grows⟩

/-! ## The state and its steps -/

variable {W X D : Type} [DecidableEq W] {H : D → Database.Slot V → D} {d0 : D}
  {db : DatabaseId} {recovery : Nat}

/-- The deployment on its own served keeper. No field is added. -/
abbrev State (W X : Type) [DecidableEq W] (H : D → Database.Slot V → D) (d0 : D)
    (db : DatabaseId) (recovery : Nat) :=
  RTDB.System.Compose.State (Reacquisition.backend W X H d0 db recovery)

/-- Row `p` was given up by decision: it lies below the served floor, or in a
segment whose key was destroyed, or below the trim base of one of the members
of its own segment. -/
def Forgotten (x : Served V W X) (p : Nat) : Prop :=
  p ≤ x.floor ∨ ∃ S g, x.keeper.gen S = some g ∧ g.base ≤ p ∧
    ((x.keeper.erased S = true ∧ ∃ sr, x.keeper.sealed S = some sr ∧ p ≤ sr.E) ∨
      ∃ k ∈ g.members, p < x.keeper.trimBase k S)

/-- The two owners agree on what is forgotten: every such row is at or below
the floor installed in the stored graph. It is an invariant of the model
(`fresh` starts it, `Step.lawful` keeps it), not a check production makes. -/
structure Lawful (s : State W X H d0 db recovery) (l : Ledger) : Prop where
  stored : s.store.ledgers db = some l
  valid : l.image.inv
  covered : ∀ p, Forgotten s.log p → p ≤ l.image.floor

/-- The invariant at a start. A keeper that serves from zero, has destroyed no
key and trimmed no member has forgotten nothing. -/
theorem Lawful.fresh {s : State W X H d0 db recovery} {l : Ledger}
    (stored : s.store.ledgers db = some l) (valid : l.image.inv) (floor : s.log.floor = 0)
    (keys : ∀ S, s.log.keeper.erased S = false)
    (whole : ∀ S g, s.log.keeper.gen S = some g → ∀ k ∈ g.members,
      s.log.keeper.trimBase k S ≤ g.base) : Lawful s l where
  stored := stored
  valid := valid
  covered := by
    intro p gone
    rcases gone with low | ⟨S, g, gen, base, ⟨destroyed, _⟩ | ⟨k, member, trimmed⟩⟩
    · rw [floor] at low
      exact Nat.le_trans low (Nat.zero_le _)
    · rw [keys S] at destroyed
      cases destroyed
    · exact (Nat.not_lt_of_le (Nat.le_trans (whole S g gen k member) base) trimmed).elim

/-- One system step. The guard of `deploy` reads the ledger before the step.
No step lowers that floor (`Step.lawful`). -/
inductive Step : State W X H d0 db recovery → State W X H d0 db recovery → Prop
  /-- Any deployment step that forgets nothing above the installed floor. -/
  | deploy {s t : State W X H d0 db recovery}
      {a : Action (Reacquisition.backend W X H d0 db recovery)} (next : Next s a t)
      (kept : ∀ p, Forgotten t.log p → Forgotten s.log p ∨
        ∃ l, s.store.ledgers db = some l ∧ p ≤ l.image.floor) : Step s t
  /-- The writer's native head advance. -/
  | head {s t : State W X H d0 db recovery} {id : SessionId} {before : Ledger}
      {native : Reclaim.Native.Ledger} {cas : Reclaim.Native.CAS}
      (applied : Ledger.AppliedAdvance s db id before native cas t) : Step s t
  /-- The writer's native trim. -/
  | floor {s t : State W X H d0 db recovery} {id : SessionId} {before : Ledger}
      {native : Reclaim.Native.Ledger} {cas : Reclaim.Native.CAS} {cut : Nat}
      (applied : Ledger.AppliedTrim s db id before native cas cut t) : Step s t

inductive Runs (s : State W X H d0 db recovery) : State W X H d0 db recovery → Prop
  | refl : Runs s s
  | tail {t u : State W X H d0 db recovery} : Runs s t → Step t u → Runs s u

variable {s t u : State W X H d0 db recovery} {l : Ledger}

/-! ## Projection laws -/

/-- The deployment projection: a step of `Next`, or a ledger turn that leaves
the log, the processes, the requests and the objects as they were. -/
theorem Step.deployment (step : Step s t) :
    (∃ a, Next s a t) ∨
      (t.log = s.log ∧ t.nodes = s.nodes ∧ t.pending = s.pending ∧
        t.nextProposal = s.nextProposal ∧ t.store.objects = s.store.objects) := by
  cases step with
  | deploy next _ => exact .inl ⟨_, next⟩
  | head applied =>
    right
    rw [applied.result]
    exact ⟨rfl, rfl, rfl, rfl, rfl⟩
  | floor applied =>
    right
    rw [applied.result]
    exact ⟨rfl, rfl, rfl, rfl, rfl⟩

theorem moves_steps {a b : Served V W X} {m : Reacquisition.Move}
    (move : Reacquisition.Moves H d0 db a m b) : Steps H d0 a.keeper b.keeper := by
  cases move with
  | keeper steps _ _ _ _ _ _ => exact steps
  | sample => exact Steps.refl
  | answer steps _ _ _ _ _ _ _ _ => exact steps

/-- The keeper projection: every `Logkeeper.Ideal` result about `Steps`
applies to a run of the system. -/
theorem Step.keeper (step : Step s t) : Steps H d0 s.log.keeper t.log.keeper := by
  rcases step.deployment with ⟨a, next⟩ | ⟨same, _⟩
  · have move : Reacquisition.Moves H d0 db s.log a.logLabel t.log := next.log_project
    exact moves_steps move
  · rw [same]
    exact Steps.refl

/-- The reader projection: every `RTDB.Reclaim` result about `apply` applies
to the stored graph, whose head and floor move only by the writer's commits. -/
theorem Step.readers (step : Step s t) (stored : s.store.ledgers db = some l) :
    ∃ l', t.store.ledgers db = some l' ∧ Reads l.image l'.image := by
  cases step with
  | deploy next _ =>
    rcases next.ledger_step db with same | ⟨_, act, _, turn⟩
    · exact ⟨l, same.trans stored, .same⟩
    · rw [stored] at turn
      generalize t.store.ledgers db = out at turn ⊢
      cases turn with
      | update applied => exact ⟨_, rfl, .op applied⟩
      | lostCAS _ => exact ⟨l, rfl, .same⟩
      | refused _ => exact ⟨l, rfl, .same⟩
  | @head _ _ _ before _ cas applied =>
    have same : before = l := Option.some.inj (applied.stored.symm.trans stored)
    subst same
    exact ⟨_, applied.persisted, Reads.head (cut := cas.head) applied.monotone applied.valid⟩
  | @floor _ _ _ before _ _ cut applied =>
    have same : before = l := Option.some.inj (applied.stored.symm.trans stored)
    subst same
    exact ⟨_, applied.persisted, Reads.floor (cut := cut) applied.monotone applied.safe⟩

theorem Step.forgets (step : Step s t) {p : Nat} (gone : Forgotten t.log p) :
    Forgotten s.log p ∨ ∃ l, s.store.ledgers db = some l ∧ p ≤ l.image.floor := by
  cases step with
  | deploy _ kept => exact kept p gone
  | head applied =>
    have same : t.log = s.log := congrArg RTDB.System.Compose.State.log applied.result
    rw [same] at gone
    exact .inl gone
  | floor applied =>
    have same : t.log = s.log := congrArg RTDB.System.Compose.State.log applied.result
    rw [same] at gone
    exact .inl gone

theorem Step.lawful (step : Step s t) (law : Lawful s l) :
    ∃ l', Lawful t l' ∧ Reads l.image l'.image := by
  obtain ⟨l', stored, reads⟩ := step.readers law.stored
  obtain ⟨valid, grows⟩ := reads.keeps law.valid
  refine ⟨l', ⟨stored, valid, fun p gone => ?_⟩, reads⟩
  rcases step.forgets gone with old | ⟨k, found, within⟩
  · exact Nat.le_trans (law.covered p old) grows
  · have same : k = l := Option.some.inj (found.symm.trans law.stored)
    rw [same] at within
    exact Nat.le_trans within grows

theorem Runs.keeper (run : Runs s t) : Steps H d0 s.log.keeper t.log.keeper := by
  induction run with
  | refl => exact Steps.refl
  | tail _ step ih => exact ih.trans step.keeper

theorem Runs.lawful (run : Runs s t) (law : Lawful s l) :
    ∃ l', Lawful t l' ∧ l.image.floor ≤ l'.image.floor := by
  induction run with
  | refl => exact ⟨l, law, Nat.le_refl _⟩
  | tail _ step ih =>
    obtain ⟨m, held, low⟩ := ih
    obtain ⟨l', next, reads⟩ := step.lawful held
    exact ⟨l', next, Nat.le_trans low (reads.keeps held.valid).2⟩

/-! ## Readers and forgotten rows -/

/-- No live root needs a forgotten row. -/
theorem Lawful.unread (law : Lawful s l) {p : Nat} (gone : Forgotten s.log p) (pos : 0 < p) :
    ¬ l.image.reach (.pos p) :=
  law.valid.2.1 p pos (law.covered p gone)

/-- None can come to need it. A retain accepted at any later state starts
above every row forgotten now, whoever asks and however late the request. -/
theorem Lawful.late (law : Lawful s l) (run : Runs s t) {l' : Ledger} (later : Lawful t l')
    {p first : Nat} (gone : Forgotten s.log p) {epoch : Option Nat} {owner : Reclaim.Owner}
    {id : Reclaim.RootId} {target : Reclaim.Target} {after : Reclaim.State}
    (applied : Reclaim.apply l'.image epoch (.retain owner id target) = .ok after)
    (suffix : target.suffix = some first) : p < first := by
  obtain ⟨m, held, low⟩ := run.lawful law
  have same : m = l' := Option.some.inj (held.stored.symm.trans later.stored)
  rw [same] at low
  exact Nat.lt_of_le_of_lt (Nat.le_trans (law.covered p gone) low) (retain_above applied suffix)

/-- No step forgets a row above the installed floor. -/
theorem Lawful.refuses (law : Lawful s l) {p : Nat} (above : l.image.floor < p)
    (gone : Forgotten t.log p) : ¬ Step s t := by
  intro step
  obtain ⟨l', next, reads⟩ := step.lawful law
  rcases step.forgets gone with old | ⟨k, found, within⟩
  · exact Nat.not_le_of_lt above (law.covered p old)
  · have same : k = l := Option.some.inj (found.symm.trans law.stored)
    rw [same] at within
    exact Nat.not_le_of_lt above within

/-! ## Retiring a sealed segment -/

/-- The system after the key of `S` is destroyed. -/
abbrev erased (s : State W X H d0 db recovery) (S : Nat) : State W X H d0 db recovery :=
  { s with log := { s.log with keeper := eraseSegment s.log.keeper S, sample := none } }

/-- Destroying the key forgets the rows of that segment and no others. -/
theorem erased_forgets {S p : Nat} {sr : SealRec Nat} (seal : s.log.keeper.sealed S = some sr)
    (gone : Forgotten (erased s S).log p) : Forgotten s.log p ∨ p ≤ sr.E := by
  rcases gone with low | ⟨T, g, gen, base, ⟨destroyed, sr', seal', within⟩ | trimmed⟩
  · exact Or.inl (Or.inl low)
  · by_cases same : T = S
    · subst same
      have eq : sr' = sr := Option.some.inj (Eq.trans (Eq.symm seal') seal)
      rw [← eq]
      exact .inr within
    · have before : s.log.keeper.erased T = true := by
        have value : upd s.log.keeper.erased S true T = true := destroyed
        simpa [upd, same] using value
      exact Or.inl (Or.inr ⟨T, g, gen, base, Or.inl ⟨before, sr', seal', within⟩⟩)
  · exact Or.inl (Or.inr ⟨T, g, gen, base, Or.inr trimmed⟩)

/-- The deployment alone accepts the erasure from the keeper's licence. It
does not consult the graph. -/
theorem erase_next {S : Nat} (steps : Steps H d0 s.log.keeper (eraseSegment s.log.keeper S)) :
    Next s (.log Reacquisition.Move.keeper) (erased s S) :=
  Reacquisition.keeper_next
    (t := ({ s.log with keeper := eraseSegment s.log.keeper S } : Served V W X)) steps
    (Nat.le_refl _) (Nat.le_refl _) (fun _ _ _ => rfl) rfl rfl

/-- With the floor installed at or above the sealed end, the erasure is a
step of the system. -/
theorem Lawful.retire (law : Lawful s l) {S : Nat} {sr : SealRec Nat}
    (seal : s.log.keeper.sealed S = some sr) (floor : sr.E ≤ l.image.floor)
    (steps : Steps H d0 s.log.keeper (eraseSegment s.log.keeper S)) : Step s (erased s S) :=
  .deploy (erase_next steps) fun _ gone => (erased_forgets seal gone).imp_right
    fun within => ⟨l, law.stored, Nat.le_trans within floor⟩

/-- Below that floor it is not, whatever the graph would allow. -/
theorem Lawful.premature (law : Lawful s l) {S : Nat} {sr : SealRec Nat} {g : Genesis Nat W}
    (seal : s.log.keeper.sealed S = some sr) (gen : s.log.keeper.gen S = some g)
    (rows : g.base ≤ sr.E) (floor : l.image.floor < sr.E) : ¬ Step s (erased s S) := by
  refine law.refuses floor (Or.inr ⟨S, g, gen, rows, Or.inl ⟨?_, sr, seal, Nat.le_refl _⟩⟩)
  show upd s.log.keeper.erased S true S = true
  simp [upd]

/-- The whole order, constructed. When no live root reaches the sealed end,
the acting writer commits the floor there, and then the erasure is a step. -/
theorem Lawful.order (law : Lawful s l) {id : SessionId} {epoch S : Nat} {sr : SealRec Nat}
    (acts : Acts s db id epoch) (seal : s.log.keeper.sealed S = some sr)
    (grows : l.image.floor ≤ sr.E) (applied : sr.E ≤ l.image.head)
    (safe : Reclaim.TrimSafe l.image sr.E)
    (steps : Steps H d0 s.log.keeper (eraseSegment s.log.keeper S)) :
    Step s (Ledger.place s (l.atFloor sr.E)) ∧
    Lawful (Ledger.place s (l.atFloor sr.E)) (l.atFloor sr.E) ∧
    Step (Ledger.place s (l.atFloor sr.E)) (erased (Ledger.place s (l.atFloor sr.E)) S) := by
  obtain ⟨native, cas, trim⟩ := Ledger.AppliedTrim.raise law.stored acts grows applied safe
  have first : Step s (Ledger.place s (l.atFloor sr.E)) := .floor trim
  obtain ⟨l', held, _⟩ := first.lawful law
  have same : l' = l.atFloor sr.E := Option.some.inj (held.stored.symm.trans trim.persisted)
  rw [same] at held
  exact ⟨first, held, held.retire seal (Nat.le_refl _) steps⟩

/-- The separating history. The floor is still below the sealed end, and a
session retains a row above it. The graph accepts the retain, the keeper has
its licence, and the deployment's own `Next` takes both turns. Afterwards a
live root needs a row whose key is gone. The system takes the first turn and
refuses the second. -/
theorem Lawful.separation (law : Lawful s l) {node boot S first : Nat} {o : Reclaim.Incarnation}
    {id : Reclaim.RootId} {target : Reclaim.Target} {after : Reclaim.State}
    {replicas : DatabaseId → Database.Replica} {sr : SealRec Nat} {g : Genesis Nat W}
    (running : s.nodes node = .running boot replicas)
    (accepted : Reclaim.apply l.image none (.retain (.session o) id target) = .ok after)
    (suffix : target.suffix = some first)
    (seal : s.log.keeper.sealed S = some sr) (gen : s.log.keeper.gen S = some g)
    (base : g.base ≤ first) (inside : first ≤ sr.E) (applied : first ≤ l.image.head)
    (steps : Steps H d0 s.log.keeper (eraseSegment s.log.keeper S)) :
    let t := Ledger.place s ⟨l.version + 1, after⟩
    Step s t ∧ Lawful t ⟨l.version + 1, after⟩ ∧
    Next t (.log Reacquisition.Move.keeper) (erased t S) ∧
    after.reach (.pos first) ∧ Forgotten (erased t S).log first ∧ ¬ Step t (erased t S) := by
  intro t
  obtain ⟨live, head⟩ := retain_live accepted
  have turn : Ledger.Next (s.store.ledgers db)
      (.update l.version none (.retain (.session o) id target)) (some ⟨l.version + 1, after⟩) := by
    rw [law.stored]
    exact .update accepted
  obtain ⟨next, stored⟩ := Ledger.placed (db := db) running
    (show Database.ledgerAllows (replicas db).writer
      (.update l.version none (.retain (.session o) id target)) from
        fun bound => by simp [Reclaim.Op.writerOnly] at bound) turn trivial
  have enter : Step s t := .deploy next fun _ gone => Or.inl gone
  obtain ⟨l', held, _⟩ := enter.lawful law
  have same : l' = ⟨l.version + 1, after⟩ := Option.some.inj (held.stored.symm.trans stored)
  rw [same] at held
  have needed : after.reach (.pos first) := .seed (.inr (.inr
    ⟨id, _, live, .inr (.inr ⟨first, first, suffix, rfl, Nat.le_refl _, head.symm ▸ applied⟩)⟩))
  have gone : Forgotten (erased t S).log first := Or.inr ⟨S, g, gen, base, Or.inl ⟨by
    show upd s.log.keeper.erased S true S = true
    simp [upd], sr, seal, inside⟩⟩
  have positive : 0 < first :=
    Nat.lt_of_le_of_lt (Nat.zero_le _) (retain_above accepted suffix)
  refine ⟨enter, held, erase_next steps, needed, gone, fun step => ?_⟩
  obtain ⟨m, lawful, reads⟩ := step.lawful held
  have kept : m = ⟨l.version + 1, after⟩ := Option.some.inj (lawful.stored.symm.trans held.stored)
  rw [kept] at lawful
  exact lawful.unread gone positive needed

/-! ## Writer identity -/

/-- One writer under its four names: the process `id`, the epoch installed in
the graph, the keeper's segment, and the key that opened it. The seat and the
route are the deployment's record of the answered claim.

Between the keeper's succession and the ledger's installation the graph holds
the predecessor's epoch, so no `Writer` stands there. -/
structure Writer (s : State W X H d0 db recovery) (id : SessionId) (epoch segment : Nat)
    (w : W) : Prop where
  acts : Acts s db id epoch
  seat : s.log.seat = some ((segment, w), epoch)
  routed : ∃ guard proposal, s.log.routed segment w =
    some ⟨db, id, .claim epoch guard proposal⟩
  genesis : ∃ g, s.log.keeper.gen segment = some g ∧ g.writer = w

theorem Writer.unique {id id' : SessionId} {epoch epoch' segment segment' : Nat} {w w' : W}
    (a : Writer s id epoch segment w) (b : Writer s id' epoch' segment' w') :
    id = id' ∧ epoch = epoch' ∧ segment = segment' ∧ w = w' := by
  have same := Option.some.inj (a.seat.symm.trans b.seat)
  cases same
  obtain ⟨_, _, routed⟩ := a.routed
  obtain ⟨_, _, routed'⟩ := b.routed
  exact ⟨congrArg Request.issuer (Option.some.inj (routed.symm.trans routed')), rfl, rfl, rfl⟩

/-- The keeper's answered claim and the process that installed it make the
writer. The seat and the route are those `Reacquisition.Moves.answer` stores. -/
theorem Writer.ofWon {turn : SuccessorClaim.Turn} {delivery : SuccessorClaim.Delivery}
    {id : SessionId} {guard : RTDB.Writer.Guard} {segment key epoch cover proposal : Nat} {w : W}
    {request : Request}
    (won : SuccessorClaim.Won s.log.keeper turn delivery [request] segment key w db id guard
      epoch cover proposal)
    (routed : s.log.routed = SuccessorClaim.routedCall delivery turn.nonce key [request] w)
    (seat : s.log.seat = turn.seat segment w
      (SuccessorClaim.recipient delivery turn.nonce key [request] segment))
    (genesis : ∃ g, s.log.keeper.gen segment = some g ∧ g.writer = w)
    (acts : Acts s db id epoch) : Writer s id epoch segment w where
  acts := acts
  seat := seat.trans won.leased
  routed := ⟨guard, proposal, by
    rw [routed]
    simpa [SuccessorClaim.routedCall] using won.routed⟩
  genesis := genesis

theorem Step.tick (step : Step s t) (n : NodeId) : (s.nodes n).tick ≤ (t.nodes n).tick := by
  rcases step.deployment with ⟨_, next⟩ | ⟨_, same, _⟩
  · exact next.tick n
  · exact Nat.le_of_eq (by rw [same])

theorem Runs.tick (run : Runs s t) (n : NodeId) : (s.nodes n).tick ≤ (t.nodes n).tick := by
  induction run with
  | refl => exact Nat.le_refl _
  | tail _ step ih => exact Nat.le_trans ih (step.tick n)

/-- `Run.one_process` for runs of the system. -/
theorem Runs.process (first : Runs s t) (rest : Runs t u) {n : NodeId} {boot : Nat}
    {before after : DatabaseId → Database.Replica} (start : s.nodes n = .running boot before)
    (finish : u.nodes n = .running boot after) : ∃ apps, t.nodes n = .running boot apps :=
  Node.uninterrupted (first.tick n) (rest.tick n) start finish

end SystemState
end RTDB.System.Compose
