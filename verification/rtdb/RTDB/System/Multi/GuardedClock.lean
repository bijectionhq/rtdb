import RTDB.System.Multi.FrozenClock
import RTDB.System.Multi.RewriteRetention

set_option autoImplicit false

namespace RTDB.System.Multi.GuardedClock

open _root_.Logkeeper.Composition
open RTDB.Repr.Catalog (File)
open RTDB.Repr.Catalog.Pages
open CheckpointMaterial (Tree Encoding required predecessor boundaryOutput)
open TableCommit (tailFile tailRecord l0Hot Scope Receipt)
open ExplicitCompaction (job file after)
open FrozenClock (Clock first second)
open RootOpening
open RecoveredImage (Header)

noncomputable section
set_option maxRecDepth 16384
set_option maxHeartbeats 8000000

def payload : Clock := TwoFile.combine first second

def output (hash : Bytes → Nat) (codec : Codec Clock) : File :=
  file (hash (codec.encode payload))

def root (db : Nat) (hash : Bytes → Nat) (codec : Codec Clock) : Tree :=
  CheckpointMaterial.tree db 18 1 (output hash codec)

theorem required_eq (db : Nat) (hash : Bytes → Nat) (codec : Codec Clock) :
    required (root db hash codec) = [output hash codec] := rfl

/-- The selected hot-only image has no cold summaries.
The old root still needs both inputs at its own catalog version. -/
theorem closure (db old tail : Nat) (hash : Bytes → Nat) (codec : Codec Clock)
    (objects : Repr.Catalog.Cold.Objects) :
    let d := hash (codec.encode payload)
    let cat := after old tail d
    let t := root db hash codec
    required t = cat.live ∧ cat.flushed = 48 ∧
    (∀ f, f ∈ required t ↔ Repr.Catalog.Cold.reachable objects ⟨cat, []⟩ f) ∧
    (∀ f ∈ required (MultiCatalog.tree db old tail),
      Reclaim.Compaction.HasFileAt cat 53 f ∧ f ∉ required t) := by
  intro d cat t
  refine ⟨rfl, rfl, ?_, (RewriteRefinement.held old tail d).2.2.2.2⟩
  intro f
  change f ∈ [file d] ↔ f ∈ [file d] ∨
    ∃ k runs, (k, runs) ∈ ([] : List Repr.Catalog.Cold.Summary) ∧ objects k = some runs ∧ f ∈ runs
  simp

/-- Dropping index 36 keeps exactly the original top and its digest.
The leaf reference to 37 cannot be reconstructed from the file store. -/
theorem missing_index (db : Nat) (hash : Bytes → Nat) (codec : Codec Clock) (enc : Encoding) :
    let t := root db hash codec
    let pages := checkpointPages hash enc t
    restore hash enc (rootDigest hash enc t) pages = some t ∧
    restore hash enc (rootDigest hash enc t) { pages with tables := [] } = none := by
  intro t pages
  refine ⟨pages_roundtrip hash enc t, ?_⟩
  simp only [restore, rootDigest, pages, checkpointPages, ne_eq, not_true_eq_false, ite_false,
    enc.top.decode_encode, Option.bind_some] <;> rfl

open RTDB.Repr.Catalog (Publication)
open ExplicitCompaction (receipts markFor submit build)
open _root_.Logkeeper.Composition.Published (syncWrites)

/-- Projection of maintenance/src/job.rs plan_compaction_jobs on the unmasked,
uncapped branch, before the writer checks the publication.
The source supplies all files in object-name order and the actual Partition runs.
Other classes cannot join this roll-up. -/
inductive Class where
  | l0 | currentRootOne | other
  deriving DecidableEq

structure Input where
  descriptor : File
  kind : Class
  tainted : Bool

def inventory (old tail : Nat) : List Input :=
  [⟨predecessor old, .l0, false⟩, ⟨tailFile tail, .l0, false⟩]

def rollup (basis : Nat) (all : List Input) (current historical : List File) :
    Option Publication := do
  let eligible := all.filter fun i => !i.tainted
  let runs := eligible.filter fun i => i.kind == .l0
  guard (!runs.isEmpty)
  let roots := eligible.filter fun i => i.kind == .currentRootOne
  return ⟨basis, (roots ++ runs).map (fun i => i.descriptor.name), none,
    current ++ historical, none, none⟩

theorem planned (old tail d : Nat) :
    (inventory old tail).map Input.descriptor = (l0Hot old tail).live ∧
    rollup 53 (inventory old tail) [file d] [] = some (job d) ∧
    Reclaim.Compaction.availableJobs (l0Hot old tail) [job d] = [job d] ∧
    (∀ extra, rollup 53 (inventory old tail) [file d] [extra] ≠ some (job d)) ∧
    rollup 53 [⟨predecessor old, .l0, false⟩, ⟨tailFile tail, .l0, true⟩]
      [file d] [] ≠ some (job d) := by
  refine ⟨rfl, rfl, (ExplicitCompaction.planned old tail d).2.2.1, ?_, ?_⟩
  · intro extra eq
    have impossible : some 2 = some (1 : Nat) :=
      congrArg (fun p : Option Publication => p.map (fun q : Publication => q.outputs.length)) eq
    exact (by decide : some 2 ≠ some (1 : Nat)) impossible
  · intro eq
    have impossible : some 1 = some (2 : Nat) :=
      congrArg (fun p : Option Publication => p.map (fun q : Publication => q.inputs.length)) eq
    exact (by decide : some 1 ≠ some (2 : Nat)) impossible

/-- Take the first fold from the decoded ordinary emission. The plan reads
the version of that fold, independently of the checkpoint frontier. -/
theorem cutover {R : Type} (r : ProducedSuffix.L0 R) (d : Nat) :
    let old := r.material.oldDigest
    let tail := r.material.fileDigest
    let cat := after old tail d
    ((r.readTable r.thirteen).map (fun e =>
      Repr.Catalog.publish (CheckpointMaterial.before old) 53 e.2)).bind
        (fun result => match result with
          | (c, .applied) => (rollup 53 (inventory old tail) [file d] []).map
              (Repr.Catalog.publish c 58)
          | (_, .alreadyApplied) | (_, .refused _) => none) = some (cat, .applied) ∧
    ∀ p : Publication, p.inputs = [] →
      Repr.Catalog.publish (l0Hot old tail) 58 p ≠ (cat, .applied) := by
  intro old tail cat
  refine ⟨?_, ExplicitCompaction.no_shortcut old tail d⟩
  unfold old tail
  rw [r.admitted.2] <;> rfl

/-- No batch touch at 57. The intervening records are controls only. -/
def resident (old tail : Nat) : Repr.Catalog.Bounded.State :=
  let written := (Repr.Catalog.Bounded.step {} 48 .batchTouch).1
  let base := (Repr.Catalog.Bounded.step written 49 (.publication (boundaryOutput old))).1
  (Repr.Catalog.Bounded.step base 53 (.publication (tailRecord tail))).1

theorem stale (old tail d : Nat) (s : Scope) (checked : Nat)
    (done : List Receipt) (ends : List (Nat × Nat)) :
    let c := resident old tail
    let moved := (Repr.Catalog.Bounded.step c 57 .noteErase).1
    Repr.Catalog.Bounded.step moved 58 (.publication (job d)) =
      (moved, .refused (.erasedSincePlan 57)) ∧
    submit moved s d checked done ends = none ∧
    Repr.Catalog.Bounded.decideB c 58 { job d with base := 48 } =
      .refused (.inputNotLive 1) := ⟨rfl, rfl, rfl⟩

variable {R D : Type} [DecidableEq D]
  {disk : Published.RootDisk Nat D (Header D)} {policy : RootPolicy Nat D}
  {digest : Header D → D} {noRoot : D} {candidate : RootWitness Nat D}
  {reader : Header D → Option (Tree × List Clock)}

/-- Read the actual selected input. No payload or stored-output equation is
supplied. The database incarnation owns the worker allocation.
Native correspondence requires a complete issuer sample, sorted inventory,
successful single-current partition and completed scoped effects.
See Bijection llm-wiki/wiki/kernel/worlds.md (RG-168, RG-212) and
infrastructure/storage.md for the independent hold and recovery duties. -/
theorem install (r : ProducedSuffix.L0 R) (codec : Codec Clock)
    (opened : Published.Opens disk policy digest noRoot candidate reader
      (FrozenClock.image r, [first, second]))
    (s : Scope) (scope : s.db = r.gates.db)
    (current : ServingAuthority.Current) (grant : ServingAuthority.Eligible current s.db ⟨0, 2⟩ 2)
    (state : Reclaim.State) (active : state.ended (.session r.gates.db) = none)
    (born : state.born (.obj ⟨r.gates.db, 3⟩))
    (held : ¬ state.dropped (.obj ⟨r.gates.db, 3⟩))
    (allocated : state.allocations (.obj ⟨r.gates.db, 3⟩) = some r.gates.db)
    (safe : state.safe) (checked : Nat) (ends : List (Nat × Nat))
    (quiet : ∀ e ∈ ends, markFor s e.1 = some e.2)
    (ordered : s.issued ≤ checked) (finite : s.issued + 900000000 < 2 ^ 63)
    (timely : checked + 300000000 < s.issued + 900000000)
    (store : Nat → Option Bytes) :
    let old := r.material.oldDigest
    let tail := r.material.fileDigest
    let c := resident old tail
    let media := selected disk candidate.ref reader
    let bytes := codec.encode payload
    let d := r.material.hash bytes
    let built := build Prod.fst r.material.hash codec media c s checked (receipts s d) ends
    (∃ g, current r.gates.db ⟨0, 2⟩ 2 = some g ∧ g.retired < 2 ∧
      Writer.SuspensionKind.admits g.admission .publication = true) ∧
    Reclaim.Compaction.WriterAdmits state r.gates.db (fun n => .obj ⟨r.gates.db, n⟩) (job d) ∧
    ¬ state.closed (.obj ⟨r.gates.db, 3⟩) ∧
    (r.readTable r.thirteen).map (fun e =>
      (Repr.Catalog.publish (CheckpointMaterial.before old) 53 e.2).1.live) =
        some ((inventory old tail).map Input.descriptor) ∧
    c.lastWrite = 48 ∧ built = some (job d, bytes) ∧
    built.map Prod.fst = rollup 53 (inventory old tail) [file d] [] ∧
    Repr.Catalog.Bounded.step c 58 (.publication (job d)) =
      ({ c with
          live := required (root r.material.db r.material.hash codec)
          life := (after old tail d).life }, .applied) ∧
    (built.bind fun p => RewriteRefinement.readOutput r.material.hash codec
      (syncWrites store [(3, p.2)] 1) old tail (r.material.hash p.2)) =
        TwoFile.openFiles Prod.fst media := by
  intro old tail c media bytes d built
  have registered : Reclaim.Compaction.WriterAdmits state r.gates.db
      (fun n => .obj ⟨r.gates.db, n⟩) (job d) := by
    refine ⟨active, ?_⟩
    intro f member
    obtain rfl := List.mem_singleton.mp member
    exact ⟨⟨born, held, r.gates.db, allocated, active⟩, allocated⟩
  have reached := Reclaim.Compaction.writer_admission_outputs_reachable registered (file d)
    (List.mem_singleton.mpr rfl)
  have read : TwoFile.openFiles Prod.fst media = some payload := by
    unfold media
    rw [MultiCatalog.selected_pair opened]
    exact TwoFile.opened Prod.fst r.material.db old tail first second FrozenClock.ranges.2.2
  have ready : submit c s d checked (receipts s d) ends = some (job d) := by
    have room : RootPublication.margin s.issued checked = true := decide_eq_true ⟨finite, timely⟩
    have accepted : Repr.Catalog.Bounded.decideB c 58 (job d) = .applied := rfl
    simp [submit, accepted, ordered, room, ExplicitCompaction.stable s ends quiet]
  have result : built = some (job d, bytes) := by
    have same : media.map (fun pair => required pair.1) = some c.live := by
      unfold media
      rw [MultiCatalog.selected_pair opened]
      rfl
    unfold built build
    rw [ite_eq_left same, read]
    change (submit c s d checked (receipts s d) ends).bind (fun p => some (p, bytes)) = _
    rw [ready] <;> rfl
  refine ⟨?_, registered, safe _ reached, (FrozenClock.submitted r).2.2, rfl, result, ?_, rfl, ?_⟩
  · rw [← scope]
    exact grant.publication
  · rw [result]
    exact (planned old tail d).2.1.symm
  · rw [result, read]
    exact RewriteRefinement.reopened r.material.hash codec (syncWrites store [(3, bytes)] 1)
      old tail payload rfl

/-- The selected transfer, current catalog and surviving index are independent
of the completed worker write. Scope all three storage queries to one lineage. -/
theorem reopen {obj : Published.Object Nat D (Header D)}
    (db lineage mark floor : Nat) (tag : Nat → D) (hash : Bytes → Nat)
    (enc : Encoding) (codec : Codec Clock)
    (trees : Nat → Option (CheckpointPages Nat)) (store : Nat → Nat → Option Bytes)
    (access : Nat → Repr.Catalog.Cold.Storage)
    (transfer : Published.Transfer disk policy digest noRoot candidate obj)
    (scope : candidate.ref.db = db) (position : candidate.ref.through = 18)
    (frontier : candidate.ref.lastMasking = min mark 18) (held : floor ≤ 18)
    (winner : Option D)
    (retained : trees lineage = some (checkpointPages hash enc (root db hash codec)))
    (allowed : Repr.Catalog.Cold.follow (access lineage) db 0 (output hash codec) =
      .opened (output hash codec)) :
    let t := root db hash codec
    let base := CheckpointMaterial.frozen hash enc t mark
    let h : Header D := ⟨base.through, base.frontier, base.mask, tag base.catalog, base.owed⟩
    let files := syncWrites (store lineage) [(3, codec.encode payload)] 1
    let read := directRead (access lineage) db (fun header => (trees lineage).bind fun pages =>
      openAt tag hash enc codec.decode candidate.ref.db candidate.ref.through
        candidate.ref.lastMasking floor winner pages files header)
    digest h = candidate.ref.root →
    (digest obj.bytes = digest h → obj.bytes = h) →
    winner = some h.catalog →
    Published.Opens disk policy digest noRoot candidate read (t, [payload]) ∧
    ready (selected disk candidate.ref read) = some (⟨none, [], FrozenPredecessor.afterB.live⟩ : Clock) := by
  intro t base h files read emitted bindHeader won
  have opened := opened_exact (h := h) (tag := tag) (hash := hash) (enc := enc)
    (t := t) (f := output hash codec) (files := files) (decode := codec.decode)
    (bytes := codec.encode payload) transfer scope position frontier emitted bindHeader
    rfl rfl held won rfl rfl (required_eq db hash codec) rfl rfl (codec.decode_encode payload)
  have direct : Published.Opens disk policy digest noRoot candidate read (t, [payload]) := by
    obtain ⟨o, found, complete, decoded⟩ := opened
    refine ⟨o, found, complete, ?_⟩
    have kept : trees lineage = some (checkpointPages hash enc t) := retained
    have one : required t = [output hash codec] := rfl
    simp [read, directRead, kept, decoded, one, allowed]
  refine ⟨direct, ?_⟩
  rw [selected_ready direct]
  have split : FrozenPredecessor.afterB.live = first.effects ++ second.effects :=
    FrozenPredecessor.partition.2.1
  rw [split] <;> rfl

/-- Compare two independently selected roots. The original observation
is made under its own hold, before any advance of the reader floor. -/
theorem selected_clock (r : ProducedSuffix.L0 R) (codec : Codec Clock)
    (prior : Published.Opens disk policy digest noRoot candidate reader
      (FrozenClock.image r, [first, second]))
    {later : Published.RootDisk Nat D (Header D)} {next : RootWitness Nat D}
    {decode : Header D → Option (Tree × List Clock)}
    (installed : Published.Opens later policy digest noRoot next decode
      (root r.material.db r.material.hash codec, [payload])) :
    TwoFile.openFiles Prod.fst (selected disk candidate.ref reader) =
      ready (selected later next.ref decode) ∧
    ready (selected later next.ref decode) = some payload := by
  have afterRead := selected_ready installed
  refine ⟨?_, afterRead⟩
  rw [afterRead, MultiCatalog.selected_pair prior]
  exact TwoFile.opened Prod.fst r.material.db r.material.oldDigest r.material.fileDigest
    first second FrozenClock.ranges.2.2

/-- Same scoped store, one lost predecessor. The new read still succeeds
while a hold on the earlier catalog cannot be served from that store. -/
theorem retained (db : Nat) (hash : Bytes → Nat) (codec : Codec Clock)
    (store : Nat → Option Bytes) :
    let old := hash (codec.encode first)
    let tail := hash (codec.encode second)
    let files := syncWrites store
      [(1, codec.encode first), (2, codec.encode second), (3, codec.encode payload)] 3
    let missing := fun n => if n = 2 then none else files n
    let read := readFile hash codec.decode
    let prior := required (MultiCatalog.tree db old tail)
    prior.mapM (read files) = some [first, second] ∧
    prior.mapM (read missing) = none ∧
    read files (output hash codec) = some payload ∧
    read missing (output hash codec) = some payload := by
  intro old tail files missing read prior
  exact RewriteRetention.lost_tail db hash codec first second payload files rfl rfl rfl

end

end RTDB.System.Multi.GuardedClock
