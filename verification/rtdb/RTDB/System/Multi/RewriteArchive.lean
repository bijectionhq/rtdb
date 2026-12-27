import RTDB.System.Multi.RewriteDrain
import RTDB.System.Multi.AdvanceRoot
import RTDB.System.Multi.TrimCompletion
import RTDB.System.Multi.RetirementA

set_option autoImplicit false

namespace RTDB.System.Multi.RewriteArchive

open _root_.Logkeeper.Ideal _root_.Logkeeper.Ideal.Export _root_.Logkeeper.Plain
open _root_.Logkeeper.Composition _root_.Logkeeper.Composition.Published
open RTDB.Log.RootStore (RootPolicy RootRef)
open _root_.Logkeeper.TrimRound (plan response)
open RTDB.Repr.Catalog.Pages (Codec)
open RetirementA (LiveDropGate archiveRun manifest_of_run ManifestCovers)
open NativeHistory (link seed)
open PhysicalRetirement (repair18 slotReply)
open SuccessorRun (liveGen)
open CheckpointMaterial (required)

noncomputable section

variable {R : Type} (r : ProducedSuffix.L0 R) (codec : Codec FrozenClock.Clock)
  (control : Nat → R → R)

def ready := repair18 r.row r.first r.data (MultiRoot.Advance.suffix r codec control)
def beforeDrop := trimMember (ready r codec control) 1 2 18

/-- Re-express the three existing packet spans at the archive observer.
The list commitment and the positioned Merkle commitment have different
types. Authenticity of each projected vector is an external obligation. -/
def project (row : Nat → R) (b : BatchSeal (List R)) : BatchSeal (NativeHistory.Digest R) :=
  let leaves := (atPositions (b.previousLast + 1) b.plainRoot).map fun e =>
    NativeHistory.hash (R := R) (.leaf e.1 e.2)
  ⟨b.last, b.previousLast, chainTo link seed row b.previousLast, chainTo link seed row b.last,
    merkle (NativeHistory.hash (R := R)) leaves, b.commit⟩

def packets := (HistoryA.packets r.row).map (project r.row)

def basis : Checkpoint (NativeHistory.Digest R) R :=
  ⟨6, chainTo link seed r.row 6, fun p => if p ≤ 6 then r.row p else r.row 0, .sealed 1⟩

def manifest := archiveRun (beforeDrop r codec control) 1 HistoryA.genesis (packets r)

variable (signed : RetirementA.Issued R)

theorem covered (auth : ∀ b ∈ packets r, signed 1 1 b) :
    ManifestCovers signed (beforeDrop r codec control) HistoryA.genesis ⟨1, 1, 6⟩
      (manifest r codec control) := by
  have run : PacketRun link seed ((beforeDrop r codec control).log 1) 0 6 (packets r) :=
    .append (project r.row (HistoryA.batch6 r.row))
      (.append (project r.row (HistoryA.batch3 r.row))
        (.append (project r.row (HistoryA.batch1 r.row)) .start (show 0 < 1 by decide) rfl rfl)
        (show 1 < 3 by decide) rfl rfl)
      (show 3 < 6 by decide) rfl rfl
  apply manifest_of_run (s := beforeDrop r codec control) (S := 1) (g := HistoryA.genesis)
    (issued := signed) (sr := ⟨6, HistoryA.votes, 39⟩) (packets := packets r)
    rfl rfl rfl (show 0 < 1 by decide) (show 1 ≤ 6 by decide) run
  intro b mem
  have issued := auth b mem
  simp only [packets, HistoryA.packets, List.map_cons, List.map_nil, List.mem_cons,
    List.not_mem_nil, or_false] at mem
  rcases mem with rfl | rfl | rfl
  · exact ⟨issued, rfl, show 3 ≤ 4096 by decide, rfl, NativeHistory.hashedVector _ _⟩
  · exact ⟨issued, rfl, show 2 ≤ 4096 by decide, rfl, NativeHistory.hashedVector _ _⟩
  · exact ⟨issued, rfl, show 1 ≤ 4096 by decide, rfl, NativeHistory.hashedVector _ _⟩

open NativePublication (Tagged Proposal)

private theorem kept {D : Type} (before : Tagged D) (epoch n : Nat)
    (required : List Nat) (newest : Proposal D) (staging : Option (NativePublication.Point D))
    (held : n ∈ required) (d : D) (prev : (before.value.roots n).winner = some d) :
    ((NativePublication.write before epoch (.hot required newest staging)).value.roots n).winner = some d := by
  by_cases stale : epoch < before.value.epoch
  · simp [NativePublication.write, NativePublication.cas, stale, prev]
  · have applied : NativePublication.write before epoch (.hot required newest staging) =
        ⟨before.tag + 1, before.value.edit epoch (.hot required newest staging)⟩ := by
      simp [NativePublication.write, NativePublication.cas, stale]
    rw [applied]
    exact NativePublication.retained before.value epoch n required newest staging held d prev

/-- Every required winner survives even a rejected upload or a fenced
write. Neither the staged image nor its eventual publication can
replace a winner at a required position. -/
theorem retained_winner {D : Type} (p : RootPublication.Plan) (prior result : Tagged D)
    (catalog : D) (checks : RootPublication.Checks) (n : Nat) (d : D)
    (finished : result = p.finish catalog prior checks)
    (held : n ∈ [0, 6, p.id.through]) (won : (prior.value.roots n).winner = some d) :
    (result.value.roots n).winner = some d := by
  have choose (accept stage : Bool) (done pending : Tagged D)
      (formed : result = if accept then done else if stage then pending else prior)
      (complete : (done.value.roots n).winner = some d)
      (pendingWon : (pending.value.roots n).winner = some d) :
      (result.value.roots n).winner = some d := by
    rw [formed]
    cases accept
    · cases stage
      · exact won
      · exact pendingWon
    · exact complete
  have staged : ((p.pending catalog prior).value.roots n).winner = some d :=
    kept prior p.epoch n [0, 6, p.id.through] .absent (some (p.id.through, catalog)) held d won
  let point := (p.id.through, catalog)
  let next := if p.closed then Proposal.covered point else .withheld point
  have done : ((p.registered catalog prior).value.roots n).winner = some d :=
    kept (p.pending catalog prior) p.epoch n [0, 6, p.id.through] next none held d staged
  exact choose checks.accepts checks.canStage
    (p.registered catalog prior) (p.pending catalog prior)
    (finished.trans (RootPublication.Plan.finish.eq_def p catalog prior checks)) done staged

variable (mark : Nat) (u : ProducedSuffix.Upload) (issued checked : Nat)

/-- The sealed boundary at six still names the first descriptor.
This obligation is independent of the upload margin at eighteen. -/
theorem boundary :
    ((MultiRoot.Advance.book r codec mark u issued checked).value.roots 6).winner =
      some (r.material.tag r.initial.id.digest) ∧
    required r.initial.pages = [CheckpointMaterial.predecessor r.material.oldDigest] := by
  exact ⟨retained_winner (MultiRoot.Advance.plan r codec) (MultiRoot.book r)
    (MultiRoot.Advance.book r codec mark u issued checked)
    (MultiRoot.Advance.written r codec mark).catalog (u.checks issued checked) 6 _
    (MultiRoot.Advance.book.eq_def r codec mark u issued checked)
    (List.mem_cons_of_mem _ List.mem_cons_self) (MultiRoot.winners r).1, rfl⟩

/-- The sealed predecessor is a separate gate from the hot segment trim.
The register, no older debt and drop limit must describe the actual
pre-drop observation. A suspended seat can cap the sweep below six. -/
theorem gate
    (auth : ∀ b ∈ packets r, signed 1 1 b) (limit : Nat) (read : 6 ≤ limit) :
    LiveDropGate signed (r.material.tag r.initial.id.digest) (beforeDrop r codec control)
      ⟨1, 1, 6⟩ HistoryA.genesis 2 (basis r)
      (MultiRoot.Advance.book r codec mark u issued checked).value.roots
      (min 18 limit) false (manifest r codec control) ∧
    RetirementA.dropTail 18 5 (fun _ => .dropped) [⟨1, 1, 6⟩] = [] ∧
    RetirementA.dropTail 18 limit (fun _ => .pending) [⟨1, 1, 6⟩] = [] := by
  have fits := Nat.le_min.mpr ⟨show 6 ≤ 18 by decide, read⟩
  have promoted (roots : Nat → RecoveredImage.Register (List R))
      (won : (roots 6).winner = some (r.material.tag r.initial.id.digest)) :
      (roots (basis r).through).winner = some (r.material.tag r.initial.id.digest) := won
  refine ⟨⟨rfl, by decide, ⟨liveGen, 39, rfl, rfl, rfl⟩,
    ⟨⟨6, HistoryA.votes, 39⟩, rfl, rfl⟩, rfl, rfl,
    ⟨rfl, ⟨⟨6, HistoryA.votes, 39⟩, rfl, rfl, rfl⟩, NativeHistory.compared _ _ _ _⟩,
    promoted (MultiRoot.Advance.book r codec mark u issued checked).value.roots
      (boundary r codec mark u issued checked).1, fits, rfl, ⟨1, rfl⟩,
    covered r codec control signed auth⟩, rfl, ?_⟩
  simp [RetirementA.dropTail, fits]

variable [DecidableEq R]

/-- Retention at six, or usable restore custody at eleven, is outside
the reader sweep. A durable header alone does not establish usability.
Under either declared dependency, keep the corresponding inputs. -/
theorem old_roots :
    let extra := fun f => f ∈ required r.initial.pages
    let s := RewriteDrain.census (Reclaim.ReplicaHoldClose.close RewriteDrain.enrolled 1)
    ((MultiRoot.Advance.book r codec mark u issued checked).value.roots 6).winner =
      some (r.material.tag r.initial.id.digest) ∧
    MultiRoot.Advance.durable r codec control mark (MultiRoot.candidate r).ref =
      some (MultiRoot.object r) ∧
    extra (CheckpointMaterial.predecessor r.material.oldDigest) ∧
    (∀ f ∈ required (MultiRoot.catalog r),
      f ∉ required (MultiRoot.Advance.tree r codec) ∧
      (∀ cut, Reclaim.ReaderRetention.Covered s cut →
        ¬ RewriteRetention.uses (RewriteDrain.catalog r codec) f cut) ∧
      f ∈ required (FrozenClock.image r)) := by
  intro extra s
  have files := (RewriteDrain.survivors r codec).2.2.2.1
  exact ⟨(boundary r codec mark u issued checked).1,
    (MultiRoot.Advance.retained r codec control mark).1, List.mem_cons_self,
    fun f input => ⟨(files f input).1, (files f input).2, input⟩⟩

/-- At the same replacement and physical journal, a missing member
defers dispatch. After catch-up the selected reply is compatible with
an untrimmed third slot. The live drop gate concerns the predecessor
only. Actual archive custody and key destruction are not inferred. -/
theorem retire (auth : ∀ b ∈ packets r, signed 1 1 b)
    (limit : Nat) (read : 6 ≤ limit) (room : RootPublication.margin issued checked = true)
    (keys : List (RootRef Nat (List R))) (policy : RootPolicy Nat (List R)) (noRoot : List R)
    (mask : r.material.maskingBase ≤ mark)
    (admits : policy.admits r.material.db (MultiRoot.Advance.candidate r codec control mark).evidence
      18 (MultiRoot.Advance.candidate r codec control mark).ref.chain)
    (named : r.material.digest (MultiRoot.Advance.written r codec mark) ≠ noRoot)
    (delivered : (MultiRoot.Advance.candidate r codec control mark).ref ∈ keys) :
    let s := MultiRoot.Advance.state r codec control 22
    let t := beforeDrop r codec control
    let ask := fun x : Sys Nat Nat R Nat => plan liveGen.members 2 liveGen.base 18
      (fun _ => slotReply x) (fun _ => false) 0 3
    required (MultiRoot.Advance.tree r codec) = (RewriteDrain.catalog r codec).live ∧
    ask s = .deferred ∧ ask (ready r codec control) = .send 18 ∧
    Step HistoryA.hash [] (ready r codec control) t ∧
    response liveGen.members (fun k => if k = 1 then slotReply t k else none) = true ∧
    t.trimBase 1 2 = 19 ∧ MemberHolds t 3 2 18 ∧
    LiveDropGate signed (r.material.tag r.initial.id.digest) t ⟨1, 1, 6⟩ HistoryA.genesis 2
      (basis r) (MultiRoot.Advance.book r codec mark u issued checked).value.roots
      (min 18 limit) false (manifest r codec control) ∧
    Steps HistoryA.hash [] s (removeSegment t 1) ∧
    CheckpointCovers HistoryA.hash [] (removeSegment t 1) 18 := by
  intro s t ask
  have received := (MultiRoot.Advance.transfer_iff r codec control mark u issued checked
    keys policy noRoot room mask admits named).mpr delivered
  obtain ⟨path, live, _⟩ := RewriteDrain.survivors r codec
  obtain ⟨step, steps, cover, _, send, responseOk, _⟩ :=
    PhysicalRetirement.ordinary_round r.row r.first r.data (MultiRoot.Advance.suffix r codec control)
      path received
  rw [path.floor] at send
  refine ⟨live, (PhysicalRetirement.ordinary_queries r.row r.first r.data
    (MultiRoot.Advance.suffix r codec control)).2.1, send, step, responseOk, rfl, ?_,
    (gate r codec control signed mark u issued checked auth limit read).1, steps, cover⟩
  exact ⟨rfl, rfl, (by decide : 7 ≤ 18), Nat.le_refl _⟩

open Reclaim.RetirementIdentity (Publication deleteExact)
open Reclaim.ReaderRetention (Covered)
open RTDB.Repr.Catalog (File)
omit [DecidableEq R]

/-- With the sealed basis still protected, only the tail can be removed
without losing a required publication. Include every usable old root in
extra. In particular a retained eleven basis rules out even that tail. -/
theorem exact_survivors (target : File) (input : target ∈ required (MultiRoot.catalog r))
    (extra : File → Prop) (resolve : File → Publication) (store : List Publication)
    (present : resolve target ∈ store)
    (unique : ∀ f, (resolve f).identity = (resolve target).identity → f = target) :
    let s := RewriteDrain.census (Reclaim.ReplicaHoldClose.close RewriteDrain.enrolled 1)
    let roots := fun f => extra f ∨ f ∈ required r.initial.pages ∨
      f ∈ required (MultiRoot.Advance.tree r codec)
    (∀ f, (roots f ∨ ∃ cut, Covered s cut ∧ RewriteRetention.uses (RewriteDrain.catalog r codec) f cut) →
      resolve f ∈ store → resolve f ∈ deleteExact (resolve target).identity store) ↔
      target = TableCommit.tailFile r.material.fileDigest ∧ ¬ extra target := by
  intro s roots
  obtain ⟨absent, safe⟩ := (RewriteDrain.survivors r codec).2.2.2.1 target input
  have split : target ∉ required r.initial.pages ↔ target = TableCommit.tailFile r.material.fileDigest := by
    change target ∈ [CheckpointMaterial.predecessor r.material.oldDigest,
      TableCommit.tailFile r.material.fileDigest] at input
    change target ∉ [CheckpointMaterial.predecessor r.material.oldDigest] ↔ _
    simp only [List.mem_cons, List.not_mem_nil, or_false] at input
    rcases input with rfl | rfl <;>
      simp [CheckpointMaterial.predecessor, TableCommit.tailFile]
  refine (RewriteRetention.delete_iff r.material.oldDigest r.material.fileDigest
    (MultiRoot.Advance.digest r codec) s (Nat.le_refl _) target input roots resolve store
    present unique).trans ?_
  constructor
  · rintro ⟨free, _⟩
    exact ⟨split.mp (fun h => free (.inr (.inl h))), fun h => free (.inl h)⟩
  · rintro ⟨tail, free⟩
    refine ⟨?_, Nat.le_refl _, fun k h => safe k (.inl h)⟩
    rintro (other | first | current)
    · exact free other
    · exact split.mpr tail first
    · exact absent current

end
end RTDB.System.Multi.RewriteArchive
