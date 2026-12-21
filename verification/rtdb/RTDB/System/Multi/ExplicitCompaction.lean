import RTDB.Erase.DerivedCoverage
import RTDB.Reclaim.Compaction
import RTDB.Repr.Catalog.Bounded
import RTDB.System.Multi.ProducedSuffix
import RTDB.System.Multi.TwoFile

set_option autoImplicit false

namespace RTDB.System.Multi.ExplicitCompaction

open CheckpointMaterial (before boundaryOutput predecessor Payload Tree)
open TableCommit
open RTDB.Repr.Catalog
open RTDB.Reclaim.Compaction (availableJobs WriterAdmits)
open RTDB.Erase

noncomputable section
set_option maxRecDepth 8192

def file (digest : Nat) : File := ⟨3, digest, 3, 42, 48, true⟩

/-- The single-output branch of plan_compaction_jobs.
The two distinct untainted L0 names are in native object-name order.
There is no other eligible L0 or current root L1 and no erase override,
horizon, purge, marker pruning or new tail.
Recency partitioning must emit one current output and no historical run. -/
def job (digest : Nat) : Publication :=
  ⟨53, [1, 2], none, [file digest], none, none⟩

def after (old tail digest : Nat) : TableCat :=
  Repr.Catalog.applyPublication (l0Hot old tail) 58 (job digest)

theorem planned (old tail digest : Nat) :
    (l0Hot old tail).live = [predecessor old, tailFile tail] ∧
    (l0Hot old tail).liveNames = (job digest).inputs ∧
    availableJobs (l0Hot old tail) [job digest] = [job digest] ∧
    Repr.Catalog.firstNonFresh (job digest).outputs (l0Hot old tail).bornNames = none :=
  ⟨rfl, rfl, rfl, rfl⟩

theorem published (old tail digest : Nat) :
    Repr.Catalog.publish (l0Hot old tail) 58 (job digest) =
      (after old tail digest, .applied) := rfl

/-- Take the catalog from the decoded ordinary emission before proposing
a different publication. A failed fold cannot produce the rewrite. -/
theorem from_emission {R : Type} (r : ProducedSuffix.L0 R) (digest : Nat) :
    ((r.readTable r.thirteen).map (fun e =>
      Repr.Catalog.publish (before r.material.oldDigest) 53 e.2)).bind
        (fun result => match result with
          | (c, .applied) => some (Repr.Catalog.publish c 58 (job digest))
          | (_, .alreadyApplied) | (_, .refused _) => none) =
      some (after r.material.oldDigest r.material.fileDigest digest, .applied) := by
  rw [r.admitted.2]
  exact congrArg some (published r.material.oldDigest r.material.fileDigest digest)

theorem live (old tail digest : Nat) : (after old tail digest).live = [file digest] := rfl

theorem lifetimes (old tail digest : Nat) :
    (after old tail digest).life =
      [⟨predecessor old, 49, some 58⟩, ⟨tailFile tail, 53, some 58⟩,
       ⟨file digest, 58, none⟩] ∧
    (after old tail digest).flushed = 48 := ⟨rfl, rfl⟩

/-- No append with empty inputs can consume a prior live descriptor,
even when the caller can arrange identical output bytes. -/
theorem ordinary_keeps_inputs {c next : TableCat} {p : Publication} {atVersion : Nat}
    (ordinary : p.inputs = [])
    (accepted : Repr.Catalog.publish c atVersion p = (next, .applied)) :
    ∀ f ∈ c.live, f ∈ next.live := by
  intro f member
  apply (Repr.Catalog.applied_live_membership accepted f).mpr
  exact Or.inl ⟨member, by simp [ordinary]⟩

theorem no_shortcut (old tail digest : Nat) (p : Publication) (ordinary : p.inputs = []) :
    Repr.Catalog.publish (l0Hot old tail) 58 p ≠ (after old tail digest, .applied) := by
  intro accepted
  have kept := ordinary_keeps_inputs ordinary accepted (predecessor old)
    (by rw [(planned old tail digest).1]; simp)
  rw [live, List.mem_singleton] at kept
  exact (by decide : (1 : Nat) ≠ 3) (congrArg File.name kept)

/-- Replaying the bounded table projection retains D as a write beyond the flush.
The writer redecides at the successor of version 57. -/
def resident (old tail : Nat) : Bounded.State :=
  let written := (Bounded.step {} 48 .batchTouch).1
  let first := (Bounded.step written 49 (.publication (boundaryOutput old))).1
  let second := (Bounded.step first 53 (.publication (tailRecord tail))).1
  (Bounded.step second 57 .batchTouch).1

theorem redecided (old tail digest : Nat) :
    let c := resident old tail
    c.live = (l0Hot old tail).live ∧ c.life = (l0Hot old tail).life ∧
    Bounded.step c 58 (.publication (job digest)) =
      ({ c with live := (after old tail digest).live, life := (after old tail digest).life },
       .applied) ∧ c.lastWrite = 57 ∧ c.flushed = 48 :=
  ⟨rfl, rfl, rfl, rfl, rfl⟩

theorem stale (old tail digest : Nat) :
    let c := resident old tail
    let erased := (Bounded.step c 58 .noteErase).1
    Bounded.step erased 59 (.publication (job digest)) =
      (erased, .refused (.erasedSincePlan 58)) ∧
    Bounded.decideB c 58 { job digest with base := 51 } = .refused (.inputNotLive 2) ∧
    Bounded.decideB c 58 { job digest with outputs := [packedFile digest] } =
      .refused (.outputNotFresh 2) :=
  ⟨rfl, rfl, rfl⟩

/-- Worker upload and key publication precede the writer's claim at the
successor LSN. Ordinary flush receipts have a different order and cut. -/
def receipts (s : Scope) (digest : Nat) : List Receipt :=
  [(s, .put (file digest)), (s, .keyring 3), (s, .claim 18 3)]

def markFor (s : Scope) (issuer : Nat) : Option Nat :=
  (s.basis.erase.find? fun entry => entry.1 == issuer).map Prod.snd

/-- Match each final ledger end to the mark for that issuer.
The caller supplies the complete chain and sampled ends. -/
def observations (s : Scope) (ends : List (Nat × Nat)) :=
  ends.map fun e => (markFor s e.1, e.2)

def submit (c : Bounded.State) (s : Scope) (digest checked : Nat)
    (done : List Receipt) (ends : List (Nat × Nat)) : Option Publication :=
  match Bounded.decideB c 58 (job digest) with
  | .applied =>
    if done = receipts s digest ∧ s.issued ≤ checked ∧ RootPublication.margin s.issued checked = true ∧
        DerivedCoverage.admitted (observations s ends) = true then some (job digest) else none
  | .alreadyApplied | .refused _ => none

theorem overtaken (old tail digest checked : Nat) (s : Scope) (done : List Receipt)
    (ends : List (Nat × Nat)) {issuer latest : Nat}
    (seen : (issuer, latest) ∈ ends)
    (moved : DerivedCoverage.plannedBefore (markFor s issuer) latest = true) :
    submit (resident old tail) s digest checked done ends = none := by
  have observed : (markFor s issuer, latest) ∈ observations s ends :=
    List.mem_map.mpr ⟨(issuer, latest), seen, rfl⟩
  have denied := DerivedCoverage.a_publish_overtaken_at_its_final_check_is_refused observed moved
  have accepted : Bounded.decideB (resident old tail) 58 (job digest) = .applied := rfl
  simp [submit, accepted, denied]

theorem unregistered (old tail digest checked : Nat) (s : Scope)
    (ends : List (Nat × Nat)) :
    submit (resident old tail) s digest checked
      [(s, .put (file digest)), (s, .claim 18 3)] ends = none := by
  have accepted : Bounded.decideB (resident old tail) 58 (job digest) = .applied := rfl
  simp [submit, accepted, receipts]

theorem ordinary_receipts (old tail digest checked through : Nat) (s : Scope)
    (ends : List (Nat × Nat)) :
    submit (resident old tail) s digest checked (effects s through (file digest)) ends = none := by
  have accepted : Bounded.decideB (resident old tail) 58 (job digest) = .applied := rfl
  simp [submit, accepted, receipts, effects]

/-- Passing the last ledger read does not fence another database's erase. -/
theorem later_erase (s : Scope) (issuer latest digest : Nat)
    (newer : DerivedCoverage.plannedBefore (markFor s issuer) latest = true) :
    DerivedCoverage.mustPatch true true
      (DerivedCoverage.stamp (markFor s issuer) ⟨(file digest).name, none⟩) latest = true :=
  DerivedCoverage.an_erase_after_the_final_check_still_requires_a_patch newer _ true

/-- A stable ledger walk is sufficient, including multiple issuers.
No completeness or sampling guarantee follows from this list computation. -/
theorem stable (s : Scope) (ends : List (Nat × Nat))
    (current : ∀ e ∈ ends, markFor s e.1 = some e.2) :
    DerivedCoverage.admitted (observations s ends) = true := by
  unfold DerivedCoverage.admitted
  suffices clear : (observations s ends).any
      (fun (mark, latest) => DerivedCoverage.plannedBefore mark latest) = false by
    rw [clear] <;> rfl
  apply Bool.eq_false_iff.mpr
  intro found
  obtain ⟨pair, present, older⟩ := List.any_eq_true.mp found
  obtain ⟨e, member, rfl⟩ := List.mem_map.mp present
  simp [current e member, DerivedCoverage.plannedBefore] at older

/-- The selected role is freshly sampled for the derived publication.
The storage projection records successful worker writes and tail handoff.
The environment binds the allocator, lease, catalog and issuer samples to
this database and worker, and the fresh sequence to the uploaded bytes. -/
theorem authorized (old tail digest checked : Nat) (s : Scope)
    (current : ServingAuthority.Current)
    (grant : ServingAuthority.Eligible current s.db ⟨0, 3⟩ 3)
    (ends : List (Nat × Nat)) (quiet : ∀ e ∈ ends, markFor s e.1 = some e.2)
    (ordered : s.issued ≤ checked) (finite : s.issued + 900000000 < 2 ^ 63)
    (timely : checked + 300000000 < s.issued + 900000000)
    (state : Reclaim.State) (owner : Reclaim.Incarnation)
    (active : state.ended (.session owner) = none)
    (born : state.born (.obj ⟨owner, 3⟩))
    (held : ¬ state.dropped (.obj ⟨owner, 3⟩))
    (allocated : state.allocations (.obj ⟨owner, 3⟩) = some owner)
    (safe : state.safe) :
    (∃ g, current s.db ⟨0, 3⟩ 3 = some g ∧ g.retired < 3 ∧
      Writer.SuspensionKind.admits g.admission .publication = true) ∧
    WriterAdmits state owner (fun n => .obj ⟨owner, n⟩) (job digest) ∧
    ¬ state.closed (.obj ⟨owner, 3⟩) ∧
    submit (resident old tail) s digest checked (receipts s digest) ends = some (job digest) ∧
    Repr.Catalog.publish (l0Hot old tail) 58 (job digest) = (after old tail digest, .applied) := by
  have registered : WriterAdmits state owner (fun n => .obj ⟨owner, n⟩) (job digest) := by
    refine ⟨active, ?_⟩
    intro f member
    obtain rfl := List.mem_singleton.mp member
    exact ⟨⟨born, held, owner, allocated, active⟩, allocated⟩
  have reached := Reclaim.Compaction.writer_admission_outputs_reachable registered (file digest)
    (List.mem_singleton.mpr rfl)
  refine ⟨grant.publication, registered, safe _ reached, ?_, published old tail digest⟩
  have room : RootPublication.margin s.issued checked = true := decide_eq_true ⟨finite, timely⟩
  have accepted : Bounded.decideB (resident old tail) 58 (job digest) = .applied := rfl
  unfold submit
  simp [accepted, ordered, room, stable s ends quiet]

variable {A E : Type}

/-- Encode only the validated pair reached from the selected root.
The current table is checked separately from the worker's immutable input. -/
def build (version : E → Nat) (hash : Pages.Bytes → Nat) (codec : Pages.Codec (Payload A E))
    (media : Option (Tree × List (Payload A E))) (c : Bounded.State)
    (s : Scope) (checked : Nat) (done : List Receipt) (ends : List (Nat × Nat)) :
    Option (Publication × Pages.Bytes) :=
  if media.map (fun pair => CheckpointMaterial.required pair.1) = some c.live then do
    let payload ← TwoFile.openFiles version media
    let bytes := codec.encode payload
    let record ← submit c s (hash bytes) checked done ends
    return (record, bytes)
  else none

theorem readback (version : E → Nat) (hash : Pages.Bytes → Nat)
    (codec : Pages.Codec (Payload A E)) (db : Nat) (a b : Payload A E)
    (ok : TwoFile.valid version a b = true)
    (s : Scope) (checked : Nat) (ends : List (Nat × Nat))
    (quiet : ∀ e ∈ ends, markFor s e.1 = some e.2)
    (ordered : s.issued ≤ checked) (finite : s.issued + 900000000 < 2 ^ 63)
    (timely : checked + 300000000 < s.issued + 900000000) :
    let old := hash (codec.encode a)
    let tail := hash (codec.encode b)
    let media := some (MultiCatalog.tree db old tail, [a,b])
    let bytes := codec.encode (TwoFile.combine a b)
    let digest := hash bytes
    let output := file digest
    build version hash codec media (resident old tail) s checked (receipts s digest) ends =
      some (job digest, bytes) ∧
    Pages.read hash codec ⟨output.descriptor, output.name, output.digest⟩ (output.name, bytes) =
      TwoFile.openFiles version media ∧
    Repr.Catalog.publish (l0Hot old tail) 58 (job digest) = (after old tail digest, .applied) := by
  intro old tail media bytes digest output
  have opened : TwoFile.openFiles version media = some (TwoFile.combine a b) :=
    TwoFile.opened version db old tail a b ok
  have ready : submit (resident old tail) s digest checked (receipts s digest) ends =
      some (job digest) := by
    have room : RootPublication.margin s.issued checked = true := decide_eq_true ⟨finite, timely⟩
    have accepted : Bounded.decideB (resident old tail) 58 (job digest) = .applied := rfl
    simp [submit, accepted, ordered, room, stable s ends quiet]
  refine ⟨?_, ?_, published old tail digest⟩
  · have same : media.map (fun pair => CheckpointMaterial.required pair.1) =
        some (resident old tail).live := rfl
    unfold build
    rw [ite_eq_left same, opened]
    change (submit (resident old tail) s digest checked (receipts s digest) ends).bind
      (fun p => some (p, bytes)) = _
    rw [ready] <;> rfl
  · rw [opened, Pages.read, ite_eq_left (show output.name = output.name ∧ hash bytes = output.digest from
      ⟨rfl, rfl⟩)]
    exact codec.decode_encode _

/-- Join the writer and storage obligations to the digest computed from
the same two files as the ordinary emission. The selected Home root,
native encoding and observation of the completed receipts remain external. -/
theorem rollup {R : Type} (r : ProducedSuffix.L0 R)
    (version : E → Nat) (codec : Pages.Codec (Payload A E)) (a b : Payload A E)
    (first : r.material.oldDigest = r.material.hash (codec.encode a))
    (second : r.material.fileDigest = r.material.hash (codec.encode b))
    (ok : TwoFile.valid version a b = true)
    (s : Scope) (db : s.db = r.gates.db) (checked : Nat)
    (current : ServingAuthority.Current)
    (grant : ServingAuthority.Eligible current r.gates.db ⟨0, 3⟩ 3)
    (ends : List (Nat × Nat)) (quiet : ∀ e ∈ ends, markFor s e.1 = some e.2)
    (ordered : s.issued ≤ checked) (finite : s.issued + 900000000 < 2 ^ 63)
    (timely : checked + 300000000 < s.issued + 900000000)
    (state : Reclaim.State) (owner : Reclaim.Incarnation)
    (active : state.ended (.session owner) = none)
    (born : state.born (.obj ⟨owner, 3⟩))
    (held : ¬ state.dropped (.obj ⟨owner, 3⟩))
    (allocated : state.allocations (.obj ⟨owner, 3⟩) = some owner)
    (safe : state.safe) :
    let old := r.material.oldDigest
    let tail := r.material.fileDigest
    let media := some (MultiCatalog.tree r.material.db old tail, [a,b])
    let bytes := codec.encode (TwoFile.combine a b)
    let digest := r.material.hash bytes
    r.readTable r.thirteen = some (1, tailRecord tail) ∧
    (∃ g, current s.db ⟨0, 3⟩ 3 = some g ∧ g.retired < 3 ∧
      Writer.SuspensionKind.admits g.admission .publication = true) ∧
    WriterAdmits state owner (fun n => .obj ⟨owner, n⟩) (job digest) ∧
    ¬ state.closed (.obj ⟨owner, 3⟩) ∧
    build version r.material.hash codec media (resident old tail) s checked
      (receipts s digest) ends = some (job digest, bytes) ∧
    Repr.Catalog.publish (l0Hot old tail) 58 (job digest) = (after old tail digest, .applied) := by
  intro old tail media bytes digest
  have eligible : ServingAuthority.Eligible current s.db ⟨0, 3⟩ 3 := by
    rw [db]
    exact grant
  obtain ⟨permission, custody, openName, _, publication⟩ :=
    authorized old tail digest checked s current eligible ends quiet ordered finite timely
      state owner active born held allocated safe
  refine ⟨r.admitted.1, permission, custody, openName, ?_, publication⟩
  unfold media old tail
  rw [first, second]
  exact (readback version r.material.hash codec r.material.db a b ok s checked ends quiet
    ordered finite timely).1

end

end RTDB.System.Multi.ExplicitCompaction
