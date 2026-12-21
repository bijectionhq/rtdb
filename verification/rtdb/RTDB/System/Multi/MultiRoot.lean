import RTDB.System.Multi.FrozenGroup
import RTDB.System.Multi.MultiCatalog
import RTDB.System.Multi.ProducedSuffix
import RTDB.System.Multi.UploadedSuccessor

set_option autoImplicit false

namespace RTDB.System.Multi.MultiRoot

open _root_.Logkeeper.Composition _root_.Logkeeper.Composition.Published
open _root_.Logkeeper.Ideal (history Committed chainTo)
open RTDB.Repr.Catalog.Pages
open RootPublication
open ProducedSuffix (L0 Control)
open NativePublication.Positioned (Section)
open RecoveredImage (Header)

noncomputable section
set_option maxRecDepth 16384
set_option maxHeartbeats 500000

variable {R : Type} (r : L0 R)

def catalog := MultiCatalog.tree r.material.db r.material.oldDigest r.material.fileDigest
def base := CheckpointMaterial.frozen r.material.hash r.material.enc (catalog r) r.material.mark
def plan := single (base r).catalog
def publish : Section := .publish (plan r).id (base r).frontier
def cover : Section := .cover (plan r).id (plan r).publishAt

def fourteen := r.codec.putSection 14 r.thirteen (publish r)
def fifteen := r.codec.putSection 15 (fourteen r) (cover r)

def suffix : Nat → R
  | 14 => fourteen r
  | 15 => fifteen r
  | n => r.suffix n

def owner : Nat → Option (R × Control R)
  | 14 => some (r.thirteen, .sectionAt (publish r))
  | 15 => some (fourteen r, .sectionAt (cover r))
  | n => r.owner n

def sectionAt (row : R) :=
  match r.codec.read (owner r) row with
  | some (.sectionAt s) => some s
  | _ => none

def rows := history (SuccessorRun.through15 r.row r.first r.data (suffix r))
def «seal» := SuccessorRun.attested11 r.row r.first r.data (suffix r)

private theorem emitted :
    rows r 12 = r.twelve ∧ rows r 13 = r.thirteen ∧ rows r 14 = fourteen r ∧
      rows r 15 = fifteen r := by
  have tail : [rows r 12, rows r 13, rows r 14, rows r 15] =
      [r.twelve, r.thirteen, fourteen r, fifteen r] :=
    congrArg (List.drop 11) (SuccessorRun.publication_records r.row r.first r.data (suffix r)).1
  simpa only [List.cons.injEq, and_true] using tail

def written : Header (List R) :=
  ⟨11, 51, (base r).mask, r.material.tag (base r).catalog, []⟩
def candidate : RootWitness Nat (List R) :=
  ⟨⟨r.material.db, 11, («seal» r).chain, r.material.digest (written r), (base r).mask⟩,
    .committed 2 («seal» r), r.material.maskingBase⟩
def object : Object Nat (List R) (Header (List R)) := ⟨candidate r, none, written r⟩

def prior := r.initial.register r.material.tag ⟨0, NativePublication.empty (List R)⟩ r.earlier
def book := (plan r).finish (written r).catalog (prior r) r.later

/-- Settlement of the issuer walk is what permits the quiet coverage record. -/
theorem guarded :
    let walked := (plan r).afterPass r.gates.late.debt r.gates.late.jobs
    walked.unrooted = none ∧
    walked.finish (written r).catalog r.firstEdit r.later = book r ∧
    (r.gates.through 5 (by decide)).reserve.window.position = walked.publishAt ∧
    (r.gates.through 6 (by decide)).reserve.window.position = walked.endAt := by
  intro walked
  have early : r.firstEdit = prior r :=
    (RootAppend.quiet r.initial r.material.tag ⟨0, NativePublication.empty (List R)⟩
      r.earlier r.earlyFences r.gates.early.debt r.gates.early.jobs r.gates.early.done
      (r.gates.through 1 (by decide)).reserve (r.gates.through 2 (by decide)).reserve).2
  have late : walked = plan r := by
    unfold walked Plan.afterPass
    rw [ite_eq_left r.gates.late.done] <;> rfl
  rw [early, late, Reservation.next, Reservation.next]
  exact ⟨rfl, rfl, rfl, rfl⟩

def current := (plan r).readback 51 (written r).catalog (prior r) r.later (rows r)
  (fun row => (r.readTable row).map Prod.fst) (sectionAt r)
  r.gates.b.reserve.window.position
  (r.gates.through 5 (by decide)).reserve.window.position
  (r.gates.through 6 (by decide)).reserve.window.position

/-- Transport the selected slot along the finished book equality without
normalizing all the other entries of the concrete register. -/
private theorem current_read : current r = some ((book r).value.roots 11) := by
  have thirteen := (emitted r).2.1
  have pubRow := (emitted r).2.2.1
  have covRow := (emitted r).2.2.2
  have files : [13].mapM (fun n => (r.readTable (rows r n)).map Prod.fst) = some [1] := by
    simp [List.mapM_cons, thirteen, r.admitted.1]
  have pub : sectionAt r (rows r 14) = some (publish r) := by
    rewrite [pubRow]
    have read : r.codec.read (owner r) (fourteen r) = some (.sectionAt (publish r)) :=
      r.codec.read_emit (owner r) 14 r.thirteen (.sectionAt (publish r)) rfl
    rw [sectionAt, read] <;> rfl
  have cov : sectionAt r (rows r 15) = some (cover r) := by
    rewrite [covRow]
    have read : r.codec.read (owner r) (fifteen r) = some (.sectionAt (cover r)) :=
      r.codec.read_emit (owner r) 15 (fourteen r) (.sectionAt (cover r)) rfl
    rw [sectionAt, read] <;> rfl
  have p := (plan r).readback_exact 51 (written r).catalog (prior r) r.later (rows r)
    (fun row => (r.readTable row).map Prod.fst) (sectionAt r) files pub cov
  have fileAt : r.gates.b.reserve.window.position = (plan r).start + 1 := r.gates.b.position
  have pubAt : (r.gates.through 5 (by decide)).reserve.window.position =
      (plan r).publishAt := (r.gates.through 5 (by decide)).position
  have covAt : (r.gates.through 6 (by decide)).reserve.window.position =
      (plan r).endAt := (r.gates.through 6 (by decide)).position
  have slot : (plan r).id.through = 11 := rfl
  rewrite [← fileAt, ← pubAt, ← covAt, slot] at p
  have basis : book r =
      (plan r).finish (written r).catalog (prior r) r.later := rfl
  exact p.trans (congrArg (fun b : NativePublication.Tagged (List R) =>
    some (b.value.roots 11)) basis.symm)

/-- The suffix extension leaves the seal taken at eleven unchanged.
The readback uses the three reserved positions on the committed history. -/
theorem readback :
    Committed (SuccessorRun.through15 r.row r.first r.data (suffix r)) 2 15 ∧
    r.codec.read (owner r) (rows r 12) = some (.cut (48, «seal» r)) ∧
    (r.readTable (rows r 13)).map (fun e =>
      Repr.Catalog.publish (CheckpointMaterial.before r.material.oldDigest) 53 e.2) =
      some (MultiCatalog.live r.material.oldDigest r.material.fileDigest, .applied) ∧
    current r = some ((book r).value.roots 11) := by
<<<<<<< Updated upstream
  refine ⟨SuccessorRun.committed15 r.row r.first r.data (suffix r), ?_, r.admitted.2, ?_⟩
  · exact r.codec.read_emit (owner r) 12 r.eleven (.cut r.frozenTip) rfl
  · have files : [13].mapM (fun n => (r.readTable (rows r n)).map Prod.fst) = some [1] := by
      have step : r.readTable (rows r 13) = some (1, TableCommit.tailRecord r.material.fileDigest) :=
        r.admitted.1
      simp [List.mapM_cons, step]
    have pub : sectionAt r (rows r 14) = some (publish r) := by
      change sectionAt r (fourteen r) = _
      have read : r.codec.read (owner r) (fourteen r) = some (.sectionAt (publish r)) :=
        r.codec.read_emit (owner r) 14 r.thirteen (.sectionAt (publish r)) rfl
      rw [sectionAt, read] <;> rfl
    have cov : sectionAt r (rows r 15) = some (cover r) := by
      change sectionAt r (fifteen r) = _
      have read : r.codec.read (owner r) (fifteen r) = some (.sectionAt (cover r)) :=
        r.codec.read_emit (owner r) 15 (fourteen r) (.sectionAt (cover r)) rfl
      rw [sectionAt, read] <;> rfl
    unfold current
    rw [Reservation.next, Reservation.next, Reservation.next]
    exact RegisterObservation.registeredSlot (plan r) 51 (written r).catalog (prior r) r.later
      (rows r) (fun row => (r.readTable row).map Prod.fst) (sectionAt r)
      11 (book r) rfl rfl files pub cov
=======
  refine ⟨SuccessorRun.committed15 r.row r.first r.data (suffix r), ?_, ?_, current_read r⟩
  · have same : r.frozenTip = (48, «seal» r) := rfl
    rewrite [(emitted r).1, ← same]
    exact r.codec.read_emit (owner r) 12 r.eleven (.cut r.frozenTip) rfl
  · rewrite [(emitted r).2.1]
    exact r.admitted.2
>>>>>>> Stashed changes

/-- The frozen singleton group, the scoped commit and the retained entry agree.
The catalog in the selected tree needs no additional live-set premise. -/
theorem frozen_group :
    let group := FrozenGroup.entries 48
      (FrozenGroup.tail r.material.oldDigest r.material.fileDigest)
    r.gates.b.work.commit r.gates.b.reserve (CheckpointMaterial.before r.material.oldDigest)
      (group.bind List.head?) = r.readTable (rows r 13) ∧
    ((r.readTable (rows r 13)).map (fun e =>
      (Repr.Catalog.publish (CheckpointMaterial.before r.material.oldDigest) 53 e.2).1.live)) =
      some (CheckpointMaterial.required (catalog r)) ∧
    (candidate r).evidence.Installed HistoryA.hash []
      (SuccessorRun.through11 r.row r.first r.data (suffix r)) 11 (candidate r).ref.chain := by
  intro group
  have entry : r.readTable (rows r 13) = some (1, TableCommit.tailRecord r.material.fileDigest) := by
    rewrite [(emitted r).2.1]
    exact r.admitted.1
  refine ⟨(FrozenGroup.tail_commit r.material.oldDigest r.material.fileDigest r.gates.b.work r.gates.b.reserve).trans entry.symm,
    ?_, SuccessorRun.installed11 r.row r.first r.data (suffix r)⟩
  rw [entry] <;> rfl

def winner := (current r).bind fun slot => slot.winner

private theorem observed_pair (a b : Nat) (old current : List R) (u v : Checks)
    (hu : u.accepts = true) (hv : v.accepts = true)
    (before after : NativePublication.Tagged (List R))
    (seen : Option (RecoveredImage.Register (List R)))
    (start : before = (boundary a).finish old ⟨0, NativePublication.empty (List R)⟩ u)
    (finish : after = (single b).finish current before v)
    (read : seen = some (after.value.roots 11)) :
    (after.value.roots 6).winner = some old ∧
    (seen.bind fun slot => slot.winner) = some current := by
  rewrite [read, Option.bind_some, finish, start]
  have h := guarded_pair a b old current u v hu hv
  exact ⟨h.1, h.2.1⟩

theorem winners :
    ((book r).value.roots 6).winner = some (r.material.tag r.initial.id.digest) ∧
<<<<<<< Updated upstream
    winner r = some (written r).catalog := by
  have h := RegisterObservation.transitionFor r.initial.id.digest (base r).catalog
    (r.material.tag r.initial.id.digest) (written r).catalog r.earlier r.later
    r.earlyFences.accepts r.lateFences.accepts (prior r) (book r) rfl rfl
  exact ⟨h.2.2.2.2.1, RegisterObservation.readWinner (readback r).2.2.2 h.2.2.2.2.2⟩
=======
    winner r = some (written r).catalog :=
  observed_pair r.initial.id.digest (base r).catalog (r.material.tag r.initial.id.digest)
    (written r).catalog r.earlier r.later r.earlyFences.accepts r.lateFences.accepts
    (prior r) (book r) (current r) rfl rfl (current_read r)
>>>>>>> Stashed changes

def earlierObject : Object Nat (List R) (Header (List R)) :=
  let s := SuccessorRun.through15 r.row r.first r.data (suffix r)
  let h : Header (List R) :=
    ⟨6, 46, min r.gates.firstMark 6, r.material.tag r.initial.id.digest, []⟩
  let ref : RootRef Nat (List R) :=
    ⟨r.material.db, 6, chainTo HistoryA.hash [] (s.log 1) 6, r.material.digest h, h.mask⟩
  ⟨⟨ref, .sealed 1, 0⟩, none, h⟩

variable [DecidableEq R]

def initialStore :=
  barrier (fun _ => none) (earlierObject r).witness.ref (earlierObject r) [] [] []

def durable (pending : List (UploadedSuccessor.Upload R)) :=
  barrier (initialStore r) (candidate r).ref (object r) [] [] pending

theorem retained (pending : List (UploadedSuccessor.Upload R)) :
    durable r pending (earlierObject r).witness.ref = some (earlierObject r) ∧
    durable r pending (candidate r).ref = some (object r) := by
  have pair := successive (fun _ => none) (earlierObject r).witness.ref (candidate r).ref
    (earlierObject r) (object r) [] [] [] [] pending (by simp)
  have different : (earlierObject r).witness.ref ≠ (candidate r).ref := by
    intro same
    exact (by decide : (6 : Nat) ≠ 11)
      (congrArg (fun ref : RootRef Nat (List R) => ref.through) same)
  exact ⟨pair.2.2 different (by simp), pair.2.1⟩

variable (pending : List (UploadedSuccessor.Upload R)) (keys : List (RootRef Nat (List R)))
  (policy : RootPolicy Nat (List R)) (noRoot : List R)

def disk := receiver ((winner r).bind (RegisterObservation.carried (object r) none))
  (durable r pending) keys

/-- The scoped unpinned register supplies the pointer. The receiver still
needs the full key and the policy must admit the actual cut evidence. -/
theorem transfer_iff
    (admits : policy.admits r.material.db (candidate r).evidence 11 («seal» r).chain)
    (named : r.material.digest (written r) ≠ noRoot) :
    Transfer (disk r pending keys) policy r.material.digest noRoot (candidate r) (object r) ↔
      (candidate r).ref ∈ keys := by
  have checked : (candidate r).Checked policy :=
    ⟨Nat.le_min.mpr ⟨r.material.observed, r.material.bounded⟩, Nat.min_le_right _ _, admits⟩
  have rule := uploaded_transfer (candidate := candidate r) (obj := object r) (hash := r.material.digest)
    ((winner r).bind (RegisterObservation.carried (object r) none)) keys (initialStore r)
    [] [] pending (by simp) checked named checked (show policy.ValidLoss none from trivial) rfl rfl
  have selected : (winner r).bind (RegisterObservation.carried (object r) none) =
      some (candidate r).ref := by
    rw [(winners r).2]
    simp [RegisterObservation.carried, object]
  exact ⟨fun ht => (rule.mp ht).2, fun mem => rule.mpr ⟨selected, mem⟩⟩

theorem opened {P : Type} (codec : Codec P) (a b : P)
    (admits : policy.admits r.material.db (candidate r).evidence 11 («seal» r).chain)
    (named : r.material.digest (written r) ≠ noRoot) (received : (candidate r).ref ∈ keys)
    (lineage floor : Nat) (held : floor ≤ 11)
    (trees : Nat → Option (CheckpointPages Nat)) (objects : Nat → Nat → Option Bytes)
    (access : Nat → Repr.Catalog.Cold.Storage)
    (pages : trees lineage = some (checkpointPages r.material.hash r.material.enc (catalog r)))
    (old : r.material.oldDigest = r.material.hash (codec.encode a))
    (fresh : r.material.fileDigest = r.material.hash (codec.encode b))
    (first : objects lineage 1 = some (codec.encode a))
    (second : objects lineage 2 = some (codec.encode b))
    (direct : ∀ f ∈ CheckpointMaterial.required (catalog r),
      Repr.Catalog.Cold.follow (access lineage) r.material.db 0 f = .opened f) :
    Opens (disk r pending keys) policy r.material.digest noRoot (candidate r)
      (RootOpening.directRead (access lineage) r.material.db
        (RootOpening.fromRegister r.material.project r.material.hash r.material.enc codec.decode
          r.material.db 11 (base r).mask floor (winner r) (trees lineage) (objects lineage)))
      (catalog r, [a, b]) := by
  have transfer := (transfer_iff r pending keys policy noRoot admits named).2 received
  exact MultiCatalog.open_pair (codec := codec) (a := a) (b := b) (db := r.material.db)
    (old := r.material.oldDigest) (tail := r.material.fileDigest)
    (hash := r.material.hash) (enc := r.material.enc) (floor := floor) (mask := (base r).mask)
    r.material.project lineage trees objects access transfer rfl rfl rfl held rfl rfl
    (winner r) (winners r).2 (r.material.roundtrip _) pages old fresh first second
    (direct (CheckpointMaterial.predecessor r.material.oldDigest) List.mem_cons_self)
    (direct (TableCommit.tailFile r.material.fileDigest) (List.mem_cons_of_mem _ List.mem_cons_self))

/-- A reader already holding the earlier reference can still read the shared
base under its own transfer, floor and access snapshot after the second edit. -/
theorem held_boundary {P : Type} (codec : Codec P) (a : P) (floor : Nat)
    (held : floor ≤ 6) (files : Nat → Option Bytes) (access : Repr.Catalog.Cold.Storage)
    (d : RootDisk Nat (List R) (Header (List R)))
    (transfer : Transfer d policy r.material.digest noRoot
      (earlierObject r).witness (earlierObject r))
    (old : r.material.oldDigest = r.material.hash (codec.encode a))
    (kept : files 1 = some (codec.encode a))
    (direct : Repr.Catalog.Cold.follow access r.material.db 0 r.initial.file =
      .opened r.initial.file) :
    Opens d policy r.material.digest noRoot (earlierObject r).witness
      (RootOpening.directRead access r.material.db
        (RootOpening.openAt r.material.tag r.material.hash r.material.enc codec.decode
          r.material.db 6 (min r.gates.firstMark 6) floor ((book r).value.roots 6).winner
          (checkpointPages r.material.hash r.material.enc r.initial.pages) files))
      (r.initial.pages, [a]) := by
  have read := RootOpening.read_written (tag := r.material.tag) (hash := r.material.hash)
    (enc := r.material.enc) (decode := codec.decode) (files := files)
    (h := (earlierObject r).bytes) (db := r.material.db) (through := 6)
    (mask := min r.gates.firstMark 6) (t := r.initial.pages) (f := r.initial.file)
    (bytes := codec.encode a) (winner := ((book r).value.roots 6).winner)
    rfl rfl (Nat.min_le_right _ _) held (winners r).1 rfl rfl rfl old kept (codec.decode_encode a)
  have one : CheckpointMaterial.required r.initial.pages = [r.initial.file] := rfl
  apply transfer.opened
  simp [RootOpening.directRead, read, one, direct]

/-- Fix the receiver, winning slot and catalog pages. Only the current
lineage supplies the base. Another lineage may still hold both objects. -/
theorem refused {P : Type} (decode : Bytes → Option P)
    (transfer : Transfer (disk r pending keys) policy r.material.digest noRoot
      (candidate r) (object r))
    (lineage mask floor : Nat) (objects : Nat → Nat → Option Bytes)
    (access : Nat → Repr.Catalog.Cold.Storage)
    (lost : (base r).mask ≠ mask ∨ objects lineage 1 = none ∨
      ∃ bytes, objects lineage 1 = some bytes ∧ r.material.hash bytes ≠ r.material.oldDigest) :
    RootOpening.selected (disk r pending keys) (candidate r).ref
      (RootOpening.directRead (access lineage) r.material.db
        (RootOpening.fromRegister r.material.project r.material.hash r.material.enc decode
          r.material.db 11 mask floor (winner r)
          (some (checkpointPages r.material.hash r.material.enc (catalog r)))
          (objects lineage))) = none := by
  have restored := pages_roundtrip r.material.hash r.material.enc (catalog r)
  unfold rootDigest at restored
  have required : CheckpointMaterial.required (catalog r) =
      [CheckpointMaterial.predecessor r.material.oldDigest, TableCommit.tailFile r.material.fileDigest] :=
    MultiCatalog.required_eq _ _ _
  have bad : RootOpening.openRegistered r.material.hash r.material.enc decode r.material.db
      11 mask floor ((winner r).map r.material.project)
      (checkpointPages r.material.hash r.material.enc (catalog r)) (objects lineage)
      ⟨11, 51, (base r).mask, r.material.project (written r).catalog, []⟩ = none := by
    rcases lost with stale | missing | ⟨bytes, found, wrong⟩
    · exact RootOpening.stale_mask (tag := id) (h := (⟨11, 51, (base r).mask,
        r.material.project (written r).catalog, []⟩ : Header Nat)) stale
    · simp [RootOpening.openRegistered, RootOpening.openAt, restored, required,
        RootOpening.readFile, CheckpointMaterial.predecessor, missing]
    · simp [RootOpening.openRegistered, RootOpening.openAt, restored, required,
        RootOpening.readFile, CheckpointMaterial.predecessor, found, wrong]
  have result : RootOpening.fromRegister r.material.project r.material.hash r.material.enc decode
      r.material.db 11 mask floor (winner r)
      (some (checkpointPages r.material.hash r.material.enc (catalog r)))
      (objects lineage) (written r) = none := by
    unfold RootOpening.fromRegister
    rw [ite_eq_left (winners r).2]
    exact bad
  unfold RootOpening.selected
  rw [transfer.selected]
  simp only [Option.bind_some, RootOpening.directRead, object, result, Option.bind_none]

#print axioms refused
#print axioms frozen_group
#print axioms guarded
#print axioms held_boundary
#print axioms readback
#print axioms winners
#print axioms retained
#print axioms transfer_iff
#print axioms opened

end

end RTDB.System.Multi.MultiRoot
