import Logkeeper.PublishedCustody
import RTDB.System.Multi.RootAppend
import RTDB.System.Multi.RegisterObservation
import RTDB.System.Multi.RootOpening

set_option autoImplicit false

namespace RTDB.System.Multi.UploadedSuccessor

open _root_.Logkeeper.Composition _root_.Logkeeper.Composition.Published
open _root_.Logkeeper.Ideal (chainTo)
open RTDB.Repr.Catalog.Pages
open CheckpointMaterial
open PublishedSuccessor (Input Decoded)
open RecoveredImage (Header)

noncomputable section

set_option maxRecDepth 8192
set_option maxHeartbeats 500000

variable {R : Type} (x : Input R)

/-- The predecessor upload uses the sealed log and its own masking observation.
This constructs storage only. It grants no right to select or retire this cut. -/
def predecessorObject (mark₆ : Nat) : Object Nat (List R) (Header (List R)) :=
  let s := SuccessorRun.through15 x.row x.first x.data x.suffix
  let h : Header (List R) := ⟨6, 46, min mark₆ 6, x.tag x.old, []⟩
  let ref : RootRef Nat (List R) :=
    ⟨x.db, 6, chainTo HistoryA.hash [] (s.log 1) 6, x.digest h, h.mask⟩
  ⟨⟨ref, .sealed 1, 0⟩, none, h⟩

/-- File names are local to the original database in this single-lineage
projection. The receiver starts empty even when the upload completed. -/
def files (bytes : Bytes) (keys : List (Nat × Nat)) (name : Nat) : Option Bytes :=
  receiveMany (barrier (fun _ => none) (x.db, x.file.name) bytes [] [] []) keys (x.db, name)

theorem file_delivery (bytes : Bytes) (keys : List (Nat × Nat)) :
    files x bytes keys x.file.name =
      if (x.db, x.file.name) ∈ keys then some bytes else none :=
  delivered_barrier (fun _ => none) (x.db, x.file.name) bytes [] [] [] (by simp) keys

variable [DecidableEq R]

abbrev Upload (R : Type) := RootRef Nat (List R) × Object Nat (List R) (Header (List R))

def firstStore (mark₆ : Nat) :=
  let old := predecessorObject x mark₆
  barrier (fun _ => none) old.witness.ref old [] [] []

def durable (mark₆ : Nat) (pending : List (Upload R)) :=
  barrier (firstStore x mark₆) x.candidate.ref x.object [] [] pending

theorem retained (mark₆ : Nat) (pending : List (Upload R)) :
    let old := predecessorObject x mark₆
    durable x mark₆ pending old.witness.ref = some old ∧
    durable x mark₆ pending x.candidate.ref = some x.object := by
  intro old
  have pair := successive (fun _ => none) old.witness.ref x.candidate.ref old x.object
    [] [] [] [] pending (by simp)
  have different : old.witness.ref ≠ x.candidate.ref := by
    intro same
    have pos := congrArg (fun r : RootRef Nat (List R) => r.through) same
    exact (by decide : (6 : Nat) ≠ 11) pos
  exact ⟨pair.2.2 different (by simp), pair.2.1⟩

/-- Evaluate the slot on the observed register. Its defining equation is
independent of how the publication journal produced that register. -/
private def selectedCatalog (book : NativePublication.Tagged (List R)) :=
  (book.value.roots 11).winner

def winner := selectedCatalog (RegisterObservation.book x)

omit [DecidableEq R] in
theorem winner_eq : winner x = ((RegisterObservation.book x).value.roots 11).winner :=
  let slot (book : NativePublication.Tagged (List R)) :
      selectedCatalog book = (book.value.roots 11).winner := rfl
  slot (RegisterObservation.book x)

def disk (mark₆ : Nat) (pending : List (Upload R))
    (resolve : List R → Option (RootRef Nat (List R))) (keys : List (RootRef Nat (List R))) :=
  receiver ((winner x).bind resolve) (durable x mark₆ pending) keys

variable (mark₆ : Nat) (pending : List (Upload R))
  (resolve : List R → Option (RootRef Nat (List R))) (keys : List (RootRef Nat (List R)))
  (policy : RootPolicy Nat (List R)) (noRoot : List R)

/-- The guarded boundary edit resolves the stored header through six.
An independently admitted request can use another basis at this same
reference. Supplying the later header at eleven cannot satisfy it. -/
theorem first_transfer (fences : RootAppend.Fences x.earlier)
    (request : RootWitness Nat (List R)) (valid : request.Checked policy)
    (same : (predecessorObject x mark₆).witness.ref = request.ref)
    (stored : (predecessorObject x mark₆).witness.Checked policy)
    (named : request.ref.root ≠ noRoot)
    (bound : resolve (x.tag x.old) = some request.ref) :
    let old := predecessorObject x mark₆
    let d := receiver ((x.prior.value.roots 6).winner.bind resolve) (firstStore x mark₆) keys
    (Transfer d policy x.digest noRoot request old ↔ request.ref ∈ keys) ∧
      ¬ Transfer d policy x.digest noRoot request x.object := by
  intro old d
  have won : (x.prior.value.roots 6).winner = some (x.tag x.old) := by
    rw [Input.prior, RootPublication.Plan.finish, ite_eq_left fences.accepts]
    exact RootPublication.winner (p := RootPublication.boundary x.old)
      (prior := ⟨0, NativePublication.empty (List R)⟩) (catalog := x.tag x.old)
      (by decide : 0 ≤ 2) rfl rfl (by decide : 6 ≤ 8)
  have selected : (x.prior.value.roots 6).winner.bind resolve = some request.ref := by
    rw [won]
    exact bound
  have rule := uploaded_transfer (candidate := request) (obj := old) (hash := x.digest)
    ((x.prior.value.roots 6).winner.bind resolve) keys (fun _ => none) [] [] [] (by simp)
    valid named stored (show policy.ValidLoss none from trivial) rfl same
  refine ⟨⟨fun ht => (rule.mp ht).2, fun mem => rule.mpr ⟨selected, mem⟩⟩, ?_⟩
  intro wrong
  have eq := same.trans wrong.lookup_exact.2.1.symm
  exact (by decide : (6 : Nat) ≠ 11) (congrArg (fun r : RootRef Nat (List R) => r.through) eq)


/-- The resolver is scoped to the current register observation. Even an
exact catalog readback leaves delivery as an independent condition. -/
theorem transfer_iff (h : Decoded x)
    (bound : resolve x.written.catalog = some x.candidate.ref)
    (admits : policy.admits x.db x.candidate.evidence 11 x.seal.chain)
    (named : x.digest x.written ≠ noRoot) :
    Transfer (disk x mark₆ pending resolve keys) policy x.digest noRoot x.candidate x.object ↔
      x.candidate.ref ∈ keys := by
  have checked : x.candidate.Checked policy := ⟨h.mask, Nat.min_le_right x.mark 11, admits⟩
  have rule := uploaded_transfer (candidate := x.candidate) (obj := x.object) (hash := x.digest)
    ((winner x).bind resolve) keys (firstStore x mark₆) [] [] pending (by simp)
    checked named checked (show policy.ValidLoss none from trivial) rfl rfl
  have selected : (winner x).bind resolve = some x.candidate.ref := by
    rw [winner_eq]
    exact RegisterObservation.selected x h resolve bound
  exact ⟨fun ht => (rule.mp ht).2, fun mem => rule.mpr ⟨selected, mem⟩⟩

/-- put_root_object_leased samples last_masking before certification.
Only its clipping at the frozen tip is visible. This sample is independent
of erase-ledger refresh. A projected section cannot attest the original
sample, full RootPublish equality or standalone native entry framing. -/
theorem mask_sample {d : RootDisk Nat (List R) (Header (List R))}
    (transfer : Transfer d policy x.digest noRoot x.candidate x.object)
    (sample : Nat) :
    (d.1.map (fun ref => ref.lastMasking) = some (min sample 11) ∧
      (lookup d x.candidate.ref).map (fun got => got.bytes.mask) = some (min sample 11) ↔
      min x.mark 11 = min sample 11) ∧
    (min x.mark 11 ≠ min sample 11 →
      ∀ other : RootWitness Nat (List R), other.ref.lastMasking = min sample 11 →
        ¬ RootWitness.Completed policy x.digest noRoot other x.object.witness
          x.object.loss x.object.fetch) := by
  have pointer := ((selected_iff _ _ _ _).mp transfer.selected).1
  constructor
  · rw [pointer, transfer.lookup_exact.1]
    change (some (min x.mark 11) = some (min sample 11) ∧
      some (min x.mark 11) = some (min sample 11)) ↔ _
    simp
  · intro changed other sampled
    exact transfer.reject_scope (.inr (.inl (fun eq => changed (eq.symm.trans sampled))))


/-- Same selected header, same pages, same required file upload. Vary only
completed file deliveries. The decoder sees bytes from the fresh receiver.
Page survival and the physical hold are independent of root transfer. -/
theorem open_received {P : Type} (h : Decoded x)
    (bound : resolve x.written.catalog = some x.candidate.ref)
    (admits : policy.admits x.db x.candidate.evidence 11 x.seal.chain)
    (named : x.digest x.written ≠ noRoot) (received : x.candidate.ref ∈ keys)
    (floor : Nat) (held : floor ≤ 11) (bytes : Bytes) (matchesFile : x.fileDigest = x.hash bytes)
    (decode : Bytes → Option P) (p : P) (decoded : decode bytes = some p)
    (delivered : List (Nat × Nat)) :
    let d := disk x mark₆ pending resolve keys
    let t := tree x.db 11 1 x.file
    let read := RootOpening.openAt x.tag x.hash x.enc decode x.db 11 x.base.mask floor
      (winner x) (checkpointPages x.hash x.enc t) (files x bytes delivered)
    Transfer d policy x.digest noRoot x.candidate x.object ∧
    ((x.db, x.file.name) ∈ delivered →
      Opens d policy x.digest noRoot x.candidate read (t, [p])) ∧
    ((x.db, x.file.name) ∉ delivered → RootOpening.selected d x.candidate.ref read = none) := by
  intro d t read
  have transfer := (transfer_iff x mark₆ pending resolve keys policy noRoot h bound admits named).2 received
  have won := (winner_eq x).trans (RegisterObservation.transition x h).2.2.2.2.2
  have copy := file_delivery x bytes delivered
  refine ⟨transfer, ?_, ?_⟩
  · intro present
    rw [ite_eq_left present] at copy
    exact RootOpening.opened_exact (tag := x.tag) (hash := x.hash) (enc := x.enc)
      (h := x.written) (t := t) (f := x.file) (files := files x bytes delivered)
      (decode := decode) (floor := floor) transfer rfl rfl rfl rfl (fun _ => rfl)
      rfl rfl held won rfl rfl rfl matchesFile copy decoded
  · intro absent
    rw [ite_eq_right absent] at copy
    have missing : read x.written = none :=
      (RootOpening.required_missing (t := t) (f := x.file) (files := files x bytes delivered)
        (tag := x.tag) (hash := x.hash) (enc := x.enc) (decode := decode)
        (db := x.db) (through := 11) (mask := x.base.mask) (floor := floor)
        (winner := winner x) (h := x.written) rfl copy (0, 0) none).1
    unfold RootOpening.selected
    have found : select d x.candidate.ref x.candidate.ref = some x.object := transfer.selected
    rw [found]
    exact missing

/-- Refetch at the observed scope with the optional sealed pin. Read
independently supplied page and file media, not a reconstruction from the
winner. The surviving page bundle must correspond to this exact tree.
A different generation at the right file name fails on digest mismatch.
Equal digests alone do not identify a generation. -/
theorem surviving_media {P : Type} (h : Decoded x)
    (sample : _root_.Logkeeper.RegisterObservation.Scope Nat) (pin : Option (List R))
    (current : sample = RegisterObservation.scope x)
    (pinned : pin = none ∨ pin = some x.candidate.ref.root)
    (admits : policy.admits x.db x.candidate.evidence 11 x.seal.chain)
    (named : x.digest x.written ≠ noRoot) (received : x.candidate.ref ∈ keys)
    (floor : Nat) (held : floor ≤ 11) (decode : Bytes → Option P)
    (pages : Option (CheckpointPages Nat)) (objects : Nat → Option Bytes) :
    let pointer := _root_.Logkeeper.RegisterObservation.observe
      (RegisterObservation.scope x) sample (winner x)
      (fun _ => RegisterObservation.carried x.object pin) x.candidate.ref
    let d := receiver pointer (durable x mark₆ pending) keys
    let t := tree x.db 11 1 x.file
    let read := fun header => pages.bind fun media =>
      RootOpening.openAt x.tag x.hash x.enc decode x.db 11 x.base.mask floor
        (winner x) media objects header
    Transfer d policy x.digest noRoot x.candidate x.object ∧
    (pages = none → RootOpening.selected d x.candidate.ref read = none) ∧
    (pages = some (checkpointPages x.hash x.enc t) →
      ∀ bytes, objects x.file.name = some bytes →
        (x.hash bytes ≠ x.file.digest → RootOpening.selected d x.candidate.ref read = none) ∧
        (x.hash bytes = x.file.digest → ∀ p, decode bytes = some p →
          Opens d policy x.digest noRoot x.candidate read (t, [p]))) := by
  intro pointer d t read
  have transfer : Transfer d policy x.digest noRoot x.candidate x.object := by
    unfold d pointer
    rw [winner_eq]
    exact (RegisterObservation.refetch x h sample pin policy noRoot admits named
      (firstStore x mark₆) [] [] pending (by simp) keys).2 ⟨current, pinned, received⟩
  have selected : RootOpening.selected d x.candidate.ref read = read x.written := by
    unfold RootOpening.selected
    rw [transfer.selected] <;> rfl
  refine ⟨transfer, ?_, ?_⟩
  · intro missing
    rw [selected]
    simp [read, missing]
  intro present bytes found
  have one : required t = [x.file] := rfl
  constructor
  · intro stale
    have restored := pages_roundtrip x.hash x.enc t
    unfold rootDigest at restored
    rw [selected]
    simp [read, present, RootOpening.openAt, restored, one, RootOpening.readFile, found, stale]
  · intro digest p decoded
    have won := (winner_eq x).trans (RegisterObservation.transition x h).2.2.2.2.2
    apply transfer.opened
    unfold read
    rw [present]
    exact RootOpening.read_written (tag := x.tag) (hash := x.hash) (enc := x.enc)
      (h := x.written) (t := t) (f := x.file) (files := objects) (decode := decode)
      (db := x.db) (through := 11) (mask := x.base.mask) (floor := floor)
      rfl rfl (Nat.min_le_right x.mark 11) held won rfl rfl one digest.symm found decoded

end

end RTDB.System.Multi.UploadedSuccessor
