import RTDB.System.Multi.UploadedSuccessor

set_option autoImplicit false

namespace RTDB.System.Multi.NativeCustody

open _root_.Logkeeper.Composition
open RTDB.Log.RootStore (RootPolicy RootRef RootWitness)
open RTDB.Repr.Catalog.Pages
open CheckpointMaterial RootOpening
open RecoveredImage (Header)

set_option maxRecDepth 8192
set_option maxHeartbeats 8000000

variable {D P : Type} [DecidableEq D]
  {disk : Log.RootStore.RootDisk Nat D (Header D)} {policy : RootPolicy Nat D}
  {digest : Header D → D} {noRoot : D} {candidate : RootWitness Nat D}
  {obj : Log.RootStore.Object Nat D (Header D)}
  {tag : Nat → D} {hash : Bytes → Nat} {enc : Encoding}
  {decode : Bytes → Option P} {db through mask floor : Nat} {winner : Option D}
  {pages : CheckpointPages Nat} {files : Nat → Option Bytes}

/-- Upgrade the received file to the direct reader on that very receiver.
Only the tag of the returned top page needs a round trip. The full winner
comparison precedes projection, and a pending successor blocks direct use. -/
theorem registered_open {t : Tree} {p : P} {f : Repr.Catalog.File}
    (transfer : Log.RootStore.Transfer disk policy digest noRoot candidate obj)
    (received : Log.RootStore.Opens disk policy digest noRoot candidate
      (openAt tag hash enc decode db through mask floor winner pages files) (t, [p]))
    (project : D → Nat) (roundtrip : project (tag (hash pages.top)) = hash pages.top)
    (access : Repr.Catalog.Cold.Storage) (one : required t = [f]) :
    Log.RootStore.Opens disk policy digest noRoot candidate
      (directRead access db (fromRegister project hash enc decode db through mask floor
        winner (some pages) files)) (t, [p]) ↔
      Repr.Catalog.Cold.follow access db 0 f = .opened f := by
  have read := transfer.read_iff.mp received
  change openAt tag hash enc decode db through mask floor winner pages files obj.bytes =
    some (t, [p]) at read
  unfold openAt at read
  split at read
  next ok =>
    obtain ⟨cut, current, bounded, held, won, named⟩ := ok
    have mapped : project obj.bytes.catalog = hash pages.top :=
      (congrArg project named.symm).trans roundtrip
    have projected : fromRegister project hash enc decode db through mask floor winner
        (some pages) files obj.bytes = some (t, [p]) := by
      unfold fromRegister
      rw [ite_eq_left won]
      rw [Option.bind_some]
      unfold openRegistered openAt
      split
      · exact read
      next denied =>
        exact False.elim (denied ⟨cut, current, bounded, held, by rw [won] <;> rfl, mapped.symm⟩)
    rw [transfer.read_iff]
    by_cases allowed : Repr.Catalog.Cold.follow access db 0 f = .opened f <;>
      simp [directRead, projected, one, allowed]
  · contradiction

/-- With the receiver held fixed, even a collision in the projected name
cannot admit a different full winner. No second choice of object is possible. -/
theorem catalog_conflict (transfer : Log.RootStore.Transfer disk policy digest noRoot candidate obj)
    (project : D → Nat) (rival : D) (collision : project rival = project obj.bytes.catalog)
    (distinct : rival ≠ obj.bytes.catalog)
    (access : Repr.Catalog.Cold.Storage) (hash : Bytes → Nat) (enc : Encoding)
    (decode : Bytes → Option P) (db through mask floor : Nat)
    (pages : CheckpointPages Nat) (files : Nat → Option Bytes) :
    (some rival).map project = some (project obj.bytes.catalog) ∧
    ∀ result, ¬ Log.RootStore.Opens disk policy digest noRoot candidate
      (directRead access db (fromRegister project hash enc decode db through mask floor
        (some rival) (some pages) files)) result := by
  refine ⟨congrArg some collision, ?_⟩
  intro result opened
  have read := transfer.read_iff.mp opened
  simp [directRead, fromRegister, distinct] at read

/-- The second cut of the two-barrier upload. The receipt consumer can use
selected_ready or selected_retry directly. Neither a header binding nor
a separate premise identifying the winning register slot is required. -/
theorem successor {R : Type} [DecidableEq R] (x : PublishedSuccessor.Input R)
    (mark₆ : Nat) (pending : List (UploadedSuccessor.Upload R))
    (resolve : List R → Option (RootRef Nat (List R))) (keys : List (RootRef Nat (List R)))
    (policy : RootPolicy Nat (List R)) (noRoot : List R) (h : PublishedSuccessor.Decoded x)
    (bound : resolve x.written.catalog = some x.candidate.ref)
    (admits : policy.admits x.db x.candidate.evidence 11 x.seal.chain)
    (named : x.digest x.written ≠ noRoot) (received : x.candidate.ref ∈ keys)
    (floor : Nat) (held : floor ≤ 11) (bytes : Bytes) (matchesFile : x.fileDigest = x.hash bytes)
    (decode : Bytes → Option P) (p : P) (decoded : decode bytes = some p)
    (delivered : List (Nat × Nat)) (present : (x.db, x.file.name) ∈ delivered)
    (access : Repr.Catalog.Cold.Storage) :
    let t := tree x.db 11 1 x.file
    let d := UploadedSuccessor.disk x mark₆ pending resolve keys
    let reader := directRead access x.db (fromRegister x.project x.hash x.enc decode x.db 11
      x.base.mask floor (UploadedSuccessor.winner x) (some (checkpointPages x.hash x.enc t))
      (UploadedSuccessor.files x bytes delivered))
    Log.RootStore.Opens d policy x.digest noRoot x.candidate reader (t, [p]) ↔
      Repr.Catalog.Cold.follow access x.db 0 x.file = .opened x.file := by
  intro t d reader
  obtain ⟨transfer, opened, _⟩ := UploadedSuccessor.open_received x mark₆ pending resolve keys
    policy noRoot h bound admits named received floor held bytes matchesFile decode p decoded delivered
  exact registered_open (f := x.file) transfer (opened present) x.project h.projected access rfl

/-- Use the fresh held head at upload and the current register read at
opening. No resolver, decoder result on the selected object, or positive
access verdict is supplied. The file codec applies to the uploaded bytes. -/
theorem sampled_ready {R : Type} [DecidableEq R] (x : PublishedSuccessor.Input R)
    (mark₆ : Nat) (pending : List (UploadedSuccessor.Upload R))
    (keys : List (RootRef Nat (List R)))
    (policy : RootPolicy Nat (List R)) (noRoot : List R) (h : PublishedSuccessor.Decoded x)
    (freshHead : RTDB.Log.RootObservation.Scope Nat → Option Nat)
    (atPut : freshHead (RegisterObservation.putScope x) = some x.mark)
    (sample : RTDB.Log.RootObservation.Scope Nat)
    (same : sample = RegisterObservation.scope x)
    (pin : Option (List R)) (pinned : pin = none ∨ pin = some x.candidate.ref.root)
    (admits : policy.admits x.db x.candidate.evidence 11 x.seal.chain)
    (named : x.digest x.written ≠ noRoot) (received : x.candidate.ref ∈ keys)
    (floor : Nat) (held : floor ≤ 11) (bytes : Bytes) (matchesFile : x.fileDigest = x.hash bytes)
    (decode : Bytes → Option P) (p : P) (decoded : decode bytes = some p)
    (delivered : List (Nat × Nat)) (present : (x.db, x.file.name) ∈ delivered)
    (access : Repr.Catalog.Cold.Storage)
    (permitted : access.permitted x.file.name = true)
    (direct : access.successor x.db x.file.name = none)
    (descriptor : access.metadata x.file.name = some x.file.descriptor) :
    let t := tree x.db 11 1 x.file
    let d := UploadedSuccessor.disk x mark₆ pending (RegisterObservation.resolveAt x sample pin) keys
    let reader := directRead access x.db (fromRegister x.project x.hash x.enc decode x.db 11
      x.base.mask floor (UploadedSuccessor.winner x) (some (checkpointPages x.hash x.enc t))
      (UploadedSuccessor.files x bytes delivered))
    (freshHead (RegisterObservation.putScope x)).map (fun n => min n 11) =
      some x.candidate.ref.lastMasking ∧
    ready (selected d x.candidate.ref reader) = some p ∧
    Log.RootStore.Transfer d policy x.digest noRoot x.candidate x.object ∧
    Log.RootStore.Opens d policy x.digest noRoot x.candidate reader (t, [p]) := by
  intro t d reader
  obtain ⟨_, _, clipped, marker, resolved⟩ :=
    RegisterObservation.sampled x h freshHead atPut sample same pin pinned
  have terminal : Repr.Catalog.Cold.follow access x.db 0 x.file = .opened x.file := by
    simp [Repr.Catalog.Cold.follow, permitted, direct, Repr.Catalog.Cold.terminal, descriptor]
  have opened := (successor x mark₆ pending (RegisterObservation.resolveAt x sample pin) keys
    policy noRoot h resolved admits named received floor held bytes matchesFile decode p decoded
    delivered present access).2 terminal
  have transfer := (UploadedSuccessor.transfer_iff x mark₆ pending
    (RegisterObservation.resolveAt x sample pin) keys policy noRoot h resolved admits named).2 received
  exact ⟨clipped.trans (congrArg some marker), selected_ready opened, transfer, opened⟩

end RTDB.System.Multi.NativeCustody
