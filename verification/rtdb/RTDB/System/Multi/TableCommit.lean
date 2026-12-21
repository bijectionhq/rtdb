import RTDB.System.Multi.CheckpointMaterial
import RTDB.System.Multi.FlushSettlement
import RTDB.System.Multi.FrozenPredecessor
import RTDB.System.Multi.PublicationCodec
import RTDB.System.Multi.RootPublication
import RTDB.System.Multi.SecondFlush
import RTDB.System.Multi.ServingReservation

set_option autoImplicit false

namespace RTDB.System.Multi.TableCommit

open RootPublication (Reservation margin margin_equality)
open CheckpointMaterial
open RTDB.Repr.Catalog (File Publication TableCat)

noncomputable section
set_option maxRecDepth 8192

abbrev Entry := Nat × Publication

/-- Positions of packed batches, including decision metadata.
The fresh name, descriptor identity and digest come from the storage projection.
An empty tail cannot supply a file. -/
def cutUpload (table name digest descriptor flushed : Nat) (hi : Option Nat)
    (positions : List Nat) : Option Entry := do
  let upper ← hi
  let first ← positions.head?
  let last ← positions.getLast?
  guard (flushed < first ∧ last = upper)
  let file : File := ⟨name, digest, descriptor, first, last, true⟩
  return (table, ⟨upper, [], some ⟨flushed, upper⟩, [file], none, none⟩)

theorem absent (table name digest descriptor flushed : Nat) (hi : Option Nat) :
    cutUpload table name digest descriptor flushed hi [] = none := by
  cases hi <;> rfl

def boundaryUpload (digest : Nat) :=
  cutUpload FrozenPredecessor.table 1 digest 1 0 FrozenPredecessor.selected.throughTx
    FrozenPredecessor.positions

theorem boundary_uploaded (digest : Nat) :
    boundaryUpload digest = some (1, boundaryOutput digest) := by
  unfold boundaryUpload
  rw [FrozenPredecessor.positions_eq, FrozenPredecessor.selected_eq, FrozenPredecessor.table_eq]
  rfl

/-- The second L0 extends the tail without taking an input.
The packed image in CheckpointMaterial also replaces the old file. -/
def tailUpload (old digest : Nat) :=
  cutUpload FrozenPredecessor.table 2 digest 2 (before old).flushed (some 48)
    FrozenPredecessor.tailPositions

def tailFile (digest : Nat) : File := ⟨2, digest, 2, 48, 48, true⟩

def packedFile (digest : Nat) : File := ⟨2, digest, 2, 42, 48, true⟩

def tailRecord (digest : Nat) : Publication :=
  ⟨48, [], some ⟨46, 48⟩, [tailFile digest], none, none⟩

theorem tail_uploaded (old digest : Nat) :
    tailUpload old digest = some (1, tailRecord digest) := by
  unfold tailUpload
  rw [FrozenPredecessor.tailPositions_eq, FrozenPredecessor.table_eq]
  rfl

theorem different_live_sets (old tail packed : Nat) :
    (Repr.Catalog.publish (before old) 53 (tailRecord tail)).2 = .applied ∧
    (Repr.Catalog.publish (before old) 53 (tailRecord tail)).1.live =
      [predecessor old, tailFile tail] ∧
    (Repr.Catalog.publish (before old) 53 (output (packedFile packed))).1.live =
      [packedFile packed] ∧
    tailUpload old tail ≠ some (1, output (packedFile packed)) := by
  rw [tail_uploaded]
  exact ⟨rfl, rfl, rfl, fun h => absurd
    (congrArg Publication.inputs (Prod.mk.inj (Option.some.inj h)).2)
    (by decide : ([] : List Nat) ≠ [1])⟩

/-- The selected original-file branch has no intervening erase to absorb.
A refusal here leaves remasking or replanning to the caller. -/
def planTables (catalog : TableCat) (version : Nat) (upload : Option Entry) : Option Entry := do
  let entry ← upload
  match Repr.Catalog.decide catalog version entry.2 with
  | .applied => some entry
  | .alreadyApplied | .refused _ => none

/-- Metadata and catalog tokens represent Arc identity, even for equal contents.
The tip token identifies the cut variant and its seal, distinct from the LSN.
Faithful sampling of both snapshots is an environment premise.
Token equality alone cannot detect two stale observations. -/
structure Basis where
  cutAt : Nat
  tip : Nat
  «meta» : Nat
  catalog : Nat
  erase : List (Nat × Nat)
  deriving DecidableEq

structure Scope where
  db : Compose.DatabaseId
  basis : Basis
  issued : Nat
  deriving DecidableEq

/-- Completed effects in the projection of one upload. -/
inductive Effect where
  | put (file : File)
  | claim (through name : Nat)
  | keyring (name : Nat)
  deriving DecidableEq

abbrev Receipt := Scope × Effect

def effects (scope : Scope) (through : Nat) (file : File) : List Receipt :=
  [(scope, .put file), (scope, .claim through file.name), (scope, .keyring file.name)]

def prepare (scope : Scope) (through : Nat) (done : List Receipt) (plan : Option Entry) : Option Entry := do
  let entry ← plan
  match entry.2.outputs with
  | [file] => if done = effects scope through file then some entry else none
  | _ => none

/-- Only the nonempty group path. No entry means no append authority here.
Version alignment uses the selected stream's offset of forty. -/
def commitTables {ack : Nat} (r : Reservation 2 ack)
    {db : Compose.DatabaseId} {current : ServingAuthority.Current}
    (_grant : ServingAuthority.Eligible current db ⟨0, 2⟩ 2)
    (basis : Basis) (pending : Option Basis) (issued checked : Nat)
    (catalog : TableCat) (done : List Receipt) (upload : Option Entry) : Option Entry :=
  if pending = some basis ∧ margin issued checked = true then
    prepare ⟨db, basis, issued⟩ (basis.cutAt - 1) done (planTables catalog (r.window.position + 40) upload)
  else none

/-- Environmental observations on the unchanged-cut branch.
The cut immediately follows the frozen tip, even if the group starts later. -/
structure Work (through : Nat) (file : File) where
  db : Compose.DatabaseId
  current : ServingAuthority.Current
  grant : ServingAuthority.Eligible current db ⟨0, 2⟩ 2
  basis : Basis
  cut : basis.cutAt = through + 1
  pending : Option Basis
  same : pending = some basis
  issued : Nat
  done : List Receipt
  recorded : done = effects ⟨db, basis, issued⟩ through file
  checked : Nat
  ordered : issued ≤ checked
  finite : issued + 900000000 < 2 ^ 63
  timely : checked + 300000000 < issued + 900000000

variable {through ack : Nat} {file : File}

/-- Construct the successful model history with a stable basis and the three
ordered effects. Realizing this history in a store remains an IO obligation. -/
def Work.ofSamples (db : Compose.DatabaseId) (current : ServingAuthority.Current)
    (grant : ServingAuthority.Eligible current db ⟨0, 2⟩ 2)
    (tip metadata catalog : Nat) (mark : List (Nat × Nat)) (issued checked : Nat)
    (ordered : issued ≤ checked) (finite : issued + 900000000 < 2 ^ 63)
    (timely : checked + 300000000 < issued + 900000000) : Work through file :=
  let captured : Basis := ⟨through + 1, tip, metadata, catalog, mark⟩
  ⟨db, current, grant, captured, rfl, some captured, rfl, issued,
    effects ⟨db, captured, issued⟩ through file, rfl, checked, ordered, finite, timely⟩

def Work.scope (w : Work through file) : Scope := ⟨w.db, w.basis, w.issued⟩

theorem Work.margin_ok (w : Work through file) : margin w.issued w.checked = true :=
  decide_eq_true (by have := w.finite; have := w.timely; omega)

def Work.commit (w : Work through file) (r : Reservation 2 ack)
    (catalog : TableCat) (upload : Option Entry) :=
  commitTables r w.grant w.basis w.pending w.issued w.checked catalog w.done upload

theorem Work.prepared (w : Work through file) (r : Reservation 2 ack)
    (catalog : TableCat) (upload : Option Entry) :
    w.commit r catalog upload =
      prepare w.scope through (effects w.scope through file) (planTables catalog (ack + 1 + 40) upload) := by
  unfold Work.commit commitTables
  rw [ite_eq_left (And.intro w.same w.margin_ok), w.cut, Nat.add_sub_cancel, w.recorded, r.next] <;> rfl

theorem Work.blocked (w : Work through file) (r : Reservation 2 ack)
    (catalog : TableCat) (upload : Option Entry) (other : Option Basis)
    (moved : other ≠ some w.basis) :
    commitTables r w.grant w.basis other w.issued w.checked catalog w.done upload = none ∧
    commitTables r w.grant w.basis w.pending w.issued (w.issued + 600000000)
      catalog w.done upload = none := by
  simp [commitTables, moved, margin_equality]

structure First (digest : Nat) where
  work : Work 6 (predecessor digest)

variable {digest old : Nat}

def First.reserve (_x : First digest) : Reservation 2 8 :=
  FlushSettlement.reserve FrozenPredecessor.writer 0 FrozenPredecessor.writer_serving
    FrozenPredecessor.writer_tip

def First.entry (_x : First digest) : Entry := (1, boundaryOutput digest)
def First.issued (x : First digest) := x.work.issued
def First.checked (x : First digest) := x.work.checked

theorem First.margin_ok (x : First digest) : margin x.issued x.checked = true := x.work.margin_ok
theorem First.position (x : First digest) : x.reserve.window.position = 9 := x.reserve.next

theorem First.live (x : First digest) (s : ServingAuthority.Samples)
    (grant : s.grants 9 = x.work.current)
    (seat : s.occupant 9 x.work.db ⟨0, 2⟩ 2 = FrozenPredecessor.writer) :
    ServingAuthority.Live s x.work.db 0 := by
  constructor
  · simpa only [Nat.add_zero, grant] using x.work.grant
  · simpa only [Nat.add_zero, seat] using FrozenPredecessor.writer_serving
  · simpa only [Nat.add_zero, seat] using FrozenPredecessor.writer_tip

theorem First.committed (x : First digest) :
    x.work.commit x.reserve {} (boundaryUpload digest) = some x.entry := by
  rw [Work.prepared, boundary_uploaded]
  change (if effects x.work.scope 6 (predecessor digest) = effects x.work.scope 6 (predecessor digest)
    then some x.entry else none) = some x.entry
  exact ite_eq_left rfl

variable {R : Type}

def First.slotNine (x : First digest) (codec : ProducedSuffix.Codec R) (data : R) : R :=
  codec.putTable x.reserve.window.position data x.entry.1 x.entry.2

theorem First.slotNine_eq (x : First digest) (codec : ProducedSuffix.Codec R) (data : R) :
    x.slotNine codec data = codec.putTable 9 data 1 (boundaryOutput digest) := by
  rw [First.slotNine, x.position] <;> rfl

theorem First.read_slotNine (x : First digest) (codec : ProducedSuffix.Codec R) (data : R)
    (owner : Nat → Option (R × ProducedSuffix.Control R))
    (retained : owner 9 = some (data, .table x.entry)) :
    codec.read owner (x.slotNine codec data) =
      (x.work.commit x.reserve {} (boundaryUpload digest)).map ProducedSuffix.Control.table := by
  rw [First.slotNine, x.position, x.committed]
  exact codec.read_emit owner 9 data (.table x.entry) retained

theorem First.admitted (x : First digest) :
    (x.work.commit x.reserve {} (boundaryUpload digest)).map (fun e =>
      Repr.Catalog.publish {} (x.reserve.window.position + 40) e.2) =
        some (before digest, .applied) := by
  rw [x.committed, x.position] <;> rfl

/-- Use the very writer that emitted the boundary and then B.
The batch control carries the cut's transaction version, not B's version. -/
theorem First.locked (x : First digest) :
    x.reserve.writer.rs.cut =
      some ⟨FrozenPredecessor.selected.stop, FrozenPredecessor.recovered.stamp, true⟩ ∧
    (Schedule.step Schedule.fixed x.reserve.writer (.file .batches)).frames.getLast?.map
      (fun f => (f.lsn, (f.shift FrozenPredecessor.source.basis.offset).kind)) =
        some (x.reserve.window.position, .publish .batches x.entry.2.base) ∧
    x.work.commit x.reserve {} (boundaryUpload digest) = some x.entry := by
  obtain ⟨_, _, _, cut, kept, _, _, _, frame⟩ := FrozenPredecessor.pending
  rw [FrozenPredecessor.nextSlot_eq] at frame
  rw [x.position]
  exact ⟨kept.trans cut, frame, x.committed⟩

theorem incomplete_custody (s : Scope) (through : Nat) (file : File) (table : Nat) (pub : Publication)
    (one : pub.outputs = [file]) :
    prepare s through [(s, .put file)] (some (table, pub)) = none ∧
    prepare s through [(s, .put file), (s, .claim through file.name)] (some (table, pub)) = none := by
  simp [prepare, one, effects]

theorem foreign_custody (s other : Scope) (different : other.db ≠ s.db)
    (n : Nat) (f : File) (plan : Option Entry) :
    prepare s n (effects other n f) plan = none := by
  have mismatch (g : File) : effects other n f ≠ effects s n g := by
    intro h
    exact different (congrArg Scope.db (congrArg Prod.fst (List.cons.inj h).1))
  cases plan with
  | none => rfl
  | some e =>
    cases h : e.2.outputs with
    | nil => simp [prepare, h]
    | cons g rest => cases rest <;> simp [prepare, h, mismatch]

theorem erase_during_upload (digest : Nat) :
    Repr.Catalog.decide { erased := [47] } 49 (boundaryOutput digest) =
      .refused (.erasedSincePlan 47) ∧
    planTables { erased := [47] } 49 (boundaryUpload digest) = none := by
  rw [boundary_uploaded]
  exact ⟨rfl, rfl⟩

/-- Vary one observation at a time after selecting the same frozen batches. -/
theorem First.separation (x : First digest) :
    let w := x.work
    let attempt := fun pending checked done =>
      commitTables x.reserve w.grant w.basis pending w.issued checked {} done (boundaryUpload digest)
    attempt w.pending w.checked w.done = some x.entry ∧
    attempt w.pending w.checked [] = none ∧
    attempt w.pending (w.issued + 600000000) w.done = none ∧
    attempt (some { w.basis with catalog := w.basis.catalog + 1 }) w.checked w.done = none ∧
    attempt (some { w.basis with erase := (0, 1) :: w.basis.erase }) w.checked w.done = none := by
  let w := x.work
  have moved : some { w.basis with catalog := w.basis.catalog + 1 } ≠ some w.basis := by
    intro h
    exact Nat.succ_ne_self _ (congrArg Basis.catalog (Option.some.inj h))
  have stale : some { w.basis with erase := (0, 1) :: w.basis.erase } ≠ some w.basis := by
    intro h
    exact Nat.succ_ne_self _ (congrArg (fun b => b.erase.length) (Option.some.inj h))
  have pair := w.blocked x.reserve {} (boundaryUpload digest) _ moved
  refine ⟨x.committed, ?_, pair.2, pair.1, (w.blocked x.reserve {} (boundaryUpload digest) _ stale).1⟩
  simp only [commitTables, ite_eq_left (And.intro x.work.same x.work.margin_ok), x.position,
    boundary_uploaded] <;> rfl

/-- The selected table projection after the two ordinary admissions.
Physical eleven seals the prefix, while version 48 bounds the frozen batches. -/
def l0Hot (old digest : Nat) :=
  Repr.Catalog.applyPublication (before old) 53 (tailRecord digest)

theorem l0_live (old digest : Nat) :
    (l0Hot old digest).live = [predecessor old, tailFile digest] := rfl

theorem packed_excluded (old digest packed : Nat) :
    predecessor old ∈ (l0Hot old digest).live ∧
    predecessor old ∉ (hot old (packedFile packed)).live ∧
    (l0Hot old digest).live ≠ (hot old (packedFile packed)).live := by
  have kept : predecessor old ∈ (l0Hot old digest).live := by rw [l0_live]; exact .head _
  have gone : predecessor old ∉ (hot old (packedFile packed)).live := by
    change predecessor old ∉ [packedFile packed]
    simp [predecessor, packedFile]
  exact ⟨kept, gone, fun same => gone (same ▸ kept)⟩

def frozenUpload (old digest : Nat) :=
  let hi := SecondFlush.beginCut SecondFlush.tip
  let batches := FrozenPredecessor.frozen SecondFlush.live ⟨SecondFlush.tip.lsn, hi⟩
  cutUpload FrozenPredecessor.table 2 digest 2 (before old).flushed hi (batches.map Prod.fst)

theorem frozen_tail (old digest : Nat) :
    frozenUpload old digest = tailUpload old digest := by
  simp only [frozenUpload, tailUpload]
  rw [SecondFlush.completed.2.2.1, SecondFlush.no_completion.2.2.1,
    FrozenPredecessor.tailPositions_eq] <;> rfl

/-- Only scoped work on the fresh file is required.
The seat, cut and transaction frontier come from the promoted writer. -/
structure L0 (old digest : Nat) where
  work : Work 11 (tailFile digest)

def L0.reserve (_x : L0 old digest) : Reservation 2 12 :=
  FlushSettlement.reserve (Schedule.advance SecondFlush.promoted .cut) 4 rfl rfl

def L0.entry (_x : L0 old digest) : Entry := (1, tailRecord digest)
def L0.issued (x : L0 old digest) := x.work.issued
def L0.checked (x : L0 old digest) := x.work.checked

theorem L0.margin_ok (x : L0 old digest) : margin x.issued x.checked = true := x.work.margin_ok
theorem L0.position (x : L0 old digest) : x.reserve.window.position = 13 := x.reserve.next

theorem L0.committed (x : L0 old digest) :
    x.work.commit x.reserve (before old) (frozenUpload old digest) = some x.entry := by
  rw [Work.prepared, frozen_tail, tail_uploaded]
  change (if effects x.work.scope 11 (tailFile digest) = effects x.work.scope 11 (tailFile digest)
    then some x.entry else none) = some x.entry
  exact ite_eq_left rfl

set_option maxHeartbeats 8000000 in
theorem L0.locked (x : L0 old digest) :
    x.reserve.writer.rs.cut = some ⟨11, SecondFlush.tip.stamp, false⟩ ∧
    (Schedule.step Schedule.fixed x.reserve.writer (.file .batches)).frames.getLast?.map
      (fun f => (f.lsn, (f.shift FrozenPredecessor.source.basis.offset).kind)) =
        some (x.reserve.window.position, .publish .batches x.entry.2.base) ∧
    x.work.commit x.reserve (before old) (frozenUpload old digest) = some x.entry :=
  ⟨rfl, rfl, x.committed⟩

theorem L0.admitted (x : L0 old digest) :
    (x.work.commit x.reserve (before old) (frozenUpload old digest)).map (fun e =>
      Repr.Catalog.publish (before old) (x.reserve.window.position + 40) e.2) =
        some (l0Hot old digest, .applied) := by
  rw [x.committed, x.position] <;> rfl

theorem L0.separation (x : L0 old digest) (packed : Nat) :
    let w := x.work
    let attempt := fun pending checked done =>
      commitTables x.reserve w.grant w.basis pending w.issued checked (before old) done
        (frozenUpload old digest)
    attempt w.pending w.checked w.done = some x.entry ∧
    attempt none w.checked w.done = none ∧
    attempt w.pending (w.issued + 600000000) w.done = none ∧
    attempt w.pending w.checked (effects w.scope 11 (packedFile packed)) = none := by
  have stop := x.work.blocked x.reserve (before old) (frozenUpload old digest) none (by simp)
  refine ⟨x.committed, stop.1, stop.2, ?_⟩
  simp only [commitTables, ite_eq_left (And.intro x.work.same x.work.margin_ok),
    x.work.cut, x.position, frozen_tail, tail_uploaded]
  change (if effects x.work.scope 11 (packedFile packed) = effects x.work.scope 11 (tailFile digest)
    then some x.entry else none) = none
  apply ite_eq_right
  intro same
  have eq := (List.cons.inj same).1
  have files : Effect.put (packedFile packed) = Effect.put (tailFile digest) := congrArg Prod.snd eq
  have file := Effect.put.inj files
  exact (by decide : (42 : Nat) ≠ 48) (congrArg File.first file)

/-- The maintained packed rewrite uses the retained file as an explicit input.
It requires its own write and keyring evidence. -/
def repack (old tailDigest digest : Nat) : Option Entry := do
  let (table, tail) ← tailUpload old tailDigest
  match (before old).live, tail.outputs with
  | [prior], [fresh] =>
    let file := { fresh with first := prior.first, digest := digest }
    return (table, { tail with base := 11 + 40, inputs := [prior.name], outputs := [file] })
  | _, _ => none

structure Second (old digest : Nat) where
  work : Work 11 (packedFile digest)
  tailDigest : Nat
  writer : Schedule.W
  serving : writer.phase = .serving
  tip : writer.rs.lsn = 12
  frozen : writer.rs.cut = some ⟨11, writer.rs.stamp, false⟩
  completed : writer.rs.stamp.row + 40 = 48

def Second.reserve (x : Second old digest) : Reservation 2 12 :=
  FlushSettlement.reserve x.writer 4 x.serving x.tip

def Second.entry (_x : Second old digest) : Entry := (1, output (packedFile digest))
def Second.issued (x : Second old digest) := x.work.issued
def Second.checked (x : Second old digest) := x.work.checked

theorem Second.margin_ok (x : Second old digest) : margin x.issued x.checked = true := x.work.margin_ok
theorem Second.position (x : Second old digest) : x.reserve.window.position = 13 := x.reserve.next

theorem Second.committed (x : Second old digest) :
    x.work.commit x.reserve (before old) (repack old x.tailDigest digest) = some x.entry := by
  rw [Work.prepared]
  unfold repack
  rw [tail_uploaded]
  change (if effects x.work.scope 11 (packedFile digest) = effects x.work.scope 11 (packedFile digest)
    then some x.entry else none) = some x.entry
  exact ite_eq_left rfl

end

end RTDB.System.Multi.TableCommit
