import RTDB.System.Multi.TwoFile
import RTDB.System.Multi.FrozenClock
import RTDB.System.Multi.MultiRoot

set_option autoImplicit false

namespace RTDB.System.Multi

open RecoveredImage
open NativeControl (Slot)
open CheckpointMaterial (Tree Payload)
open TableCommit (tailRecord)

noncomputable section
set_option maxRecDepth 8192
set_option maxHeartbeats 4000000

variable {V A E : Type}

namespace Incorporation

def ordinaryImage (old digest : Nat) : Material :=
  ⟨⟨MultiCatalog.live old digest, []⟩, [], []⟩

/-- The issued table record is the singleton frozen group.
Neither the comparison file nor its input list enters the fold. -/
theorem ordinary (r : ProducedSuffix.L0 (Slot V)) (src : Source (Slot V) V A) :
    let old := r.material.oldDigest
    let digest := r.material.fileDigest
    (FrozenGroup.entries 48 (FrozenGroup.tail old digest)).bind List.head? =
      r.readTable r.thirteen ∧
    Ordered src 11 (prior old) (controls 51 53 (tailRecord digest)) [13]
      (ordinaryImage old digest) := by
  intro old digest
  constructor
  · rw [FrozenGroup.tail_group, r.admitted.1] <;> rfl
  · apply four_ordered (before := prior old) src 11 51 53 (tailRecord digest) rfl
    have admission := r.admitted.2
    rw [r.admitted.1] at admission
    have applied : Repr.Catalog.publish (CheckpointMaterial.before old) 53
        (tailRecord digest) = (MultiCatalog.live old digest, .applied) :=
      Option.some.inj admission
    simp only [prior, change, Repr.Catalog.step, applied] <;> rfl

end Incorporation

namespace ResidualReplay

open Incorporation (ordinaryImage controls firstGroup)

/-- The historical directory is a correspondence object. Compact files do
not reveal the original requests. The suffix fold includes failures and all
ledger passes, including those of controls with no application writes. -/
theorem ordinary (r : ProducedSuffix.L0 (Slot V)) (src : Source (Slot V) V A)
    (xs : List (Chunk V A)) (count : xs.flatten.length = 8)
    (initial : materialize src xs = some emptyMaterial)
    (floor target : Nat) (bytes : List (Slot V)) (frames : List (Core.Framed V))
    (rest : List (Chunk V A)) (kept : floor ≤ 11) (terminal : 11 + bytes.length = target)
    (present : bytes = frames.map some)
    (opened : pageFrames src.basis src.openFrame 11 bytes = some frames)
    (links : linkedA 11 frames = true)
    (parsed : frames.mapM (src.codec.read src.basis) =
      some (controls 51 53 (tailRecord r.material.fileDigest) ++ rest.flatten)) :
    let old := r.material.oldDigest
    let digest := r.material.fileDigest
    let covered := xs ++ [firstGroup old]
    let base := (ordinaryImage old digest, directory (Core.Resolve.Retained.project (events covered)))
    covered.flatten.length = 11 ∧
    resume src linkedA floor 11 target 51 53 (tailRecord digest) base bytes =
      full src (covered ++ (controls 51 53 (tailRecord digest) :: rest)) ∧
    replay src base ([.control 53 (.material (.catalog (.publication (tailRecord digest))))] ::
      rest) = none := by
  intro old digest covered base
  refine ⟨by simp [covered, List.flatten_append, count, firstGroup], ?_, ?_⟩
  · exact (residual src linkedA floor 11 target 51 53 (tailRecord digest) base bytes
      (tail := rest) kept terminal present opened links parsed).trans
        ((Incorporation.ordinary r src).2.restart
          (Incorporation.through_eleven src xs initial old) rest)
  · apply duplicate src 53 (tailRecord digest) base rest
    change ((53, tailRecord digest) :: (CheckpointMaterial.before old).applied).any
      (fun p => p.2 == tailRecord digest) = true
    simp

end ResidualReplay

namespace TwoFile

open ControlOpening (Cold Section)
open RTDB.Repr.Catalog.Pages (Bytes)

def expected (hash : Bytes → Nat) (enc : CheckpointMaterial.Encoding) (t : Tree)
    (digest : Nat) : List Section :=
  let id := CheckpointMaterial.identity hash enc t
  [.own 48, .table 1 (tailRecord digest), .root (.publish id 51), .root (.cover id 14)]

/-- Check the typed declarations before consuming their material projection.
A crossed coverage reference would otherwise also be a material noop.
Only the four retained records are read here. -/
def read (version : E → Nat) (hash : Bytes → Nat) (enc : CheckpointMaterial.Encoding)
    (c : Cold V) (e : NativeControl.Encoding V)
    (openFrame : Nat → Slot V → Option (FrameCoordinates × Core.Framed V))
    (floor : Nat) (media : Option (Tree × List (Payload A E))) (bytes : List (Slot V)) :
    Option (Payload A E) := do
  let (t, _) ← media
  let [_,q] := CheckpointMaterial.required t | none
  if c.db = t.metadata.1 ∧ c.epoch = 2 ∧
      NativeReplay.sections c e bytes = some (expected hash enc t q.digest) then
    let [] ← ResidualReplay.readPage HistoryA.basis openFrame (c.reader (A := A) e)
      linkedA floor 11 15 51 53 (tailRecord q.digest) bytes | none
    openFiles version media
  else none

open MultiRoot (rows catalog fourteen fifteen publish cover)
open NativeControl (frame)
open ControlOpening (paired)

variable (r : ProducedSuffix.L0 (Slot V)) (e : NativeControl.Encoding V)

def bytes := [rows r 12, rows r 13, rows r 14, rows r 15]

/-- Sender-side projection, prior to retirement. The receipt of this exact
slice is separate from authentication of any retained frame. -/
def stored (n : Nat) : Option (ControlOpening.Entry V) := do
  let f ← rows r n
  let (_, body) ← MultiRoot.owner r n
  return paired r.material.db 2 f body

def surviving := NativeReplay.receive r.material.db 11 ([12,13,14,15].map (stored r))

theorem trimmed (f : Core.Framed V) (past : f.pos ≤ 11) :
    (surviving r).openEntry f = none := by
  simp [surviving, NativeReplay.receive, Nat.not_lt_of_ge past]

private theorem declaration (c : Cold V) (n : Nat) (prev : Slot V)
    (body : ProducedSuffix.Control (Slot V))
    (seen : c.openEntry (frame e n prev body) =
      some (paired c.db c.epoch (frame e n prev body) body)) :
    NativeReplay.openedSection c e (some (frame e n prev body)) =
      some (ControlOpening.project body) := by
  change ((c.openEntry (frame e n prev body)).bind
    (ControlOpening.select c.db c.epoch e (frame e n prev body))) = _
  rw [seen, Option.bind_some]
  apply (ControlOpening.selected ..).mpr
  refine ⟨rfl, rfl, rfl, rfl, ?_⟩
  cases body <;> rfl

variable (openFrame : Nat → Slot V → Option (FrameCoordinates × Core.Framed V))

/-- The declarations and material items come from the same four typed
entries. The full seal is not reconstructed by the cold decoder. -/
theorem controls (same : r.codec = NativeControl.codec e)
    (auth : ∀ n, 12 ≤ n → n ≤ 15 → ∀ f, rows r n = some f →
      openFrame n (some f) = some (HistoryA.basis.coordinates, f))
    (floor : Nat) (kept : floor ≤ 11) :
    NativeReplay.sections (surviving r) e (bytes r) =
      some (expected r.material.hash r.material.enc (catalog r) r.material.fileDigest) ∧
    ResidualReplay.readPage HistoryA.basis openFrame ((surviving r).reader (A := A) e)
      linkedA floor 11 15 51 53 (tailRecord r.material.fileDigest) (bytes r) = some [] := by
  let a := frame e 12 r.eleven (.cut r.frozenTip)
  let b := frame e 13 r.twelve (.table r.gates.b.entry)
  let d := frame e 14 r.thirteen (.sectionAt (publish r))
  let f := frame e 15 (fourteen r) (.sectionAt (cover r))
  have s12 : r.twelve = some a := by rw [ProducedSuffix.L0.twelve, same] <;> rfl
  have s13 : r.thirteen = some b := by rw [ProducedSuffix.L0.thirteen, same] <;> rfl
  have s14 : fourteen r = some d := by rw [fourteen, same] <;> rfl
  have s15 : fifteen r = some f := by rw [fifteen, same] <;> rfl
  have sent : bytes r = [a,b,d,f].map some := by
    change [r.twelve,r.thirteen,fourteen r,fifteen r] = _
    rw [s12,s13,s14,s15] <;> rfl
  let c := surviving r
  have oa : c.openEntry a = some (paired c.db c.epoch a (.cut r.frozenTip)) := by
    change r.twelve.bind (fun x => some (paired c.db c.epoch x (.cut r.frozenTip))) = _
    rw [s12] <;> rfl
  have ob : c.openEntry b = some (paired c.db c.epoch b (.table r.gates.b.entry)) := by
    change r.thirteen.bind (fun x => some (paired c.db c.epoch x (.table r.gates.b.entry))) = _
    rw [s13] <;> rfl
  have od : c.openEntry d = some (paired c.db c.epoch d (.sectionAt (publish r))) := by
    change (fourteen r).bind (fun x => some (paired c.db c.epoch x (.sectionAt (publish r)))) = _
    rw [s14] <;> rfl
  have ofr : c.openEntry f = some (paired c.db c.epoch f (.sectionAt (cover r))) := by
    change (fifteen r).bind (fun x => some (paired c.db c.epoch x (.sectionAt (cover r)))) = _
    rw [s15] <;> rfl
  constructor
  · rw [sent]
    have x := declaration e c 12 r.eleven (.cut r.frozenTip) oa
    have y := declaration e c 13 r.twelve (.table r.gates.b.entry) ob
    have z := declaration e c 14 r.thirteen (.sectionAt (publish r)) od
    have w := declaration e c 15 (fourteen r) (.sectionAt (cover r)) ofr
    change NativeReplay.sections c e [some a,some b,some d,some f] = _
    unfold a b d f
    simp only [NativeReplay.sections, List.mapM_cons, x, y, z, w] <;> rfl
  · apply ResidualReplay.read_four HistoryA.basis openFrame (c.reader (A := A) e) linkedA
      floor 11 15 51 53 (tailRecord r.material.fileDigest) (bytes r) kept rfl sent
    · rw [sent]
      change [(some a, 12), (some b, 13), (some d, 14), (some f, 15)].mapM
        (openSlot HistoryA.basis openFrame) = some [a,b,d,f]
      have one (n : Nat) (lo : 12 ≤ n) (hi : n ≤ 15) (x : Core.Framed V)
          (pos : x.pos = n) (slot : rows r n = some x)
          (mapped : (HistoryA.basis.version n).isSome = true) :
          openSlot HistoryA.basis openFrame (some x, n) = some x := by
        simp [openSlot, auth n lo hi x slot, pos, mapped]
      simp [List.mapM_cons, one 12 (by decide) (by decide) a rfl s12 rfl,
        one 13 (by decide) (by decide) b rfl s13 rfl,
        one 14 (by decide) (by decide) d rfl s14 rfl,
        one 15 (by decide) (by decide) f rfl s15 rfl]
    · unfold f
      rw [s14]
      unfold d
      rw [s13]
      unfold b
      rw [s12]
      unfold a ProducedSuffix.L0.eleven
      rw [same] <;> rfl
    · have x := ControlOpening.read (A := A) c e 12 52 r.eleven (.cut r.frozenTip) oa rfl
      have y := ControlOpening.read (A := A) c e 13 53 r.twelve (.table r.gates.b.entry) ob rfl
      have z := ControlOpening.read (A := A) c e 14 54 r.thirteen (.sectionAt (publish r)) od rfl
      have w := ControlOpening.read (A := A) c e 15 55 (fourteen r) (.sectionAt (cover r)) ofr rfl
      change [a,b,d,f].mapM ((c.reader (A := A) e).read HistoryA.basis) = _
      unfold a b d f
      simp only [List.mapM_cons, x, y, z, w] <;> rfl

/-- Use the very remainder delivered by the retained reader, then continue
with arbitrary later chunks. Only this proof uses the pre-trim history. -/
theorem restart (same : r.codec = NativeControl.codec e)
    (auth : ∀ n, 12 ≤ n → n ≤ 15 → ∀ f, rows r n = some f →
      openFrame n (some f) = some (HistoryA.basis.coordinates, f))
    (floor : Nat) (kept : floor ≤ 11)
    (src : Source (Slot V) V A) (xs : List (Chunk V A))
    (initial : materialize src xs = some emptyMaterial) (later : List (Chunk V A)) :
    let old := r.material.oldDigest
    let digest := r.material.fileDigest
    let covered := xs ++ [Incorporation.firstGroup old]
    let base := (Incorporation.ordinaryImage old digest,
      directory (Core.Resolve.Retained.project (events covered)))
    (ResidualReplay.readPage HistoryA.basis openFrame ((surviving r).reader (A := A) e)
      linkedA floor 11 15 51 53 (tailRecord digest) (bytes r)).bind
      (fun rest => replay src base (rest :: later)) =
        full src (covered ++ (Incorporation.controls 51 53 (tailRecord digest) :: later)) := by
  intro old digest covered base
  rw [(controls (A := A) r e openFrame same auth floor kept).2]
  exact (Incorporation.ordinary r src).2.restart
    (Incorporation.through_eleven src xs initial old) later

/-- Substituting the earlier reference changes no material instruction.
The typed check still rejects it, even with both files present. -/
theorem crossed (version : E → Nat) (a b : Payload A E) (c : Cold V)
    (floor : Nat) (records : List (Slot V))
    (wrong : NativeReplay.sections c e records =
      some [.own 48, .table 1 (tailRecord r.material.fileDigest), .root (publish r),
        .root (.cover (MultiRoot.plan r).id 10)]) :
    read version r.material.hash r.material.enc c e openFrame floor
      (some (catalog r, [a,b])) records = none := by
  have mismatch : NativeReplay.sections c e records ≠
      some (expected r.material.hash r.material.enc (catalog r) r.material.fileDigest) := by
    rw [wrong]
    intro eq
    change some [Section.own 48, .table 1 (tailRecord r.material.fileDigest),
      .root (publish r), .root (.cover (MultiRoot.plan r).id 10)] =
      some [.own 48, .table 1 (tailRecord r.material.fileDigest),
        .root (publish r), .root (.cover (MultiRoot.plan r).id 14)] at eq
    cases eq
  let t := catalog r
  let digest := r.material.fileDigest
  change (if c.db = t.metadata.1 ∧ c.epoch = 2 ∧ NativeReplay.sections c e records =
      some (expected r.material.hash r.material.enc t digest) then
    (ResidualReplay.readPage HistoryA.basis openFrame (c.reader (A := A) e) linkedA
      floor 11 15 51 53 (tailRecord digest) records).bind (fun
      | [] => openFiles version (some (t,[a,b]))
      | _ => none)
    else none) = none
  exact ite_eq_right (fun ok => mismatch ok.2.2)

open _root_.Logkeeper.Composition
open RTDB.Log.RootStore (RootPolicy RootRef)

variable [DecidableEq (Slot V)]
  {disk : Log.RootStore.RootDisk Nat (List (Slot V)) (Header (List (Slot V)))}
  {policy : RootPolicy Nat (List (Slot V))} {noRoot : List (Slot V)}

/-- Specialize to the candidate whose evidence refers to this very prefix.
MultiRoot.opened supplies the typed transfer and both object reads. -/
theorem cold (version : E → Nat)
    {reader : Header (List (Slot V)) → Option (Tree × List (Payload A E))}
    {a b : Payload A E}
    (media : Log.RootStore.Opens disk policy r.material.digest noRoot (MultiRoot.candidate r)
      reader (catalog r, [a,b]))
    (same : r.codec = NativeControl.codec e)
    (auth : ∀ n, 12 ≤ n → n ≤ 15 → ∀ f, rows r n = some f →
      openFrame n (some f) = some (HistoryA.basis.coordinates, f))
    (floor : Nat) (kept : floor ≤ 11) :
    let selected := RootOpening.selected disk (MultiRoot.candidate r).ref reader
    read version r.material.hash r.material.enc (surviving r) e openFrame floor selected (bytes r) =
      openFiles version selected := by
  dsimp only
  rw [MultiCatalog.selected_pair media]
  obtain ⟨declarations, consumed⟩ := controls (A := A) r e openFrame same auth floor kept
  let t := catalog r
  let digest := r.material.fileDigest
  let c := surviving r
  change (if c.db = t.metadata.1 ∧ c.epoch = 2 ∧ NativeReplay.sections c e (bytes r) =
      some (expected r.material.hash r.material.enc t digest) then
    (ResidualReplay.readPage HistoryA.basis openFrame (c.reader (A := A) e) linkedA
      floor 11 15 51 53 (tailRecord digest) (bytes r)).bind (fun
      | [] => openFiles version (some (t,[a,b]))
      | _ => none)
    else none) = _
  have accepted : c.db = t.metadata.1 ∧ c.epoch = 2 ∧ NativeReplay.sections c e (bytes r) =
      some (expected r.material.hash r.material.enc t digest) := ⟨rfl, rfl, declarations⟩
  rw [ite_eq_left accepted]
  unfold c digest
  rw [consumed] <;> rfl

open RTDB.Repr.Catalog.Pages (Codec CheckpointPages checkpointPages)
open MultiRoot (candidate written winner)

/-- The clock projection has a concrete positive instance of the range
check. A clock alone supplies no application documents or retry bodies.
The transfer, selected pair and empty remainder are all derived. -/
theorem clock (pending : List (UploadedSuccessor.Upload (Slot V)))
    (keys : List (RootRef Nat (List (Slot V)))) (codec : Codec FrozenClock.Clock)
    (admits : policy.admits r.material.db (candidate r).evidence 11 (MultiRoot.«seal» r).chain)
    (named : r.material.digest (written r) ≠ noRoot) (received : (candidate r).ref ∈ keys)
    (lineage floor : Nat) (held : floor ≤ 11)
    (trees : Nat → Option (CheckpointPages Nat)) (objects : Nat → Nat → Option Bytes)
    (access : Nat → Repr.Catalog.Cold.Storage)
    (pages : trees lineage = some (checkpointPages r.material.hash r.material.enc (catalog r)))
    (old : r.material.oldDigest = r.material.hash (codec.encode FrozenClock.first))
    (fresh : r.material.fileDigest = r.material.hash (codec.encode FrozenClock.second))
    (first : objects lineage 1 = some (codec.encode FrozenClock.first))
    (second : objects lineage 2 = some (codec.encode FrozenClock.second))
    (direct : ∀ f ∈ CheckpointMaterial.required (catalog r),
      Repr.Catalog.Cold.follow (access lineage) r.material.db 0 f = .opened f)
    (same : r.codec = NativeControl.codec e)
    (auth : ∀ n, 12 ≤ n → n ≤ 15 → ∀ f, rows r n = some f →
      openFrame n (some f) = some (HistoryA.basis.coordinates, f)) :
    read Prod.fst r.material.hash r.material.enc (surviving r) e openFrame floor
      (RootOpening.selected (MultiRoot.disk r pending keys) (candidate r).ref
        (RootOpening.directRead (access lineage) r.material.db
          (RootOpening.fromRegister r.material.project r.material.hash r.material.enc codec.decode
            r.material.db 11 (MultiRoot.base r).mask floor (winner r) (trees lineage)
            (objects lineage)))) (bytes r) =
        some (⟨none, [], FrozenPredecessor.afterB.live⟩ : FrozenClock.Clock) := by
  have media := MultiRoot.opened r pending keys policy noRoot codec FrozenClock.first
    FrozenClock.second admits named received lineage floor held trees objects access pages old fresh
    first second direct
  exact (cold r e openFrame Prod.fst media same auth floor held).trans
    (FrozenClock.replay r media).2

end TwoFile

end

end RTDB.System.Multi
