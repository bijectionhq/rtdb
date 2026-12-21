import RTDB.System.Multi.SecondFlush
import RTDB.System.Multi.RootAppend
import RTDB.System.Multi.TableCommit

set_option autoImplicit false

namespace RTDB.System.Multi.SecondPublication

open RootPublication CheckpointMaterial
open _root_.Logkeeper.Ideal (history)

noncomputable section

set_option maxRecDepth 8192
set_option maxHeartbeats 8000000

/-- Packed replacement in CheckpointMaterial. The native L0 upload has no input file
and does not by itself implement this rewrite. -/
def request (db mark digest : Nat) (hash : Repr.Catalog.Pages.Bytes → Nat) (enc : Encoding) :
    RootAppend.Request :=
  ⟨db, SecondFlush.tip.lsn, SecondFlush.frozen.lsn, mark,
    ⟨2, digest, 2, 42, SecondFlush.tip.stamp.row + 40, true⟩, hash, enc⟩

def previous (db old : Nat) (hash : Repr.Catalog.Pages.Bytes → Nat) (enc : Encoding) :=
  (identity hash enc (tree db 6 1 (predecessor old))).digest

/-- The selected writer at 13 is the image of the same promoted seat's flush.
Only the upload work and digest are supplied by the table owner. -/
def table (old digest tailDigest : Nat)
    (work : TableCommit.Work 11 (TableCommit.packedFile digest)) :
    TableCommit.Second old digest where
  work := work
  tailDigest := tailDigest
  writer := Schedule.advance SecondFlush.promoted .cut
  serving := rfl
  tip := rfl
  frozen := rfl
  completed := rfl

def filed := Schedule.step Schedule.fixed (Schedule.advance SecondFlush.promoted .cut)
  (.file .batches)
def rooted := Schedule.step Schedule.fixed filed (.publish false)
def registered := Schedule.step Schedule.fixed (rooted.emit .beacon) (.promote SecondFlush.successor)

def publishReservation : Reservation 2 13 := FlushSettlement.reserve filed 5 rfl rfl
def coverReservation : Reservation 2 14 := FlushSettlement.reserve rooted 6 rfl rfl

theorem writer :
    filed.rs = Schedule.absorb SecondFlush.frozen (.file .batches) ∧
    rooted.rs.cut = none ∧ registered.rs = SecondFlush.finished ∧
    registered.register = SecondFlush.successor :: SecondFlush.predecessor ::
      SecondFlush.published.register ∧ Schedule.step Schedule.fixed registered .flush = registered :=
  ⟨rfl, rfl, rfl, rfl, rfl⟩

/-- Projecting receipts to bare effects forgets incarnation and pointer identities.
Matching effects cannot establish which scope produced them. Basis.tip is an
identity token for the sealed cut, not the physical end. -/
theorem scope (digest : Nat) (u v : TableCommit.Work 11 (TableCommit.packedFile digest))
    (different : u.db ≠ v.db) :
    u.done.map Prod.snd = v.done.map Prod.snd ∧ u.done ≠ v.done := by
  rw [u.recorded, v.recorded]
  exact ⟨rfl, fun h => different
    (congrArg TableCommit.Scope.db (congrArg Prod.fst (List.cons.inj h).1))⟩

variable {R : Type} (row : Nat → R) (first data : R) (suffix : Nat → R)

/-- Batch records in the packed projection, retaining their application versions.
This is the input to the file codec. A digest alone does not establish readback. -/
def packed : List (Nat × R) :=
  let rows := history (SuccessorRun.through11 row first data suffix)
  (FrozenPredecessor.positions ++ FrozenPredecessor.tailPositions).map
    fun v => (v, rows (v - FrozenPredecessor.source.basis.offset))

theorem contents :
    packed row first data suffix =
      [(42, row 2), (43, row 3), (44, row 4), (45, row 5), (46, row 6), (48, data)] ∧
    Repr.Flush.freeze 46 (SecondFlush.payload row first data suffix).1
      (packed row first data suffix) = [(48, data)] :=
  ⟨rfl, rfl⟩

/-- Instantiate the descriptor with the hash of the actual packed inputs.
The codec here is for the ordered batch projection only. The store still owes
custody and a binding from these bytes to any native file representation. -/
theorem file_readback (old : Nat) (hash : Repr.Catalog.Pages.Bytes → Nat)
    (codec : Repr.Catalog.Pages.Codec (List (Nat × R))) :
    let bytes := codec.encode (packed row first data suffix)
    let file := TableCommit.packedFile (hash bytes)
    (hot old file).live = [file] ∧
    Repr.Catalog.Pages.read hash codec ⟨file.descriptor, file.name, file.digest⟩
      (file.name, bytes) =
      some [(42, row 2), (43, row 3), (44, row 4), (45, row 5), (46, row 6), (48, data)] := by
  intro bytes file
  refine ⟨(admitted old (hash bytes)).2.2.2, ?_⟩
  rw [Repr.Catalog.Pages.read, ite_eq_left (show file.name = file.name ∧ hash bytes = file.digest from
    ⟨rfl, rfl⟩)]
  exact (codec.decode_encode (packed row first data suffix)).trans
    (congrArg some (contents row first data suffix).1)

variable (db mark old digest : Nat) (hash : Repr.Catalog.Pages.Bytes → Nat) (enc : Encoding)
  (tag : Nat → List R) (early late : Checks)

structure Result (cut : Reservation 2 11) (t : TableCommit.Second old digest)
    (pub : Reservation 2 13) (cover : Reservation 2 14) : Prop where
  own :
    let a := previous db old hash enc
    SecondFlush.observed row first data suffix a 10 (some (SecondFlush.book a (tag a) early)) =
      some (tag a, SecondFlush.payload row first data suffix)
  positions : cut.window.position = 12 ∧ t.reserve.window.position = 13 ∧
    pub.window.position = 14 ∧ cover.window.position = 15
  table : t.entry = (1, output (request db mark digest hash enc).file)
  committed : t.work.commit t.reserve (before old) (TableCommit.repack old t.tailDigest digest) =
    some t.entry
  catalog : Repr.Catalog.publish (before old) 53 t.entry.2 =
    (hot old (request db mark digest hash enc).file, .applied)
  live : (hot old (request db mark digest hash enc).file).live =
    [(request db mark digest hash enc).file]
  tail : Repr.Flush.freeze 46 (request db mark digest hash enc).file.last
    (packed row first data suffix) = [(48, data)]
  sections :
    let q := request db mark digest hash enc
    ∀ debt jobs, NativePublication.covered jobs = true →
      q.sections late [] debt jobs = [(14, q.publish), (15, q.cover)]
  winner :
    let a := previous db old hash enc
    let q := request db mark digest hash enc
    let book := q.register tag (SecondFlush.book a (tag a) early) late
    (book.value.roots 6).winner = some (tag a) ∧
    (book.value.roots 11).winner = some (tag q.id.digest) ∧ book.tag = 4

private theorem winningPair (a b : Nat) (old current : List R)
    (e : early.accepts = true) (l : late.accepts = true)
    (prior done : NativePublication.Tagged (List R))
    (start : prior = (boundary a).finish old ⟨0, NativePublication.empty (List R)⟩ early)
    (finish : done = (single b).finish current prior late) :
    (done.value.roots 6).winner = some old ∧
    (done.value.roots 11).winner = some current ∧ done.tag = 4 := by
  rw [finish, start]
  exact guarded_pair a b old current early late e l

theorem complete (e : RootAppend.Fences early) (l : RootAppend.Fences late)
    (cut : Reservation 2 11) (t : TableCommit.Second old digest)
    (pub : Reservation 2 13) (cover : Reservation 2 14) :
    Result row first data suffix db mark old digest hash enc tag early late cut t pub cover := by
  let a := previous db old hash enc
  let q := request db mark digest hash enc
  have observed := SecondFlush.selected row first data suffix a (tag a) early e.accepts cut
  have applied := admitted old digest
  refine ⟨observed.1, ⟨observed.2.1, t.position, pub.next, cover.next⟩, rfl, t.committed,
    applied.2.1, applied.2.2.2, (contents row first data suffix).2, ?_, ?_⟩
  · intro plan debt jobs done
    have sections := (RootAppend.quiet q tag (SecondFlush.book a (tag a) early) late
      l debt jobs done pub cover).1
    rw [pub.next, cover.next] at sections
    exact sections
  · intro prior req final
    let old := SecondFlush.book prior (tag prior) early
    have finish : final = (single req.id.digest).finish (tag req.id.digest) old late := by
      have plan : req.plan = single req.id.digest := rfl
      unfold final
      rw [RootAppend.Request.register, plan]
    exact winningPair early late prior req.id.digest (tag prior) (tag req.id.digest)
      e.accepts l.accepts old final rfl finish

/-- Same held seat on the selected trace. Only the environmental table work and
root fences remain. Match the table clocks to the actual second upload. -/
theorem seated (e : RootAppend.Fences early) (l : RootAppend.Fences late)
    (tailDigest : Nat) (work : TableCommit.Work 11 (TableCommit.packedFile digest))
    (issued : late.tableIssued = work.issued) (checked : late.tableCheck = work.checked) :
    let t := table old digest tailDigest work
    Result row first data suffix db mark old digest hash enc tag early late
      SecondFlush.reservation t publishReservation coverReservation ∧
    late.tableIssued = t.issued ∧ late.tableCheck = t.checked ∧
    t.writer = Schedule.advance SecondFlush.reservation.writer .cut :=
  ⟨complete row first data suffix db mark old digest hash enc tag early late e l
    SecondFlush.reservation (table old digest tailDigest work) publishReservation coverReservation,
    issued, checked, rfl⟩

end

end RTDB.System.Multi.SecondPublication
