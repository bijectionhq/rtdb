import RTDB.System.Multi.CheckpointMaterial
import RTDB.System.Multi.RootPublication
import RTDB.System.Multi.SuccessorRun

set_option autoImplicit false

namespace RTDB.System.Multi.PublishedSuccessor

open _root_.Logkeeper.Ideal
open _root_.Logkeeper.Composition
open RTDB.Log.RootStore (Object RootPolicy RootRef RootWitness Transfer publish selected_iff syncWrites synced_transfer synced_value)
open _root_.Logkeeper.Composition.Published
open RootPublication CheckpointMaterial
open RecoveredImage (Header Store Chunk writePages header)
open SuccessorRun (through15 attested11)

noncomputable section

set_option maxRecDepth 8192
set_option maxHeartbeats 8000000

/-- Inputs of the single-table projection. The catalog tag and the hash
of the full header have different domains. Neither decodes a file. -/
structure Input (R : Type) where
  row : Nat → R
  first : R
  data : R
  suffix : Nat → R
  db : Nat
  oldDigest : Nat
  mark : Nat
  maskingBase : Nat
  fileDigest : Nat
  hash : Repr.Catalog.Pages.Bytes → Nat
  enc : Encoding
  tag : Nat → List R
  project : List R → Nat
  digest : Header (List R) → List R
  readTable : R → Option (Nat × Repr.Catalog.Publication)
  sectionAt : R → Option NativePublication.Positioned.Section
  own : R → Option (Nat × BatchSeal (List R))
  earlier : Checks
  later : Checks
  reserve : ∀ n, 8 ≤ n → n ≤ 14 → Reservation 2 n

variable {R : Type} (x : Input R)

def Input.file : Repr.Catalog.File := ⟨2, x.fileDigest, 2, 42, 48, true⟩

def Input.old := (identity x.hash x.enc (tree x.db 6 1 (predecessor x.oldDigest))).digest

def Input.table (r : R) := (x.readTable r).map Prod.fst

def Input.base := frozen x.hash x.enc (tree x.db 11 1 x.file) x.mark

def Input.written : Header (List R) :=
  ⟨x.base.through, x.base.frontier, x.base.mask, x.tag x.base.catalog, x.base.owed⟩

def Input.seal := attested11 x.row x.first x.data x.suffix

def Input.candidate : RootWitness Nat (List R) :=
  ⟨⟨x.db, 11, x.seal.chain, x.digest x.written, x.base.mask⟩, .committed 2 x.seal, x.maskingBase⟩

def Input.object : Object Nat (List R) (Header (List R)) := ⟨x.candidate, none, x.written⟩

def Input.rows := history (through15 x.row x.first x.data x.suffix)

/-- Obligations of the scoped native codecs and the two independent uploads.
The cut carries an attested seal for the end of the first publication. -/
structure Decoded : Prop where
  projected : x.project x.written.catalog = x.base.catalog
  mask : x.maskingBase ≤ x.base.mask
  early : x.earlier.accepts = true
  late : x.later.accepts = true
  tableA : x.readTable (x.suffix 9) = some (1, boundaryOutput x.oldDigest)
  publishA : x.sectionAt (x.suffix 10) = some (.publish ⟨6, x.old⟩ 46)
  coverA : x.sectionAt (x.suffix 11) = some (.cover ⟨6, x.old⟩ 10)
  cut : x.own (x.suffix 12) = some (48, x.seal)
  tableB : x.readTable (x.suffix 13) = some (1, output x.file)
  publishB : x.sectionAt (x.suffix 14) = some (.publish ⟨11, x.base.catalog⟩ 51)
  coverB : x.sectionAt (x.suffix 15) = some (.cover ⟨11, x.base.catalog⟩ 14)

def Input.prior :=
  (boundary x.old).finish (x.tag x.old) ⟨0, NativePublication.empty (List R)⟩ x.earlier

theorem Input.priorWinner (accepted : x.earlier.accepts = true) :
    (x.prior.value.roots 6).winner = some (x.tag x.old) := by
  rw [Input.prior, Plan.finish, ite_eq_left accepted]
  exact RootPublication.winner (p := boundary x.old)
    (prior := ⟨0, NativePublication.empty (List R)⟩) (catalog := x.tag x.old)
    (by decide : 0 ≤ 2) rfl rfl (by decide : 6 ≤ 8)

def Input.previous :=
  (boundary x.old).readback 46 (x.tag x.old) ⟨0, NativePublication.empty (List R)⟩
    x.earlier x.rows x.table x.sectionAt
    (x.reserve 8 (by decide) (by decide)).window.position
    (x.reserve 9 (by decide) (by decide)).window.position
    (x.reserve 10 (by decide) (by decide)).window.position

def Input.current :=
  (single x.base.catalog).readback 51 x.written.catalog x.prior
    x.later x.rows x.table x.sectionAt
    (x.reserve 12 (by decide) (by decide)).window.position
    (x.reserve 13 (by decide) (by decide)).window.position
    (x.reserve 14 (by decide) (by decide)).window.position

/-- The order of the two edits is observable even if both responses are lost.
The seventh control is coverage, not another application decision. -/
theorem readback (h : Decoded x) :
    (x.previous.bind fun slot => slot.winner) = some (x.tag x.old) ∧
    x.own (x.rows (x.reserve 11 (by decide) (by decide)).window.position) = some (48, x.seal) ∧
    (x.current.bind fun slot => slot.winner) = some x.written.catalog := by
  have a : (List.range' 9 1).mapM (fun n => x.table (x.rows n)) = some [1] := by
    have step : x.table (x.rows 9) = some 1 := by
      change (x.readTable (x.suffix 9)).map Prod.fst = some 1
      rw [h.tableA]
      rfl
    change [9].mapM (fun n => x.table (x.rows n)) = some [1]
    simp [List.mapM_cons, step]
  have b : (List.range' 13 1).mapM (fun n => x.table (x.rows n)) = some [1] := by
    have step : x.table (x.rows 13) = some 1 := by
      change (x.readTable (x.suffix 13)).map Prod.fst = some 1
      rw [h.tableB]
      rfl
    change [13].mapM (fun n => x.table (x.rows n)) = some [1]
    simp [List.mapM_cons, step]
  refine ⟨?_, ?_, ?_⟩
  · unfold Input.previous
    rw [Reservation.next, Reservation.next, Reservation.next]
    have read := (boundary x.old).readback_exact 46 (x.tag x.old)
      ⟨0, NativePublication.empty (List R)⟩ x.earlier x.rows x.table x.sectionAt
      a h.publishA h.coverA
    rw [show (boundary x.old).readback 46 (x.tag x.old)
      ⟨0, NativePublication.empty (List R)⟩ x.earlier x.rows x.table x.sectionAt
      (8 + 1) (9 + 1) (10 + 1) = _ from read]
    simp only [Plan.finish, h.early, ite_true]
    exact winner (p := boundary x.old) (prior := ⟨0, NativePublication.empty (List R)⟩)
      (catalog := x.tag x.old) (Nat.zero_le _) rfl rfl (by decide : 6 ≤ 8)
  · rw [Reservation.next]
    exact h.cut
  · unfold Input.current
    rw [Reservation.next, Reservation.next, Reservation.next]
    have read := (single x.base.catalog).readback_exact 51 x.written.catalog x.prior
      x.later x.rows x.table x.sectionAt b h.publishB h.coverB
    have h12 : (single x.base.catalog).start + 1 = 12 + 1 := rfl
    have h13 : (single x.base.catalog).publishAt = 13 + 1 := rfl
    have h14 : (single x.base.catalog).endAt = 14 + 1 := rfl
    have h11 : (single x.base.catalog).id.through = 11 := rfl
    rw [h12, h13, h14, h11] at read
    rw [read, Option.bind_some]
    have hp : x.prior = (boundary x.old).finish (x.tag x.old)
        ⟨0, NativePublication.empty (List R)⟩ x.earlier := rfl
    rw [hp]
    exact (guarded_pair x.old x.base.catalog (x.tag x.old) x.written.catalog
      x.earlier x.later h.early h.late).2.1

/-- The basis at six is the installed predecessor fence. Its writer
need never have acknowledged the end recovered by the fence. -/
theorem boundary_basis :
    let s := through15 x.row x.first x.data x.suffix
    (Evidence.sealed 1).Installed HistoryA.hash [] s 6
      (chainTo HistoryA.hash [] (s.log 1) 6) := by
  intro s
  exact .fence 1 ⟨6, HistoryA.votes, 39⟩ rfl

/-- Each held writer window selects the next actual packet. Decoding,
upload margins and the register observation are separate obligations. -/
theorem reserved_control (n : Nat) (lo : 8 ≤ n) (hi : n ≤ 14) :
    let p := (x.reserve n lo hi).window.position
    let s := SuccessorRun.controlState x.row x.first x.data x.suffix n
    let t := SuccessorRun.controlState x.row x.first x.data x.suffix p
    s.wlen 2 = n ∧ Steps HistoryA.hash [] s t ∧ Committed t 2 p ∧
      Acked t 2 p ∧ history t p = x.suffix p := by
  dsimp only
  rw [Reservation.next]
  obtain ⟨path,_,_,_,committed,ack,_,slot⟩ :=
    SuccessorRun.control_step x.row x.first x.data x.suffix n lo hi
  exact ⟨SuccessorRun.control_length x.row x.first x.data x.suffix n lo (by omega),
    path, committed, ack, slot⟩

theorem committed_controls :
    Committed (through15 x.row x.first x.data x.suffix) 2 15 := by
  have packet := reserved_control x 14 (by decide) (by decide)
  dsimp only at packet
  rw [Reservation.next] at packet
  exact packet.2.2.1

/-- Lift the concrete run to the existing publication input. The image is
a proof-side agreement view. This does not reconstruct canonical requests
from comparison rows or supply a Run for projected chunks. -/
def publication {V A : Type} (h : Decoded x)
    (src : RecoveredImage.Source R V A) (store : Store A (List R)) (xs : List (Chunk V A))
    (scope : src.db = x.db) (basis : src.basis = HistoryA.basis)
    (pages : store.digest (writePages (image x.oldDigest x.file xs)) = x.written.catalog)
    (hash : store.hash x.written = x.digest x.written)
    (canonical : store.validHeader x.written)
    (encoded : store.validPages (writePages (image x.oldDigest x.file xs)))
    (observed : some (store.register x.db 11) = x.current) :
    RootPublication.Publication (SuccessorRun.line x.row x.first x.data x.suffix)
      src store 5 (single x.base.catalog) (image x.oldDigest x.file xs) x.candidate.ref := by
  have bytes : header store (image x.oldDigest x.file xs) 11 51 x.base.mask = x.written := by
    unfold header
    rw [pages]
    rfl
  have prior : x.prior = (boundary x.old).registered (x.tag x.old)
      ⟨0, NativePublication.empty (List R)⟩ := by
    unfold Input.prior
    simp only [Plan.finish, h.early, ite_true]
  have closed := (covered_iff (boundary x.old) (by decide : 6 ≤ 8)).2 rfl
  refine {
    evidence := x.candidate.evidence
    installed := SuccessorRun.installed11 x.row x.first x.data x.suffix
    frontier := 51
    mapped := by rw [basis]; rfl
    bounded := Nat.min_le_right x.mark 11
    emitted := ?_
    canonical := ?_
    encoded := encoded
    tag := x.project
    named := (congrArg x.project pages).trans h.projected
    checks := x.later
    accepted := h.late
    ordered := (by decide : 11 ≤ 12)
    tables := x.reserve 12 (by decide) (by decide)
    publish := x.reserve 13 (by decide) (by decide)
    quietChain := rfl
    ready := rfl
    cover := x.reserve 14 (by decide) (by decide)
    j := 6
    later := by decide
    segment := 2
    hot := rfl
    committed := committed_controls x
    table := x.table
    files := ?_
    decode := x.sectionAt
    publication := h.publishB
    coverage := h.coverB
    prior := x.prior
    current := ?_
    free := ?_
    observed := ?_ }
  · change x.candidate.ref = ⟨src.db, 11, x.seal.chain,
      store.hash (header store (image x.oldDigest x.file xs) 11 51 x.base.mask), x.base.mask⟩
    rw [scope, bytes, hash] <;> rfl
  · change store.validHeader (header store (image x.oldDigest x.file xs) 11 51 x.base.mask)
    rw [bytes]
    exact canonical
  · change [13].mapM (fun n => x.table (x.rows n)) = some [1]
    have step : x.table (x.rows 13) = some 1 := by
      change (x.readTable (x.suffix 13)).map Prod.fst = some 1
      rw [h.tableB]
      rfl
    simp [List.mapM_cons, step]
  · rw [prior, Plan.registered, closed] <;> exact Nat.le_refl 2
  · rw [prior, Plan.registered, closed] <;> rfl
  · rw [scope, pages]
    exact observed

def installation {V A : Type} (h : Decoded x)
    (src : RecoveredImage.Source R V A) (store : Store A (List R)) (xs : List (Chunk V A))
    (scope : src.db = x.db) (basis : src.basis = HistoryA.basis)
    (pages : store.digest (writePages (image x.oldDigest x.file xs)) = x.written.catalog)
    (hash : store.hash x.written = x.digest x.written)
    (canonical : store.validHeader x.written)
    (encoded : store.validPages (writePages (image x.oldDigest x.file xs)))
    (observed : some (store.register x.db 11) = x.current) :
    RecoveredImage.Published (SuccessorRun.line x.row x.first x.data x.suffix)
      src store 5 11 (image x.oldDigest x.file xs) x.candidate.ref :=
  RootPublication.published
    (publication x h src store xs scope basis pages hash canonical encoded observed)

/-- The selected checkpoint contains the file admitted after its data cut.
Replay the actual table record against both the predecessor and the opened
catalog. Only the predecessor admits a fresh publication. The nested option
distinguishes a decoded duplicate from an undecodable record. Full page
correspondence (including predecessor lifetimes) is an external premise. -/
theorem resumed {V A : Type} (h : Decoded x)
    (src : RecoveredImage.Source R V A) (store : Store A (List R)) (xs : List (Chunk V A))
    (scope : src.db = x.db) (basis : src.basis = HistoryA.basis)
    (pages : store.digest (writePages (image x.oldDigest x.file xs)) = x.written.catalog)
    (hash : store.hash x.written = x.digest x.written)
    (canonical : store.validHeader x.written)
    (encoded : store.validPages (writePages (image x.oldDigest x.file xs)))
    (observed : some (store.register x.db 11) = x.current)
    (binding : RecoveredImage.Binding store) (read : RecoveredImage.Opened store x.candidate.ref) :
    let record := x.readTable (x.rows 13)
    (store.register x.db 11).winner = some read.fetched.bytes.catalog ∧
    record.map (fun entry => Repr.Catalog.publish (CheckpointMaterial.before x.oldDigest)
      53 entry.2) = some (hot x.oldDigest x.file, .applied) ∧
    record.map (fun entry => Repr.Catalog.resumeCatalog read.pages.catalog.1
      [(53, .publication entry.2)]) = some (hot x.oldDigest x.file) ∧
    record.map (fun entry => RecoveredImage.change x.db entry.1 read.view.1
      ⟨53, .catalog (.publication entry.2)⟩) = some none := by
  intro record
  have pub := installation x h src store xs scope basis pages hash canonical encoded observed
  have pageEq := (pub.toProtected.selected binding read).2.1
  have viewEq := pub.opened binding read
  have decoded : record = some (1, output x.file) := h.tableB
  have incorporated := CheckpointMaterial.incorporated xs x.db x.oldDigest x.file
  refine ⟨?_, ?_, ?_, ?_⟩
  · rw [← scope]
    exact pub.winner binding read
  · rw [decoded]
    exact congrArg some (CheckpointMaterial.admitted x.oldDigest x.fileDigest).2.1
  · rw [decoded, pageEq]
    exact congrArg some incorporated.1
  · rw [decoded, viewEq]
    exact congrArg some incorporated.2

/-- Resolve in the current scope and publisher generation. A catalog
winner cannot identify a complete reference without this separate read.
The synchronized object is retained across all subsequent durable writes. -/
theorem transfer [DecidableEq R] (h : Decoded x)
    (resolve : List R → Option (RootRef Nat (List R)))
    (selected : resolve x.written.catalog = some x.candidate.ref)
    (policy : RootPolicy Nat (List R)) (noRoot : List R)
    (admits : policy.admits x.db x.candidate.evidence 11 x.seal.chain)
    (named : x.digest x.written ≠ noRoot)
    (store : RootRef Nat (List R) → Option (Object Nat (List R) (Header (List R))))
    (before after pending : List (RootRef Nat (List R) × Object Nat (List R) (Header (List R))))
    (kept : ∀ e ∈ after, e.1 ≠ x.candidate.ref) :
    let writes := before ++ [(x.candidate.ref, x.object)] ++ after
    let disk := ((x.current.bind fun slot => slot.winner).bind resolve,
      syncWrites store (writes ++ pending) writes.length)
    Transfer disk policy x.digest noRoot x.candidate x.object ∧
    CheckpointCovers HistoryA.hash [] (through15 x.row x.first x.data x.suffix) 11 ∧
    Committed (through15 x.row x.first x.data x.suffix) 2 15 ∧
    Repr.Catalog.publish {} 49 (boundaryOutput x.oldDigest) =
      (CheckpointMaterial.before x.oldDigest, .applied) ∧
    Repr.Catalog.publish (CheckpointMaterial.before x.oldDigest) 53 (output x.file) =
      (hot x.oldDigest x.file, .applied) := by
  intro writes disk
  have checked : x.candidate.Checked policy :=
    ⟨h.mask, Nat.min_le_right x.mark 11, admits⟩
  have written := synced_transfer (obj := x.object) (candidate := x.candidate)
    (hash := x.digest) store before after pending kept checked named checked
    (show policy.ValidLoss none from trivial) rfl rfl
  have held := synced_value store x.candidate.ref x.object before after pending kept
  have received : Transfer disk policy x.digest noRoot x.candidate x.object := by
    refine ⟨(selected_iff _ _ _ _).2 ⟨?_, rfl, held⟩, written.completed⟩
    change (x.current.bind fun slot => slot.winner).bind resolve = some x.candidate.ref
    rw [(readback x h).2.2]
    exact selected
  have extension := received.checkpoint HistoryA.inj
    (SuccessorRun.reachable11 x.row x.first x.data x.suffix)
    (SuccessorRun.installed11 x.row x.first x.data x.suffix)
    (SuccessorRun.steps15 x.row x.first x.data x.suffix)
  have catalog := CheckpointMaterial.admitted x.oldDigest x.fileDigest
  exact ⟨received, extension.2.1, committed_controls x, catalog.1, catalog.2.1⟩

end

end RTDB.System.Multi.PublishedSuccessor
