import RTDB.System.Multi.ProducedSuffix
import RTDB.System.Multi.SecondObservation
import RTDB.System.Multi.ServingOpening

set_option autoImplicit false

namespace RTDB.System.Multi.ProducedSuffix

open ServingAuthority
open CheckpointMaterial

noncomputable section

set_option maxRecDepth 16384
set_option maxHeartbeats 8000000

/-- Two observations of the cut and the completed IO attributed to this upload.
Tip, metadata and catalog tokens denote identities, not content equality.
Their provenance and the authenticity of the receipt log are external. -/
structure Capture (db : Compose.DatabaseId) (through : Nat) (file : Repr.Catalog.File)
    (upload : Upload) where
  basis : TableCommit.Basis
  cut : basis.cutAt = through + 1
  lineage : basis.erase = upload.planned
  pending : Option TableCommit.Basis
  same : pending = some basis
  issued : Nat
  receipts : List TableCommit.Receipt
  recorded : receipts = TableCommit.effects ⟨db, basis, issued⟩ through file
  checked : Nat
  ordered : issued ≤ checked
  finite : issued + 900000000 < 2 ^ 63
  timely : checked + 300000000 < issued + 900000000

def Capture.work {db : Compose.DatabaseId} {through : Nat} {file : Repr.Catalog.File}
    {upload : Upload} (c : Capture db through file upload) (current : Current)
    (grant : Eligible current db ⟨0, 2⟩ 2) : TableCommit.Work through file where
  db := db
  current := current
  grant := grant
  basis := c.basis
  cut := c.cut
  pending := c.pending
  same := c.same
  issued := c.issued
  done := c.receipts
  recorded := c.recorded
  checked := c.checked
  ordered := c.ordered
  finite := c.finite
  timely := c.timely

variable {R : Type}

/-- The selected branch retains the delivered serving grant from B at every send.
Writer replay and reservations are constructed in the model.
The two captured bases and scoped storage observations are external. -/
structure Environment (m : Material R) (db : Compose.DatabaseId) where
  database : m.db = 1
  grants : Nat → Current
  retired : Nat
  fresh : retired < 2
  delivery : grants 8 db ⟨0, 2⟩ 2 = grant (.live (.serving retired) none) .serving
  retained : ∀ i, i < 7 → grants (9+i) db ⟨0, 2⟩ 2 = grants 8 db ⟨0, 2⟩ 2
  firstMark : Nat
  early : Upload
  first : Capture db 6 (predecessor m.oldDigest) early
  tailDigest : Nat
  late : Upload
  second : Capture db 11 (TableCommit.packedFile m.fileDigest) late
  firstOrdered : first.checked ≤ early.issued
  calls : Delivery db early second.issued
  secondOrdered : second.checked ≤ late.issued

/-- The slot indexes the writer immediately before its append.
Coverage occupies a recorder position. Promotion changes no log position. -/
def writerAt : Nat → Schedule.W
  | 7 => FrozenPredecessor.installed
  | 8 => FrozenPredecessor.opened
  | 9 => FrozenPredecessor.writer
  | 10 => Schedule.step Schedule.fixed FrozenPredecessor.writer (.file .batches)
  | 11 => SecondFlush.published
  | 12 => SecondFlush.promoted
  | 13 => Schedule.advance SecondFlush.promoted .cut
  | 14 => SecondPublication.filed
  | 15 => SecondPublication.rooted
  | _ => Schedule.init.onWithdraw

private def replaySamples (db : Compose.DatabaseId) (grants : Nat → Current) : Samples where
  grants := grants
  occupant n d id epoch :=
    if d = db ∧ id = ⟨0, 2⟩ ∧ epoch = 2 then writerAt n else Schedule.init.onWithdraw

private theorem replaySeat (db : Compose.DatabaseId) (grants : Nat → Current) (n : Nat) :
    (replaySamples db grants).occupant n db ⟨0, 2⟩ 2 = writerAt n := by
  simp [replaySamples]

private theorem replayContinuation (db : Compose.DatabaseId) (grants : Nat → Current)
    (retained : ∀ i, i < 7 → grants (9+i) db ⟨0, 2⟩ 2 = grants 8 db ⟨0, 2⟩ 2) :
    Continuation (replaySamples db grants) db where
  first := replaySeat db grants 9
  retained := retained
  phase := by
    intro i pos hi
    rw [replaySeat, replaySeat]
    have choices : i = 1 ∨ i = 2 ∨ i = 3 ∨ i = 4 ∨ i = 5 ∨ i = 6 := by omega
    rcases choices with rfl | rfl | rfl | rfl | rfl | rfl <;> rfl
  applied := by
    intro i pos hi
    rw [replaySeat]
    have choices : i = 1 ∨ i = 2 ∨ i = 3 ∨ i = 4 ∨ i = 5 ∨ i = 6 := by omega
    rcases choices with rfl | rfl | rfl | rfl | rfl | rfl <;> rfl

/-- Use the same replayed occupants for the ordinary tail.
Only the two original files require scoped storage observations. -/
def produceL0 (m : Material R) (db : Compose.DatabaseId) (database : m.db = 1)
    (grants : Nat → Current) (eligible : Eligible (grants 8) db ⟨0, 2⟩ 2)
    (retained : ∀ i, i < 7 → grants (9+i) db ⟨0, 2⟩ 2 = grants 8 db ⟨0, 2⟩ 2)
    (firstMark : Nat) (early late : Upload)
    (first : Capture db 6 (predecessor m.oldDigest) early)
    (second : Capture db 11 (TableCommit.tailFile m.fileDigest) late)
    (beforeRoot : first.checked ≤ early.issued) (calls : Delivery db early second.issued)
    (afterTable : second.checked ≤ late.issued) : L0Gates m := by
  have through := (replayContinuation db grants retained).through eligible
  exact {
    samples := replaySamples db grants
    db := db
    through := through
    a := ⟨first.work (grants 9) (through 0 (by decide)).eligible⟩
    b := ⟨second.work (grants 13) (through 4 (by decide)).eligible⟩
    database := database
    firstDb := rfl
    secondDb := rfl
    firstGrant := rfl
    secondGrant := rfl
    firstSeat := replaySeat db grants 9
    beforeCut := replaySeat db grants 12
    afterCut := replaySeat db grants 13
    firstMark := firstMark
    early := early
    late := late
    firstBasis := first.lineage
    secondBasis := second.lineage
    firstOrdered := beforeRoot
    delivery := calls
    secondOrdered := afterTable
  }

namespace Environment

variable {m : Material R} {db : Compose.DatabaseId} (e : Environment m db)

/-- Only this database, replacement session and epoch can see this writer. -/
def samples : Samples := replaySamples db e.grants

theorem occupant (n : Nat) : e.samples.occupant n db ⟨0, 2⟩ 2 = writerAt n := by
  exact replaySeat db e.grants n

theorem atB :
    e.samples.occupant 8 db ⟨0, 2⟩ 2 = FrozenPredecessor.opened ∧
    (e.samples.occupant 8 db ⟨0, 2⟩ 2).rs.lsn = 7 ∧
    Schedule.step Schedule.fixed (e.samples.occupant 8 db ⟨0, 2⟩ 2) (.tx (.at .sibling 222)) =
      e.samples.occupant 9 db ⟨0, 2⟩ 2 := by
  rw [e.occupant 8, e.occupant 9]
  exact ⟨rfl, rfl, rfl⟩

theorem outside (n : Nat) (d : Compose.DatabaseId) (id : Compose.SessionId) (epoch : Nat)
    (foreign : ¬ (d = db ∧ id = ⟨0, 2⟩ ∧ epoch = 2)) :
    (e.samples.occupant n d id epoch).phase = .withdrawn := by
  change (if d = db ∧ id = ⟨0, 2⟩ ∧ epoch = 2 then writerAt n else Schedule.init.onWithdraw).phase = _
  rw [ite_eq_right foreign] <;> rfl

theorem continuation : Continuation e.samples db :=
  replayContinuation db e.grants e.retained

theorem through : Through e.samples db :=
  e.continuation.through ⟨e.retired, e.delivery, e.fresh⟩

def firstTable : TableCommit.First m.oldDigest :=
  ⟨e.first.work (e.grants 9) (e.through 0 (by decide)).eligible⟩

def secondTable : TableCommit.Second m.oldDigest m.fileDigest :=
  SecondPublication.table m.oldDigest m.fileDigest e.tailDigest
    (e.second.work (e.grants 13) (e.through 4 (by decide)).eligible)

/-- Reuse the exact grant, clock and position while varying the read at commit.
Even all three completed effects cannot rescue an overtaken basis. -/
theorem intervening (other : Option TableCommit.Basis) (moved : other ≠ some e.first.basis) :
    let attempt := fun pending receipts =>
      TableCommit.commitTables e.firstTable.reserve e.firstTable.work.grant e.first.basis
        pending e.first.issued e.first.checked {} receipts (TableCommit.boundaryUpload m.oldDigest)
    attempt e.first.pending e.first.receipts = some e.firstTable.entry ∧
      attempt e.first.pending [] = none ∧ attempt other e.first.receipts = none :=
  ⟨e.firstTable.committed, e.firstTable.separation.2.1,
    (e.firstTable.work.blocked e.firstTable.reserve {} (TableCommit.boundaryUpload m.oldDigest)
      other moved).1⟩

end Environment

private theorem sameReserve (n : Nat) {a b : Schedule.W}
    (sa : a.phase = .serving) (ta : a.rs.lsn = 8+n)
    (sb : b.phase = .serving) (tb : b.rs.lsn = 8+n) (same : a = b) :
    FlushSettlement.reserve a n sa ta = FlushSettlement.reserve b n sb tb := by
  subst b
  rfl

def produce (m : Material R) (db : Compose.DatabaseId) (env : Environment m db) : Gates m where
  samples := env.samples
  db := db
  through := env.through
  a := env.firstTable
  b := env.secondTable
  database := env.database
  firstDb := rfl
  secondDb := rfl
  firstGrant := rfl
  secondGrant := rfl
  firstWindow := sameReserve 0 FrozenPredecessor.writer_serving FrozenPredecessor.writer_tip
    (env.through 0 (by decide)).serving (env.through 0 (by decide)).tip (env.occupant 9).symm
  secondWindow := sameReserve 4 env.secondTable.serving env.secondTable.tip
    (env.through 4 (by decide)).serving (env.through 4 (by decide)).tip (env.occupant 13).symm
  beforeCut := env.occupant 12
  afterCut := env.occupant 13
  firstMark := env.firstMark
  early := env.early
  late := env.late
  firstBasis := env.first.lineage
  secondBasis := env.second.lineage
  firstOrdered := env.firstOrdered
  delivery := env.calls
  secondOrdered := env.secondOrdered

/-- A single local withdrawal breaks this branch even if all previous
upload and register observations remain unchanged. -/
theorem withdrawal {m : Material R} {db : Compose.DatabaseId} (env : Environment m db)
    (i : Nat) (hi : i < 7) (gone : env.grants (9+i) db ⟨0, 2⟩ 2 = none) : False :=
  ServingAuthority.withdrawn gone (env.through i hi).eligible

namespace Run

variable (r : Run R)

def firstEdit := r.initial.edit r.material.tag (FirstPublication.initial R) r.earlier []
  r.gates.early.debt r.gates.early.jobs

/-- Only the delivery of the actual edit permits this observation.
Neither the received time nor the grant supplies a catalog value. -/
def readFirst (db : Compose.DatabaseId) (atTime : Nat) :=
  if db = r.gates.db ∧ r.gates.delivery.receivedAt db r.firstEdit.tag = some atTime
  then some r.firstEdit else none

theorem observedSamples : SecondObservation.Samples r r.readFirst r.gates.firstMark
    r.gates.delivery.seen r.gates.delivery.beginAt := by
  have first := FirstPublication.complete r.input r.gates.a r.earlyFences rfl rfl
    r.gates.early.debt r.gates.early.jobs r.gates.early.done
  have tag : r.firstEdit.tag = 2 :=
    (congrArg (fun book : NativePublication.Tagged (List R) => book.tag) first.edit).trans
      first.generation
  refine ⟨r.gates.firstOrdered, r.gates.early.issuedBeforePut, r.gates.early.putBeforeAppend,
    r.gates.firstBasis, r.gates.delivery.returned, ?_, r.gates.delivery.ordered,
    r.gates.delivery.upload, r.gates.secondOrdered, r.gates.late.issuedBeforePut,
    r.gates.late.putBeforeAppend, r.gates.secondBasis⟩
  have seen : r.gates.delivery.receivedAt r.gates.db r.firstEdit.tag =
      some r.gates.delivery.seen := by rw [tag]; exact r.gates.delivery.received
  exact ite_eq_left (And.intro rfl seen)

/-- The first observed inventory is the one edited after the first walk.
Only the first three records are available when the writer seals its tip. -/
structure Ordered : Prop where
  firstTable : r.gates.a.work.commit r.gates.a.reserve {}
    (TableCommit.boundaryUpload r.material.oldDigest) = some r.gates.a.entry
  firstSections : r.initial.sections r.earlier [] r.gates.early.debt r.gates.early.jobs =
    [(10, r.initial.publish), (11, r.initial.cover)]
  firstEdit : r.initial.edit r.material.tag ⟨0, NativePublication.empty (List R)⟩
    r.earlier [] r.gates.early.debt r.gates.early.jobs = r.input.prior
  observed : (SecondFlush.observed r.row r.first r.data r.prefixRows r.input.old 10
    (r.readFirst r.gates.db r.gates.delivery.seen)).map (fun p =>
      (p.1, r.codec.putCut 12 r.eleven p.2.1 p.2.2)) = some (r.material.tag r.input.old, r.twelve)
  allowed : Schedule.Appends (r.gates.through 3 (by decide)).reserve.writer .cut
  advanced : r.gates.b.writer =
    Schedule.advance (r.gates.through 3 (by decide)).reserve.writer .cut
  secondTable : r.gates.b.work.commit r.gates.b.reserve (before r.material.oldDigest)
    (TableCommit.repack r.material.oldDigest r.gates.b.tailDigest r.material.fileDigest) =
      some r.gates.b.entry
  secondSections : r.nextRoot.sections r.later [] r.gates.late.debt r.gates.late.jobs =
    [(14, r.nextRoot.publish), (15, r.nextRoot.cover)]
  «seal» : r.frozenTip = (48, r.input.seal)
  decoded : PublishedSuccessor.Decoded r.input

theorem ordered : Ordered r := by
  have first := FirstPublication.complete r.input r.gates.a r.earlyFences rfl rfl
    r.gates.early.debt r.gates.early.jobs r.gates.early.done
  have seat := SecondObservation.sameSeat r r.gates.beforeCut r.gates.afterCut
  have seen := SecondObservation.read_before_cut r r.readFirst r.gates.firstMark
    r.gates.delivery.seen r.gates.delivery.beginAt r.observedSamples
  have second := SecondPublication.complete r.row r.first r.data r.prefixRows
    r.material.db r.material.mark r.material.oldDigest r.material.fileDigest
    r.material.hash r.material.enc r.material.tag r.earlier r.later r.earlyFences r.lateFences
    (r.reserve 11 (by decide) (by decide)) r.gates.b
    (r.reserve 13 (by decide) (by decide)) (r.reserve 14 (by decide) (by decide))
  exact ⟨r.gates.a.committed, first.sections, first.edit, seen.2.2.2.2.2,
    seat.1, seat.2.1, second.committed,
    second.sections r.gates.late.debt r.gates.late.jobs r.gates.late.done,
    r.sealedTip, r.decoded⟩

end Run

namespace Quiet

/-- The grant cache is scoped independently of the local writer.
The boundary, B and seven controls sample this uninterrupted interval. -/
def grants (db : Compose.DatabaseId) (slot : Nat) : Current := fun d id epoch =>
  if 7 ≤ slot ∧ slot ≤ 15 ∧ d = db ∧ id = ⟨0, 2⟩ ∧ epoch = 2 then
    grant (.live (.serving 1) none) .serving
  else none

theorem atSlot (db : Compose.DatabaseId) (slot : Nat) (lo : 7 ≤ slot) (hi : slot ≤ 15) :
    grants db slot db ⟨0, 2⟩ 2 = grant (.live (.serving 1) none) .serving := by
  unfold grants
  exact ite_eq_left ⟨lo, hi, rfl, rfl, rfl⟩

def seat (db : Compose.DatabaseId) (slot : Nat) (d : Compose.DatabaseId) :
    Option (Compose.SessionId × Nat) :=
  if d = db then
    match (writerAt slot).seatPhase 2 with
    | .serving epoch => some (⟨0, 2⟩, epoch)
    | _ => none
  else none

/-- At both frozen cuts member one has already resolved issuer three's
first closure at the imported version offset. These are ledger marks,
independent of the last masking position in either checkpoint. -/
def lineage : List (Nat × Nat) := [(1, 40), (3, 1)]

/-- Local identity tokens for the two distinct frozen snapshots. -/
def basis (cut : Schedule.Cut) : TableCommit.Basis :=
  ⟨cut.through + 1, if cut.boundary then 1 else 2, cut.stamp.row,
    if cut.boundary then 0 else 1, lineage⟩

def early : Upload where
  issued := 3
  put := 4
  append := 5
  issuedBeforePut := by decide
  putBeforeAppend := by decide
  bounded := by decide
  putRoom := by decide
  appendRoom := by decide
  planned := lineage
  refreshed := lineage
  current := rfl
  drops := []
  clean := rfl
  debt := 6
  jobs := [.ran]
  settled := by simp

def late : Upload where
  issued := 10
  put := 11
  append := 12
  issuedBeforePut := by decide
  putBeforeAppend := by decide
  bounded := by decide
  putRoom := by decide
  appendRoom := by decide
  planned := lineage
  refreshed := lineage
  current := rfl
  drops := []
  clean := rfl
  debt := 11
  jobs := [.ran]
  settled := by simp

variable (m : Material R) (db : Compose.DatabaseId)

/-- Capture before B and reread the pending boundary after applying B.
The second capture uses the replayed Own and rereads the live writer. -/
def first : Capture db 6 (predecessor m.oldDigest) early where
  basis := basis ⟨6, FrozenPredecessor.recovered.stamp, true⟩
  cut := rfl
  lineage := rfl
  pending := (writerAt 9).rs.cut.map basis
  same := congrArg (Option.map basis) (FrozenPredecessor.pending.2.2.2.2.1.trans
    FrozenPredecessor.pending.2.2.2.1)
  issued := 1
  receipts := TableCommit.effects
    ⟨db, basis ⟨6, FrozenPredecessor.recovered.stamp, true⟩, 1⟩ 6 (predecessor m.oldDigest)
  recorded := rfl
  checked := 2
  ordered := by decide
  finite := by decide
  timely := by decide

def second : Capture db 11 (TableCommit.packedFile m.fileDigest) late where
  basis := basis ⟨11, SecondFlush.tip.stamp, false⟩
  cut := rfl
  lineage := rfl
  pending := (writerAt 13).rs.cut.map basis
  same := by
    change (Schedule.advance SecondFlush.promoted .cut).rs.cut.map basis = _
    rw [SecondFlush.continuation.2.2.2.2.1, SecondFlush.replay.2.2.2.2.1] <;> rfl
  issued := 8
  receipts := TableCommit.effects
    ⟨db, basis ⟨11, SecondFlush.tip.stamp, false⟩, 8⟩ 11 (TableCommit.packedFile m.fileDigest)
  recorded := rfl
  checked := 9
  ordered := by decide
  finite := by decide
  timely := by decide

def catalog := m.tag (FirstPublication.request m.db 6 m.oldDigest m.hash m.enc).id.digest

def stage := NativePublication.cas (FirstPublication.initial R) 0 2
  (.hot [0, 6, 6] .absent (some (6, catalog m)))

def promote := NativePublication.cas (stage m).2 1 2
  (.hot [0, 6, 6] (.covered (6, catalog m)) none)

/-- Record a returned generation only for the two matching CAS replies. -/
def receivedAt (d : Compose.DatabaseId) (generation : Nat) : Option Nat :=
  match (stage m).1, promote m with
  | .applied, (.applied, book) =>
    if d = db ∧ generation = book.tag then some 6 else none
  | _, _ => none

def calls : Delivery db early (second m db).issued where
  seat := seat db
  occupied := by
    intro i hi
    unfold seat
    rw [ite_eq_left rfl]
    have slots : i = 0 ∨ i = 1 ∨ i = 2 ∨ i = 3 ∨ i = 4 ∨ i = 5 ∨ i = 6 := by omega
    rcases slots with rfl | rfl | rfl | rfl | rfl | rfl | rfl <;> rfl
  receivedAt := receivedAt m db
  seen := 6
  beginAt := 7
  returned := by decide
  received := by
    change (if db = db ∧ (2 : Nat) = 2 then some 6 else none) = some 6
    exact ite_eq_left ⟨rfl, rfl⟩
  ordered := by decide
  upload := by show 7 ≤ 8; decide

end Quiet

/-- One finite packed execution for the supplied media.
The deployment interprets stream one as db. -/
def quiet (m : Material R) (db : Compose.DatabaseId) (database : m.db = 1) :
    Environment m db where
  database := database
  grants := Quiet.grants db
  retired := 1
  fresh := by decide
  delivery := Quiet.atSlot db 8 (by decide) (by decide)
  retained := by
    intro i hi
    exact (Quiet.atSlot db (9+i) (by omega) (by omega)).trans
      (Quiet.atSlot db 8 (by decide) (by decide)).symm
  firstMark := 6
  early := Quiet.early
  first := Quiet.first m db
  tailDigest := m.fileDigest + 1
  late := Quiet.late
  second := Quiet.second m db
  firstOrdered := by show 2 ≤ 3; decide
  calls := Quiet.calls m db
  secondOrdered := by show 9 ≤ 10; decide

namespace Quiet

variable (m : Material R) (db : Compose.DatabaseId) (database : m.db = 1)

/-- Same receipts, pending cut, grant and reservation.
Equality at the remaining lease margin blocks the first file. -/
theorem lease_boundary :
    let a := (quiet m db database).firstTable
    let attempt := fun checked => TableCommit.commitTables a.reserve a.work.grant
      a.work.basis a.work.pending a.issued checked {} a.work.done
      (TableCommit.boundaryUpload m.oldDigest)
    attempt a.checked = some a.entry ∧ attempt (a.issued + 600000000) = none := by
  intro a attempt
  exact ⟨a.committed, (a.work.blocked a.reserve {} (TableCommit.boundaryUpload m.oldDigest)
    none (by simp)).2⟩

/-- Delivery carries the complete inventory produced by the two sends.
The same schedule derives both the observed cut and the decoded suffix.
At thirteen the single file requires the explicit packed replacement. -/
theorem registered (row : Nat → R) (firstRow data : R) (codec : Codec R) :
    let r : Run R := ⟨row, firstRow, data, m, codec, produce m db (quiet m db database)⟩
    (stage m).1 = .applied ∧ ((stage m).2.value.roots 6).winner = none ∧
    promote m = (.applied, r.input.prior) ∧
    r.readFirst db 6 = some (promote m).2 ∧ r.Ordered ∧
    TableCommit.tailUpload m.oldDigest r.gates.b.tailDigest ≠ some r.gates.b.entry := by
  intro r
  have prior : (promote m).2 = r.input.prior := by
    rw [PublishedSuccessor.Input.prior, RootPublication.Plan.finish, ite_eq_left r.decoded.early,
      RootPublication.Plan.registered,
      (RootPublication.covered_iff (RootPublication.boundary r.input.old)
        (by decide : 6 ≤ 8)).2 rfl] <;> rfl
  refine ⟨rfl, rfl, ?_, ?_, r.ordered,
    (TableCommit.different_live_sets m.oldDigest r.gates.b.tailDigest m.fileDigest).2.2.2⟩
  · rw [← prior] <;> rfl
  · exact r.observedSamples.image.trans (congrArg some (r.ordered.firstEdit.trans prior.symm))

/-- The same frozen cut and clocks with a fresh receipt sequence for the
single tail extent. The original predecessor is never an upload input. -/
def tailCapture : Capture db 11 (TableCommit.tailFile m.fileDigest) late where
  basis := basis ⟨11, SecondFlush.tip.stamp, false⟩
  cut := rfl
  lineage := rfl
  pending := (writerAt 13).rs.cut.map basis
  same := by
    change (Schedule.advance SecondFlush.promoted .cut).rs.cut.map basis = _
    rw [SecondFlush.continuation.2.2.2.2.1, SecondFlush.replay.2.2.2.2.1] <;> rfl
  issued := 8
  receipts := TableCommit.effects
    ⟨db, basis ⟨11, SecondFlush.tip.stamp, false⟩, 8⟩ 11 (TableCommit.tailFile m.fileDigest)
  recorded := rfl
  checked := 9
  ordered := by decide
  finite := by decide
  timely := by decide

private def ordinaryGates : L0Gates m :=
    produceL0 m db database (grants db)
      ⟨1, atSlot db 8 (by decide) (by decide), by decide⟩
      (fun i hi => (atSlot db (9+i) (by omega) (by omega)).trans
        (atSlot db 8 (by decide) (by decide)).symm)
      6 early late (first m db) (tailCapture m db) (by show 2 ≤ 3; decide)
      (calls m db) (by show 9 ≤ 10; decide)

def ordinary (row : Nat → R) (firstRow data : R) (codec : Codec R) : L0 R :=
  ⟨row, firstRow, data, m, codec, ordinaryGates m db database⟩

/-- Recorder occupancy after the second cover. The two idle records
precede the rewrite. The catalog-only publish takes its own applied head.
This projection does not authorize either upload. -/
def afterCover (slot : Nat) : Schedule.W :=
  let w := SecondPublication.registered
  let first := w.emit .beacon
  let second := first.emit .beacon
  let applied := second.emit (.file .batches)
  let published := applied.emit (.publish applied.rs.current)
  let covered := published.emit .beacon
  match slot with
  | 16 => w
  | 17 => first
  | 18 => second
  | 19 => applied
  | 20 => published
  | 21 => covered
  | 22 => covered.emit .beacon
  | _ => Schedule.init.onWithdraw

/-- Sample new grants explicitly. The short cache alone is empty at 16. -/
private def longer : Samples where
  grants n := if n ≤ 15 then grants db n else fun d id epoch =>
    if n ≤ 22 ∧ d = db ∧ id = ⟨0, 2⟩ ∧ epoch = 2 then
      grant (.live (.serving 1) none) .serving
    else none
  occupant n := if n ≤ 15 then (replaySamples db (grants db)).occupant n else
    fun d id epoch => if d = db ∧ id = ⟨0, 2⟩ ∧ epoch = 2 then afterCover n
      else Schedule.init.onWithdraw

def extended : L0Gates m :=
  let g := ordinaryGates m db database
  { g with
    samples := longer db
    through := by
      intro i hi
      have early : 9 + i ≤ 15 := by omega
      have prior := g.through i hi
      change Live (replaySamples db (grants db)) db i at prior
      change Live (longer db) db i
      exact ⟨by simpa only [longer, ite_eq_left early, replaySamples] using prior.eligible,
        by simpa only [longer, ite_eq_left early] using prior.serving,
        by simpa only [longer, ite_eq_left early] using prior.tip⟩
    firstGrant := g.firstGrant
    secondGrant := g.secondGrant
    firstSeat := g.firstSeat
    beforeCut := g.beforeCut
    afterCut := g.afterCut }

theorem sampled (i : Nat) (lo : 7 ≤ i) (hi : i ≤ 13) :
    Live (extended m db database).samples db i := by
  change Live (longer db) db i
  have late : ¬ 9 + i ≤ 15 := by omega
  have room : 9 + i ≤ 22 := by omega
  have seat : (longer db).occupant (9+i) db ⟨0,2⟩ 2 = afterCover (9+i) := by
    simp [longer, late]
  refine ⟨⟨1, ?_, by decide⟩, ?_, ?_⟩
  · simp [longer, late, room, grant]
  · rw [seat]
    have slots : i = 7 ∨ i = 8 ∨ i = 9 ∨ i = 10 ∨ i = 11 ∨ i = 12 ∨ i = 13 := by omega
    rcases slots with rfl | rfl | rfl | rfl | rfl | rfl | rfl <;> rfl
  · rw [seat]
    have slots : i = 7 ∨ i = 8 ∨ i = 9 ∨ i = 10 ∨ i = 11 ∨ i = 12 ∨ i = 13 := by omega
    rcases slots with rfl | rfl | rfl | rfl | rfl | rfl | rfl <;> rfl

theorem continued (i : Nat) (lo : 7 ≤ i) (hi : i ≤ 9) :
    Live (extended m db database).samples db i :=
  sampled m db database i lo (by omega)

theorem short_cache (row : Nat → R) (firstRow data : R) (codec : Codec R) :
    ¬ Live (ordinary m db database row firstRow data codec).gates.samples db 7 ∧
      Live (extended m db database).samples db 7 := by
  refine ⟨fun h => ?_, continued m db database 7 (Nat.le_refl _) (by decide)⟩
  have absent : grants db 16 db ⟨0,2⟩ 2 = none := by simp [grants]
  exact withdrawn absent h.eligible

/-- Hold the prefix through Own fixed, even sharing the nominal digest.
The retained controls separate the histories regardless of codec collisions. -/
theorem layouts (row : Nat → R) (firstRow data : R) (codec : Codec R) :
    let a := ordinary m db database row firstRow data codec
    let b : Run R := ⟨row, firstRow, data, m, codec, produce m db (quiet m db database)⟩
    a.nine = b.nine ∧ a.ten = b.ten ∧ a.eleven = b.eleven ∧ a.twelve = b.twelve ∧
    a.readTable a.thirteen ≠ b.readTable b.thirteen ∧
    (TableCommit.l0Hot m.oldDigest m.fileDigest).live ≠
      (hot m.oldDigest (TableCommit.packedFile m.fileDigest)).live ∧
    _root_.Logkeeper.Ideal.Committed
      (SuccessorRun.controlState row firstRow data a.suffix 13) 2 13 := by
  intro a b
  refine ⟨rfl, rfl, rfl, rfl, ?_, (a.catalog m.fileDigest).2.2.2, a.committed⟩
  rw [a.admitted.1, Run.readTable, b.readThirteen]
  intro same
  have inputs := congrArg (fun e : Option TableCommit.Entry => e.map (fun x => x.2.inputs)) same
  exact (by decide : (some ([] : List Nat)) ≠ some [1]) inputs

end Quiet

end
end RTDB.System.Multi.ProducedSuffix
