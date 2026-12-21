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

namespace Environment

variable {m : Material R} {db : Compose.DatabaseId} (e : Environment m db)

/-- Only this database, replacement session and epoch can see this writer. -/
def samples : Samples where
  grants := e.grants
  occupant n d id epoch :=
    if d = db ∧ id = ⟨0, 2⟩ ∧ epoch = 2 then writerAt n else Schedule.init.onWithdraw

theorem occupant (n : Nat) : e.samples.occupant n db ⟨0, 2⟩ 2 = writerAt n := by
  simp [samples]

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
  rw [if_neg foreign] <;> rfl

theorem continuation : Continuation e.samples db where
  first := e.occupant 9
  retained := e.retained
  phase := by
    intro i pos hi
    rw [e.occupant, e.occupant]
    have choices : i = 1 ∨ i = 2 ∨ i = 3 ∨ i = 4 ∨ i = 5 ∨ i = 6 := by omega
    rcases choices with rfl | rfl | rfl | rfl | rfl | rfl <;> rfl
  applied := by
    intro i pos hi
    rw [e.occupant]
    have choices : i = 1 ∨ i = 2 ∨ i = 3 ∨ i = 4 ∨ i = 5 ∨ i = 6 := by omega
    rcases choices with rfl | rfl | rfl | rfl | rfl | rfl <;> rfl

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
  exact if_pos (And.intro rfl seen)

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
  seal : r.frozenTip = (48, r.input.seal)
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

end
end RTDB.System.Multi.ProducedSuffix
