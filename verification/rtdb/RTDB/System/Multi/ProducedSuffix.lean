import RTDB.System.Multi.PublicationCodec
import RTDB.System.Multi.RootAppend
import RTDB.System.Multi.SecondFlush
import RTDB.System.Multi.TableCommit

set_option autoImplicit false

namespace RTDB.System.Multi.ProducedSuffix

open _root_.Logkeeper.Ideal
open RootPublication CheckpointMaterial

noncomputable section

set_option maxRecDepth 16384
set_option maxHeartbeats 8000000

/-- Observations for one quiet root upload.
A completed issuer walk can include durable work that is still due. -/
structure Upload where
  issued : Nat
  put : Nat
  append : Nat
  issuedBeforePut : issued ≤ put
  putBeforeAppend : put ≤ append
  bounded : issued + 900000000 < 2 ^ 63
  putRoom : put + 300000000 < issued + 900000000
  appendRoom : append + 300000000 < issued + 900000000
  planned : List (Nat × Nat)
  refreshed : List (Nat × Nat)
  current : planned = refreshed
  drops : List Nat
  clean : drops = []
  debt : Nat
  jobs : List NativePublication.Job
  settled : ∀ j ∈ jobs, j ≠ .owed

variable {R : Type}

def Upload.checks (u : Upload) (issued checked : Nat) : Checks :=
  ⟨issued, checked, u.issued, u.put, u.append, u.planned, u.refreshed, u.drops⟩

theorem Upload.fences (u : Upload) {issued checked : Nat}
    (table : margin issued checked = true) : RootAppend.Fences (u.checks issued checked) :=
  ⟨table, u.bounded, u.putRoom, u.appendRoom, u.current, u.clean⟩

theorem Upload.done (u : Upload) : NativePublication.covered u.jobs = true := by
  simp only [NativePublication.covered, List.all_eq_true]
  intro j hj
  simp [u.settled j hj]

/-- Local occupancy is sampled separately from the grant cache.
The receipt records when this incarnation's first final edit became
available to the writer, either by reply or by a matching refetch. -/
structure Delivery (db : Compose.DatabaseId) (early : Upload) (nextIssue : Nat) where
  seat : Nat → Compose.DatabaseId → Option (Compose.SessionId × Nat)
  occupied : ∀ i, i < 7 → seat (9+i) db = some (⟨0, 2⟩, 2)
  receivedAt : Compose.DatabaseId → Nat → Option Nat
  seen : Nat
  beginAt : Nat
  returned : early.append ≤ seen
  received : receivedAt db 2 = some seen
  ordered : seen ≤ beginAt
  upload : beginAt ≤ nextIssue

/-- The same serving scope supplies both table commits.
The later table is the maintained packed replacement, not a native L0 inference. -/
structure Gates (m : Material R) where
  samples : ServingAuthority.Samples
  db : Compose.DatabaseId
  through : ServingAuthority.Through samples db
  a : TableCommit.First m.oldDigest
  b : TableCommit.Second m.oldDigest m.fileDigest
  database : m.db = 1
  firstDb : a.work.db = db
  secondDb : b.work.db = db
  firstGrant : a.work.current = samples.grants 9
  secondGrant : b.work.current = samples.grants 13
  firstWindow : a.reserve = (through 0 (by decide)).reserve
  secondWindow : b.reserve = (through 4 (by decide)).reserve
  beforeCut : samples.occupant 12 db ⟨0, 2⟩ 2 = SecondFlush.promoted
  afterCut : samples.occupant 13 db ⟨0, 2⟩ 2 = Schedule.advance SecondFlush.promoted .cut
  firstMark : Nat
  early : Upload
  late : Upload
  firstBasis : a.work.basis.erase = early.planned
  secondBasis : b.work.basis.erase = late.planned
  firstOrdered : a.checked ≤ early.issued
  delivery : Delivery db early b.issued
  secondOrdered : b.checked ≤ late.issued

structure Run (R : Type) where
  row : Nat → R
  first : R
  data : R
  material : Material R
  codec : Codec R
  gates : Gates material

namespace Run

variable (r : Run R)

def initial : RootAppend.Request :=
  ⟨r.material.db, 6, 8, r.gates.firstMark, predecessor r.material.oldDigest,
    r.material.hash, r.material.enc⟩

def nextRoot : RootAppend.Request :=
  ⟨r.material.db, 11, 12, r.material.mark, TableCommit.packedFile r.material.fileDigest,
    r.material.hash, r.material.enc⟩

def earlier := r.gates.early.checks r.gates.a.issued r.gates.a.checked
def later := r.gates.late.checks r.gates.b.issued r.gates.b.checked

theorem earlyFences : RootAppend.Fences r.earlier := r.gates.early.fences r.gates.a.margin_ok
theorem lateFences : RootAppend.Fences r.later := r.gates.late.fences r.gates.b.margin_ok

def reserve (n : Nat) (lo : 8 ≤ n) (hi : n ≤ 14) : Reservation 2 n :=
  cast (congrArg (Reservation 2) (show 8 + (n - 8) = n by omega))
    (r.gates.through (n - 8) (by omega)).reserve

def nine := r.codec.putTable 9 r.data r.gates.a.entry.1 r.gates.a.entry.2
def ten := r.codec.putSection 10 r.nine r.initial.publish
def eleven := r.codec.putSection 11 r.ten r.initial.cover

/-- Totalize only for the keeper API.
No post-cut record participates in the seal used to build twelve. -/
def prefixRows : Nat → R
  | 9 => r.nine
  | 10 => r.ten
  | 11 => r.eleven
  | n => r.row n

def frozenTip := SecondFlush.payload r.row r.first r.data r.prefixRows
def twelve := r.codec.putCut 12 r.eleven r.frozenTip.1 r.frozenTip.2
def thirteen := r.codec.putTable 13 r.twelve r.gates.b.entry.1 r.gates.b.entry.2
def fourteen := r.codec.putSection 14 r.thirteen r.nextRoot.publish
def fifteen := r.codec.putSection 15 r.fourteen r.nextRoot.cover

def suffix : Nat → R
  | 12 => r.twelve
  | 13 => r.thirteen
  | 14 => r.fourteen
  | 15 => r.fifteen
  | n => r.prefixRows n

def owner : Nat → Option (R × Control R)
  | 9 => some (r.data, .table r.gates.a.entry)
  | 10 => some (r.nine, .sectionAt r.initial.publish)
  | 11 => some (r.ten, .sectionAt r.initial.cover)
  | 12 => some (r.eleven, .cut r.frozenTip)
  | 13 => some (r.twelve, .table r.gates.b.entry)
  | 14 => some (r.thirteen, .sectionAt r.nextRoot.publish)
  | 15 => some (r.fourteen, .sectionAt r.nextRoot.cover)
  | _ => none

def readTable (record : R) :=
  match r.codec.read r.owner record with
  | some (.table e) => some e
  | _ => none

def sectionAt (record : R) :=
  match r.codec.read r.owner record with
  | some (.sectionAt s) => some s
  | _ => none

def own (record : R) :=
  match r.codec.read r.owner record with
  | some (.cut tip) => some tip
  | _ => none

def input : PublishedSuccessor.Input R where
  row := r.row
  first := r.first
  data := r.data
  suffix := r.suffix
  db := r.material.db
  oldDigest := r.material.oldDigest
  mark := r.material.mark
  maskingBase := r.material.maskingBase
  fileDigest := r.material.fileDigest
  hash := r.material.hash
  enc := r.material.enc
  tag := r.material.tag
  project := r.material.project
  digest := r.material.digest
  readTable := r.readTable
  sectionAt := r.sectionAt
  own := r.own
  earlier := r.earlier
  later := r.later
  reserve := r.reserve

theorem liveReserve (i : Nat) (hi : i < 7) :
    r.input.reserve (8+i) (by omega) (by omega) = (r.gates.through i hi).reserve := by
  have choices : i = 0 ∨ i = 1 ∨ i = 2 ∨ i = 3 ∨ i = 4 ∨ i = 5 ∨ i = 6 := by omega
  rcases choices with rfl | rfl | rfl | rfl | rfl | rfl | rfl <;> rfl

theorem slots (P : Nat → R → Prop)
    (table : ∀ n prev t p, P n (r.codec.putTable n prev t p))
    (sect : ∀ n prev s, P n (r.codec.putSection n prev s))
    (cut : ∀ n prev tx «seal», P n (r.codec.putCut n prev tx «seal»))
    (n : Nat) (lo : 9 ≤ n) (hi : n ≤ 15) : P n (r.suffix n) := by
  have cases' : n = 9 ∨ n = 10 ∨ n = 11 ∨ n = 12 ∨ n = 13 ∨ n = 14 ∨ n = 15 := by omega
  rcases cases' with rfl | rfl | rfl | rfl | rfl | rfl | rfl
  · exact table 9 r.data r.gates.a.entry.1 r.gates.a.entry.2
  · exact sect 10 r.nine r.initial.publish
  · exact sect 11 r.ten r.initial.cover
  · exact cut 12 r.eleven r.frozenTip.1 r.frozenTip.2
  · exact table 13 r.twelve r.gates.b.entry.1 r.gates.b.entry.2
  · exact sect 14 r.thirteen r.nextRoot.publish
  · exact sect 15 r.fourteen r.nextRoot.cover

theorem sealedTip : r.frozenTip = (48, r.input.seal) := rfl

theorem readNine : r.codec.read r.owner r.nine = some (.table r.gates.a.entry) := by
  have h := r.gates.a.read_slotNine r.codec r.data r.owner rfl
  rw [r.gates.a.slotNine_eq, r.gates.a.committed] at h
  exact h

theorem readTen : r.codec.read r.owner r.ten = some (.sectionAt r.initial.publish) :=
  r.codec.read_emit r.owner 10 r.nine (.sectionAt r.initial.publish) rfl

theorem readEleven : r.codec.read r.owner r.eleven = some (.sectionAt r.initial.cover) :=
  r.codec.read_emit r.owner 11 r.ten (.sectionAt r.initial.cover) rfl

theorem readTwelve : r.codec.read r.owner r.twelve = some (.cut r.frozenTip) :=
  r.codec.read_emit r.owner 12 r.eleven (.cut r.frozenTip) rfl

theorem readThirteen : r.codec.read r.owner r.thirteen = some (.table r.gates.b.entry) :=
  r.codec.read_emit r.owner 13 r.twelve (.table r.gates.b.entry) rfl

theorem readFourteen : r.codec.read r.owner r.fourteen = some (.sectionAt r.nextRoot.publish) :=
  r.codec.read_emit r.owner 14 r.thirteen (.sectionAt r.nextRoot.publish) rfl

theorem readFifteen : r.codec.read r.owner r.fifteen = some (.sectionAt r.nextRoot.cover) :=
  r.codec.read_emit r.owner 15 r.fourteen (.sectionAt r.nextRoot.cover) rfl

theorem decoded : PublishedSuccessor.Decoded r.input where
  projected := r.material.roundtrip _
  mask := Nat.le_min.mpr ⟨r.material.observed, r.material.bounded⟩
  early := r.earlyFences.accepts
  late := r.lateFences.accepts
  tableA := by
    change r.readTable r.nine = _
    rw [readTable, r.readNine] <;> rfl
  publishA := by
    change r.sectionAt r.ten = _
    rw [sectionAt, r.readTen] <;> rfl
  coverA := by
    change r.sectionAt r.eleven = _
    rw [sectionAt, r.readEleven] <;> rfl
  cut := by
    change r.own r.twelve = _
    rw [own, r.readTwelve] <;> rfl
  tableB := by
    change r.readTable r.thirteen = _
    rw [readTable, r.readThirteen] <;> rfl
  publishB := by
    change r.sectionAt r.fourteen = _
    rw [sectionAt, r.readFourteen] <;> rfl
  coverB := by
    change r.sectionAt r.fifteen = _
    rw [sectionAt, r.readFifteen] <;> rfl

theorem readback :
    (r.input.previous.bind fun slot => slot.winner) = some (r.input.tag r.input.old) ∧
    r.input.own (r.input.rows (r.reserve 11 (by decide) (by decide)).window.position) =
      some (48, r.input.seal) ∧
    (r.input.current.bind fun slot => slot.winner) = some r.input.written.catalog :=
  PublishedSuccessor.readback r.input r.decoded

/-- Replaying the first cover in the final slot leaves the keeper commit intact.
Its backlink still names ten. It cannot complete the second readback. -/
def crossed : PublishedSuccessor.Input R :=
  { r.input with suffix := fun n => if n = 15 then r.eleven else r.suffix n }

theorem crossed_cover :
    Committed (SuccessorRun.through15 r.row r.first r.data r.crossed.suffix) 2 15 ∧
    r.crossed.current = none ∧ ¬ PublishedSuccessor.Decoded r.crossed := by
  have wrong : r.crossed.sectionAt (r.crossed.rows 15) ≠
      some (.cover ⟨11, r.crossed.base.catalog⟩ 14) := by
    change r.sectionAt r.eleven ≠ _
    rw [sectionAt, r.readEleven]
    intro same
    have link := congrArg (fun s : NativePublication.Positioned.Section =>
      match s with | .cover _ p => p | .publish _ _ => 0) (Option.some.inj same)
    exact (by decide : (10 : Nat) ≠ 14) link
  refine ⟨PublishedSuccessor.committed_controls r.crossed, ?_, fun h => wrong h.coverB⟩
  unfold PublishedSuccessor.Input.current
  rw [Reservation.next, Reservation.next, Reservation.next, Plan.readback]
  exact ite_eq_right (fun h => wrong h.2.2)

/-- An altered record at the same physical position fails the owner comparison.
This only separates changes visible in R, not colliding encodings. -/
theorem changed_cut (record : R) (pos : r.codec.position record = some 12)
    (changed : record ≠ r.twelve) : r.own record = none := by
  have slot : r.owner 12 = some (r.eleven, .cut r.frozenTip) := rfl
  have different : record ≠ r.codec.emit 12 r.eleven (.cut r.frozenTip) := changed
  simp [own, Codec.read, pos, slot, different]

end Run

/-- Same quiet schedule, with custody of the ordinary tail alone at thirteen.
The late root is left to the owner of the two-file page layout. -/
structure L0Gates (m : Material R) where
  samples : ServingAuthority.Samples
  db : Compose.DatabaseId
  through : ServingAuthority.Through samples db
  a : TableCommit.First m.oldDigest
  b : TableCommit.L0 m.oldDigest m.fileDigest
  database : m.db = 1
  firstDb : a.work.db = db
  secondDb : b.work.db = db
  firstGrant : a.work.current = samples.grants 9
  secondGrant : b.work.current = samples.grants 13
  firstSeat : samples.occupant 9 db ⟨0, 2⟩ 2 = FrozenPredecessor.writer
  beforeCut : samples.occupant 12 db ⟨0, 2⟩ 2 = SecondFlush.promoted
  afterCut : samples.occupant 13 db ⟨0, 2⟩ 2 = Schedule.advance SecondFlush.promoted .cut
  firstMark : Nat
  early : Upload
  late : Upload
  firstBasis : a.work.basis.erase = early.planned
  secondBasis : b.work.basis.erase = late.planned
  firstOrdered : a.checked ≤ early.issued
  delivery : Delivery db early b.issued
  secondOrdered : b.checked ≤ late.issued

structure L0 (R : Type) where
  row : Nat → R
  first : R
  data : R
  material : Material R
  codec : Codec R
  gates : L0Gates material

namespace L0

variable (r : L0 R)

def initial : RootAppend.Request :=
  ⟨r.material.db, 6, 8, r.gates.firstMark, predecessor r.material.oldDigest,
    r.material.hash, r.material.enc⟩

def earlier := r.gates.early.checks r.gates.a.issued r.gates.a.checked
def later := r.gates.late.checks r.gates.b.issued r.gates.b.checked

theorem earlyFences : RootAppend.Fences r.earlier := r.gates.early.fences r.gates.a.margin_ok
theorem lateFences : RootAppend.Fences r.later := r.gates.late.fences r.gates.b.margin_ok

def nine := r.gates.a.slotNine r.codec r.data
def ten := r.codec.putSection 10 r.nine r.initial.publish
def eleven := r.codec.putSection 11 r.ten r.initial.cover

def prefixRows : Nat → R
  | 9 => r.nine
  | 10 => r.ten
  | 11 => r.eleven
  | n => r.row n

def frozenTip := SecondFlush.payload r.row r.first r.data r.prefixRows
def twelve := r.codec.putCut 12 r.eleven r.frozenTip.1 r.frozenTip.2
def thirteen :=
  r.codec.putTable r.gates.b.reserve.window.position r.twelve r.gates.b.entry.1 r.gates.b.entry.2

def suffix : Nat → R
  | 12 => r.twelve
  | 13 => r.thirteen
  | n => r.prefixRows n

def owner : Nat → Option (R × Control R)
  | 9 => some (r.data, .table r.gates.a.entry)
  | 10 => some (r.nine, .sectionAt r.initial.publish)
  | 11 => some (r.ten, .sectionAt r.initial.cover)
  | 12 => some (r.eleven, .cut r.frozenTip)
  | 13 => some (r.twelve, .table r.gates.b.entry)
  | _ => none

def readTable (record : R) :=
  match r.codec.read r.owner record with
  | some (.table e) => some e
  | _ => none

theorem readNine : r.codec.read r.owner r.nine = some (.table r.gates.a.entry) := by
  have h := r.gates.a.read_slotNine r.codec r.data r.owner rfl
  rw [r.gates.a.committed] at h
  exact h

theorem readThirteen : r.codec.read r.owner r.thirteen = some (.table r.gates.b.entry) := by
  rw [thirteen, r.gates.b.position]
  exact r.codec.read_emit r.owner 13 r.twelve (.table r.gates.b.entry) rfl

theorem admitted :
    r.readTable r.thirteen = some (1, TableCommit.tailRecord r.material.fileDigest) ∧
    (r.readTable r.thirteen).map (fun e => Repr.Catalog.publish (before r.material.oldDigest)
      53 e.2) = some (TableCommit.l0Hot r.material.oldDigest r.material.fileDigest, .applied) := by
  have h := r.gates.b.admitted
  rw [r.gates.b.committed, r.gates.b.position] at h
  rw [readTable, r.readThirteen]
  exact ⟨rfl, h⟩

def firstEdit := r.initial.edit r.material.tag ⟨0, NativePublication.empty (List R)⟩
  r.earlier [] r.gates.early.debt r.gates.early.jobs

def received :=
  if r.gates.delivery.receivedAt r.gates.db r.firstEdit.tag = some r.gates.delivery.seen
  then some r.firstEdit else none

/-- Availability of the first edit precedes the second issue.
The seal reads only the prefix up to the corresponding cover. -/
theorem observed :
    r.initial.sections r.earlier [] r.gates.early.debt r.gates.early.jobs =
      [(10, r.initial.publish), (11, r.initial.cover)] ∧
    SecondFlush.observed r.row r.first r.data r.prefixRows r.initial.id.digest 10 r.received =
      some (r.material.tag r.initial.id.digest, r.frozenTip) ∧
    r.gates.early.append ≤ r.gates.b.issued ∧
    r.gates.b.work.basis.erase = r.gates.late.refreshed := by
  have path := RootAppend.quiet r.initial r.material.tag ⟨0, NativePublication.empty (List R)⟩
    r.earlier r.earlyFences r.gates.early.debt r.gates.early.jobs r.gates.early.done
    (r.gates.through 1 (by decide)).reserve (r.gates.through 2 (by decide)).reserve
  rw [Reservation.next, Reservation.next] at path
  have edit : r.firstEdit = SecondFlush.book r.initial.id.digest
      (r.material.tag r.initial.id.digest) r.earlier := path.2
  have tag : r.firstEdit.tag = 2 := by
    rw [edit, SecondFlush.book, Plan.finish, ite_eq_left r.earlyFences.accepts, Plan.registered,
      (covered_iff (boundary r.initial.id.digest) (by decide : 6 ≤ 8)).2 rfl] <;> rfl
  have delivered : r.received = some r.firstEdit := by
    unfold received
    rw [tag, ite_eq_left r.gates.delivery.received]
  refine ⟨path.1, ?_, Nat.le_trans r.gates.delivery.returned
    (Nat.le_trans r.gates.delivery.ordered r.gates.delivery.upload),
    r.gates.secondBasis.trans r.gates.late.current⟩
  rw [delivered, edit]
  exact (SecondFlush.selected r.row r.first r.data r.prefixRows r.initial.id.digest
    (r.material.tag r.initial.id.digest) r.earlier r.earlyFences.accepts
    (r.gates.through 3 (by decide)).reserve).1

/-- Use the current occupant before and after the cut.
The old window cannot authorize the subsequent table append. -/
theorem locked :
    let held := (r.gates.through 3 (by decide)).reserve
    let table := (r.gates.through 4 (by decide)).reserve
    Schedule.Appends held.writer .cut ∧
    table.writer = Schedule.advance held.writer .cut ∧
    table.writer = r.gates.b.reserve.writer ∧
    ¬ Schedule.HeldPrefix table.writer held.window 2 2 held.appliedEpoch 11 (some 2) ∧
    r.gates.b.work.commit r.gates.b.reserve (before r.material.oldDigest)
      (TableCommit.frozenUpload r.material.oldDigest r.material.fileDigest) =
        r.readTable r.thirteen := by
  intro held table
  have prior : held.writer = SecondFlush.promoted := r.gates.beforeCut
  have next : table.writer = Schedule.advance held.writer .cut := by
    rw [prior]
    exact r.gates.afterCut
  have cut := SecondFlush.locked held (by rw [prior] <;> rfl)
  refine ⟨cut.1, next, r.gates.afterCut, ?_, r.gates.b.locked.2.2.trans r.admitted.1.symm⟩
  rw [next]
  exact cut.2.2

theorem committed : Committed (SuccessorRun.controlState r.row r.first r.data r.suffix 13) 2 13 :=
  (SuccessorRun.control_step r.row r.first r.data r.suffix 12 (by decide) (by decide)).2.2.2.2.1

/-- Reopen both table controls from the same committed log.
Owner comparisons are local to this trace and require retained evidence. -/
theorem committed_prefix :
    let s := SuccessorRun.controlState r.row r.first r.data r.suffix 13
    Reachable HistoryA.hash [] s ∧ Committed s 2 13 ∧
    (r.readTable (history s 9)).map (fun e => Repr.Catalog.publish {} 49 e.2) =
      some (before r.material.oldDigest, .applied) ∧
    r.codec.read r.owner (history s 10) = some (.sectionAt r.initial.publish) ∧
    r.codec.read r.owner (history s 11) = some (.sectionAt r.initial.cover) ∧
    r.codec.read r.owner (history s 12) = some (.cut r.frozenTip) ∧
    (r.readTable (history s 13)).map (fun e => Repr.Catalog.publish
      (before r.material.oldDigest) 53 e.2) =
        some (TableCommit.l0Hot r.material.oldDigest r.material.fileDigest, .applied) ∧
    (TableCommit.l0Hot r.material.oldDigest r.material.fileDigest).live =
      [predecessor r.material.oldDigest, TableCommit.tailFile r.material.fileDigest] := by
  intro s
  refine ⟨(SuccessorRun.control_prefix r.row r.first r.data r.suffix 13 (by decide)).reachable
    (SuccessorRun.reachable r.row r.first r.data), r.committed, ?_,
    r.codec.read_emit r.owner 10 r.nine (.sectionAt r.initial.publish) rfl,
    r.codec.read_emit r.owner 11 r.ten (.sectionAt r.initial.cover) rfl,
    r.codec.read_emit r.owner 12 r.eleven (.cut r.frozenTip) rfl,
    r.admitted.2, TableCommit.l0_live _ _⟩
  have h := r.gates.a.admitted
  rw [r.gates.a.committed, r.gates.a.position] at h
  change (r.readTable r.nine).map (fun e => Repr.Catalog.publish {} 49 e.2) = _
  rw [readTable, r.readNine]
  exact h

/-- Feed the first decision's actual catalog into the second decision.
Both publication receipts survive, and neither lifetime has a removal. -/
theorem catalog (packed : Nat) :
    let s := SuccessorRun.controlState r.row r.first r.data r.suffix 13
    let final := TableCommit.l0Hot r.material.oldDigest r.material.fileDigest
    ((r.readTable (history s 9)).map (fun e => Repr.Catalog.publish {} 49 e.2)).bind
      (fun result => match result with
        | (prior, .applied) => (r.readTable (history s 13)).map
            (fun e => Repr.Catalog.publish prior 53 e.2)
        | (_, .alreadyApplied) | (_, .refused _) => none) = some (final, .applied) ∧
    final.applied = [(53, TableCommit.tailRecord r.material.fileDigest),
      (49, boundaryOutput r.material.oldDigest)] ∧
    final.life = [⟨predecessor r.material.oldDigest, 49, none⟩,
      ⟨TableCommit.tailFile r.material.fileDigest, 53, none⟩] ∧
    final.live ≠ (hot r.material.oldDigest (TableCommit.packedFile packed)).live := by
  intro s final
  obtain ⟨_, _, first, _, _, _, second, _⟩ := r.committed_prefix
  refine ⟨?_, rfl, rfl, (TableCommit.packed_excluded _ _ packed).2.2⟩
  rw [first]
  exact second

end L0
end
end RTDB.System.Multi.ProducedSuffix
