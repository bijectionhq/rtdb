import RTDB.System.Multi.GuardedClock
import RTDB.System.Multi.MultiRoot
import RTDB.System.Multi.PublicationReentry

set_option autoImplicit false

namespace RTDB.System.Multi.MultiRoot.Advance

open _root_.Logkeeper.Composition _root_.Logkeeper.Composition.Published
open RTDB.Log.RootStore (Object Opens RootPolicy RootRef Transfer barrier delivered_barrier receiveMany receiver select successive uploaded_transfer)
open _root_.Logkeeper.Ideal _root_.Logkeeper.Ideal.Export
open RTDB.Repr.Catalog.Pages
open CheckpointMaterial (required)
open RootPublication (Plan margin)
open NativePublication.Positioned (Section)
open ProducedSuffix (Control L0 Upload)
open RecoveredImage (Header)

noncomputable section
set_option maxRecDepth 16384
set_option maxHeartbeats 500000

variable {R : Type} (r : L0 R) (codec : Codec FrozenClock.Clock)

def tree := GuardedClock.root r.material.db r.material.hash codec
def digest := r.material.hash (codec.encode GuardedClock.payload)
def rewrite := ExplicitCompaction.job (digest r codec)

/-- The catalog-only path takes RootCut::Head at the applied rewrite.
No new table group, Own cut or intervening puncture is encoded here. -/
def plan : Plan :=
  ⟨CheckpointMaterial.identity r.material.hash r.material.enc (tree r codec), 2, 18, [], [], none⟩

def written (mark : Nat) : Header (List R) :=
  let h := CheckpointMaterial.frozen r.material.hash r.material.enc (tree r codec) mark
  ⟨h.through, h.frontier, h.mask, r.material.tag h.catalog, h.owed⟩

def publish : Section := .publish (plan r codec).id 58
def cover : Section := .cover (plan r codec).id (plan r codec).publishAt

/- External control encodings occupy 16, 17, 21 and 22.
The caller owes their control-only interpretation and authority.
The sealed prefix includes the rewrite and excludes both root records. -/
variable (control : Nat → R → R)

def seventeen := control 17 (control 16 (MultiRoot.fifteen r))
def eighteen := r.codec.putTable 18 (seventeen r control) 1 (rewrite r codec)
def nineteen := r.codec.putSection 19 (eighteen r codec control) (publish r codec)
def twenty := r.codec.putSection 20 (nineteen r codec control) (cover r codec)

def suffix : Nat → R
  | 16 => control 16 (MultiRoot.fifteen r)
  | 17 => seventeen r control
  | 18 => eighteen r codec control
  | 19 => nineteen r codec control
  | 20 => twenty r codec control
  | 21 => control 21 (twenty r codec control)
  | 22 => control 22 (control 21 (twenty r codec control))
  | n => MultiRoot.suffix r n

def owner : Nat → Option (R × Control R)
  | 18 => some (seventeen r control, .table (1, rewrite r codec))
  | 19 => some (eighteen r codec control, .sectionAt (publish r codec))
  | 20 => some (nineteen r codec control, .sectionAt (cover r codec))
  | n => MultiRoot.owner r n

def state := SuccessorRun.controlState r.row r.first r.data (suffix r codec control)
def rows := history (state r codec control 22)

/-- Snapshot just before the reserved rewrite. Tokens three and two
identify the fresh tip and catalog, independently of their contents.
The sampled ledger retains both issuers of the quiet L0 history. -/
def capture : TableCommit.Basis :=
  let prior := (ProducedSuffix.Quiet.afterCover 18).rs
  ⟨prior.lsn + 1, 3, prior.stamp.row, 2, ProducedSuffix.Quiet.lineage⟩

theorem stableCapture (db : Compose.DatabaseId) (e : Nat × Nat)
    (member : e ∈ ProducedSuffix.Quiet.lineage) :
    ExplicitCompaction.markFor ⟨db, capture, 14⟩ e.1 = some e.2 := by
  simp only [ProducedSuffix.Quiet.lineage, List.mem_cons, List.not_mem_nil, or_false] at member
  rcases member with rfl | rfl <;> rfl

/-- Reopen the earlier edit, submit the clock group and build the actual
rewrite carrier from the preceding slot. The scope uses physical 18,
the catalog base is 53, and the batch frontier remains 48.
The scoped receipt lists describe one schedule. Storage and authority
correspondence are supplied separately by guarded. -/
theorem writer :
    let log := history (state r codec control 18)
    let old := r.material.oldDigest
    let tail := r.material.fileDigest
    let work := r.gates.b.work
    let s : TableCommit.Scope := ⟨r.gates.db, capture, 14⟩
    let d := digest r codec
    let submit := ExplicitCompaction.submit (GuardedClock.resident old tail) s d 15
    let send := fun done => (submit done ProducedSuffix.Quiet.lineage).map
      (fun p => r.codec.putTable s.basis.cutAt (log 17) 1 p)
    SecondFlush.observed r.row r.first r.data r.prefixRows r.initial.id.digest 10 r.received =
      some (r.material.tag r.initial.id.digest, r.frozenTip) ∧
    FrozenClock.request old tail work work.done = .append [FrozenClock.clockFile tail] ∧
    FrozenClock.request old tail work [] = .incomplete ∧
    (work.commit r.gates.b.reserve (CheckpointMaterial.before old)
      ((FrozenGroup.entries 48 (FrozenGroup.tail old tail)).bind List.head?)).map
        (fun e => r.codec.putTable 13 (log 12) e.1 e.2) = some (log 13) ∧
    MultiRoot.winner r = some (MultiRoot.written r).catalog ∧
    log 16 = control 16 (log 15) ∧ log 17 = control 17 (log 16) ∧
    send (ExplicitCompaction.receipts s d) = some (log 18) ∧
    send [(s, .put (ExplicitCompaction.file d)), (s, .claim 18 3)] = none ∧
    (ExplicitCompaction.after old tail d).flushed = 48 := by
  intro log old tail work s d submit send
  have incomplete : FrozenClock.request old tail work [] = .incomplete := by
    have plan : FrozenGroup.plan 48 (FrozenGroup.tail old tail) =
        some [FrozenClock.clockFile tail] := by
      simp only [FrozenGroup.plan, FrozenGroup.inputs, FrozenGroup.tail, List.mergeSort_nil]
      rfl
    unfold FrozenClock.request FrozenGroup.submit
    rw [plan, work.same]
    change FrozenGroup.commit work.scope (some work.scope.basis) work.checked
      (work.basis.cutAt - 1) [FrozenClock.clockFile tail]
      (FrozenGroup.ready work.scope 11 [FrozenClock.clockFile tail]) [] = _
    rw [work.cut, Nat.add_sub_cancel, FrozenGroup.atomic _ _ _ _ _ (List.Perm.refl _) []]
    simp [FrozenGroup.receipts, TableCommit.effects]
  have accepted : submit (ExplicitCompaction.receipts s d) ProducedSuffix.Quiet.lineage =
      some (ExplicitCompaction.job d) := by
    have applied : Repr.Catalog.Bounded.decideB (GuardedClock.resident old tail) 58
        (ExplicitCompaction.job d) = .applied := rfl
    have marks := ExplicitCompaction.stable s ProducedSuffix.Quiet.lineage
      (stableCapture r.gates.db)
    have marginOK : RootPublication.margin s.issued 15 = true := by
      show RootPublication.margin 14 15 = true
      decide
    have order : s.issued ≤ 15 := by show 14 ≤ 15; decide
    simp [submit, ExplicitCompaction.submit, applied, marks, order, marginOK]
  have lost : submit [(s, .put (ExplicitCompaction.file d)), (s, .claim 18 3)]
      ProducedSuffix.Quiet.lineage = none := by
    have applied : Repr.Catalog.Bounded.decideB (GuardedClock.resident old tail) 58
        (ExplicitCompaction.job d) = .applied := rfl
    simp [submit, ExplicitCompaction.submit, applied, ExplicitCompaction.receipts]
  refine ⟨r.observed.2.1, (FrozenClock.grouped r).2.2.2.2.2.1, incomplete, ?_,
    (MultiRoot.winners r).2, rfl, rfl, ?_, ?_, (ExplicitCompaction.lifetimes old tail d).2⟩
  · rw [FrozenGroup.tail_commit old tail work r.gates.b.reserve]
    exact congrArg some (show r.codec.putTable 13 (log 12) 1 (TableCommit.tailRecord tail) =
      log 13 by
        change _ = r.thirteen
        rw [ProducedSuffix.L0.thirteen, r.gates.b.position] <;> rfl)
  · unfold send
    rw [accepted] <;> rfl
  · unfold send
    rw [lost] <;> rfl

variable (mark : Nat)

def candidate := PublicationReentry.candidate r.row r.first r.data (suffix r codec control)
  r.material.db (r.material.digest (written r codec mark)) (min mark 18) r.material.maskingBase

def object : Object Nat (List R) (Header (List R)) :=
  ⟨candidate r codec control mark, none, written r codec mark⟩

theorem basis :
    (plan r codec).publishAt = 19 ∧ (plan r codec).endAt = 20 ∧
    (plan r codec).id.through = (candidate r codec control mark).ref.through ∧
    HistoryA.basis.version (candidate r codec control mark).ref.through =
      some (written r codec mark).frontier ∧
    (written r codec mark).frontier = 58 ∧
    (written r codec mark).catalog = r.material.tag (plan r codec).id.digest ∧
    (state r codec control 15) =
      SuccessorRun.through15 r.row r.first r.data (MultiRoot.suffix r) :=
  ⟨rfl, rfl, rfl, rfl, rfl, rfl, rfl⟩

/-- The two catalog folds use the actual table controls of the same history.
The earlier page still names two files. The new one names only file 3. -/
theorem descriptors :
    let read := r.codec.read (owner r codec control)
    let log := rows r codec control
    let old := r.material.oldDigest
    let tail := r.material.fileDigest
    let next := ExplicitCompaction.after old tail (digest r codec)
    FrozenGroup.entries 48 (FrozenGroup.tail old tail) =
      (r.readTable (log 13)).map (fun e => [e]) ∧
    read (log 18) = some (.table (1, rewrite r codec)) ∧
    ((r.readTable (log 13)).map (fun e =>
      Repr.Catalog.publish (CheckpointMaterial.before old) 53 e.2)).bind
        (fun result => match result with
          | (c, .applied) => some (Repr.Catalog.publish c 58 (rewrite r codec))
          | (_, .alreadyApplied) | (_, .refused _) => none) = some (next, .applied) ∧
    (required (MultiRoot.catalog r)).map Repr.Catalog.File.name = [1, 2] ∧
    required (tree r codec) = next.live ∧ next.live.map Repr.Catalog.File.name = [3] := by
  intro read log old tail next
  exact ⟨(FrozenClock.submitted r).1,
    r.codec.read_emit (owner r codec control) 18 (seventeen r control)
      (.table (1, rewrite r codec)) rfl,
    ExplicitCompaction.from_emission r (digest r codec), rfl, rfl, rfl⟩

/-- The idle controls are projected to beacon slots for recorder replay only.
The clean writer cannot justify an Own flush here. Native catalog_due also
checks the changed catalog image, settled seat and absence of live rows. -/
theorem head_replay :
    let rs := Schedule.absorb (Schedule.absorb (Schedule.absorb SecondFlush.finished
      .beacon) .beacon) (.file .batches)
    rs.lsn = 18 ∧ rs.stamp.row = 8 ∧ SecondFlush.beginCut rs = none ∧
    Schedule.replay Schedule.verify rs [.publish rs.current, .beacon, .beacon, .beacon] =
      some { rs with lsn := 22, stored := some rs.current } := by
  rw [SecondFlush.replay.2.2.2.2.2.2, SecondFlush.replay.2.2.2.1]
  exact ⟨rfl, rfl, rfl, rfl⟩

/-- Example local lease ticks. The ledger survey and its completeness
are observations, independent of packet positions and application time. -/
def quiet (ends : List (Nat × Nat)) : Upload :=
  ⟨16, 17, 18, by decide, by decide, by decide, by decide, by decide,
    ends, ends, rfl, [], rfl, 18, [.ran, .armed], by simp⟩

variable (u : Upload) (issued checked : Nat)

def book := (plan r codec).finish (written r codec mark).catalog (MultiRoot.book r)
  (u.checks issued checked)

def sectionAt (row : R) :=
  match r.codec.read (owner r codec control) row with
  | some (.sectionAt s) => some s
  | _ => none

def current := (plan r codec).readback (written r codec mark).frontier
  (written r codec mark).catalog (MultiRoot.book r) (u.checks issued checked)
  (rows r codec control) (fun row => (r.readTable row).map Prod.fst)
  (sectionAt r codec control) 19 19 20

def winner := (current r codec control mark u issued checked).bind fun slot => slot.winner

theorem readback :
    current r codec control mark u issued checked =
      some ((book r codec mark u issued checked).value.roots 18) := by
  have pub : sectionAt r codec control (rows r codec control 19) = some (publish r codec) := by
    change sectionAt r codec control (nineteen r codec control) = _
    have got : r.codec.read (owner r codec control) (nineteen r codec control) =
        some (.sectionAt (publish r codec)) :=
      r.codec.read_emit (owner r codec control) 19 (eighteen r codec control) (.sectionAt (publish r codec)) rfl
    rw [sectionAt, got] <;> rfl
  have cov : sectionAt r codec control (rows r codec control 20) = some (cover r codec) := by
    change sectionAt r codec control (twenty r codec control) = _
    have got : r.codec.read (owner r codec control) (twenty r codec control) =
        some (.sectionAt (cover r codec)) :=
      r.codec.read_emit (owner r codec control) 20 (nineteen r codec control) (.sectionAt (cover r codec)) rfl
    rw [sectionAt, got] <;> rfl
  exact RegisterObservation.registeredSlot (plan r codec) (written r codec mark).frontier
    (written r codec mark).catalog (MultiRoot.book r) (u.checks issued checked)
    (rows r codec control) (fun row => (r.readTable row).map Prod.fst)
    (sectionAt r codec control) 18 (book r codec mark u issued checked) rfl rfl rfl pub cov

open NativePublication (Tagged)
open RootPublication (Checks single boundary)

/-- The first two committed publications leave the later rewrite slot vacant. -/
private theorem beforeRewrite (a b : Nat) (old current : List R) (u v : Checks)
    (early : u.accepts = true) (late : v.accepts = true)
    (prior done : Tagged (List R))
    (start : prior = (boundary a).finish old ⟨0, NativePublication.empty (List R)⟩ u)
    (finish : done = (single b).finish current prior v) :
    done.value.epoch = 2 ∧ (done.value.roots 18).winner = none := by
  have first : (boundary a).closed = true :=
    (RootPublication.covered_iff (boundary a) (by decide : 6 ≤ 8)).2 rfl
  have second : (single b).closed = true :=
    (RootPublication.covered_iff (single b) (by decide : 11 ≤ 12)).2 rfl
  rw [finish, start]
  simp only [Plan.finish, early, late, Plan.registered, first, second, ite_true]
  exact ⟨rfl, rfl⟩

theorem vacant :
    (MultiRoot.book r).value.epoch = 2 ∧
    ((MultiRoot.book r).value.roots 18).winner = none :=
  beforeRewrite r.initial.id.digest (MultiRoot.base r).catalog
    (r.material.tag r.initial.id.digest) (MultiRoot.written r).catalog r.earlier r.later
    r.earlyFences.accepts r.lateFences.accepts (MultiRoot.prior r) (MultiRoot.book r) rfl rfl

private theorem wonAt {D : Type} (p : Plan) (prior done : Tagged D) (catalog : D)
    (checks : Checks) (n : Nat) (formed : done = p.finish catalog prior checks)
    (atSlot : p.id.through = n)
    (accepted : checks.accepts = true) (fresh : prior.value.epoch ≤ p.epoch)
    (free : (prior.value.roots n).winner = none)
    (ready : p.unrooted = none) (ordered : n ≤ p.start) :
    (done.value.roots n).winner = some catalog := by
  subst n
  rw [formed, Plan.finish, ite_eq_left accepted]
  exact RootPublication.winner fresh free ready ordered

theorem selected (room : margin issued checked = true) :
    let p := plan r codec
    p.afterPass u.debt u.jobs = p ∧
    winner r codec control mark u issued checked = some (written r codec mark).catalog := by
  intro p
  constructor
  · unfold Plan.afterPass
    rw [ite_eq_left u.done] <;> rfl
  · exact RegisterObservation.readWinner (readback r codec control mark u issued checked)
      (wonAt p (MultiRoot.book r) (book r codec mark u issued checked)
        (written r codec mark).catalog (u.checks issued checked) 18 rfl rfl
        (u.fences room).accepts (Nat.le_of_eq (vacant r).1) (vacant r).2 rfl (Nat.le_refl 18))

/-- Compare the two outcomes at one slot with the same predecessor, catalog and issuer
walk. Only the refreshed ledger sample changes. -/
def Refresh {D : Type} (p : Plan) (prior done : Tagged D) (catalog : D)
    (checks : Checks) (n : Nat) (ends : List (Nat × Nat)) : Prop :=
  let staged := (p.finish catalog prior { checks with refreshed := ends }).value.roots n
  staged.protects catalog ∧ staged.winner = none ∧ (done.value.roots n).winner = some catalog

private theorem movedAt {D : Type} (p : Plan) (prior done : Tagged D) (catalog : D)
    (checks : Checks) (n : Nat) (formed : done = p.finish catalog prior checks)
    (atSlot : p.id.through = n)
    (accepted : checks.accepts = true) (fresh : prior.value.epoch ≤ p.epoch)
    (free : (prior.value.roots n).winner = none)
    (ready : p.unrooted = none) (ordered : n ≤ p.start)
    (ends : List (Nat × Nat)) (different : checks.planned ≠ ends) :
    Refresh p prior done catalog checks n ends := by
  subst n done
  exact RootPublication.orphan_or_lost_reply checks fresh free ready ordered accepted ends different

/-- A changed issuer observation prevents promotion even after staging.
Neither the header digest nor the recorded file changes. -/
theorem moved (room : margin issued checked = true) (ends : List (Nat × Nat))
    (different : u.planned ≠ ends) :
    Refresh (plan r codec) (MultiRoot.book r) (book r codec mark u issued checked)
      (written r codec mark).catalog (u.checks issued checked) 18 ends :=
  movedAt (plan r codec) (MultiRoot.book r) (book r codec mark u issued checked)
    (written r codec mark).catalog (u.checks issued checked) 18 rfl rfl
    (u.fences room).accepts (Nat.le_of_eq (vacant r).1) (vacant r).2 rfl
    (Nat.le_refl 18) ends different

variable [DecidableEq R]

def durable := barrier (MultiRoot.durable r []) (candidate r codec control mark).ref
  (object r codec control mark) [] [] []

variable (keys : List (RootRef Nat (List R))) (policy : RootPolicy Nat (List R)) (noRoot : List R)

def disk := receiver ((winner r codec control mark u issued checked).bind
  (RegisterObservation.carried (object r codec control mark) none))
  (durable r codec control mark) keys

theorem transfer_iff (room : margin issued checked = true)
    (mask : r.material.maskingBase ≤ mark)
    (admits : policy.admits r.material.db (candidate r codec control mark).evidence 18
      (candidate r codec control mark).ref.chain)
    (named : r.material.digest (written r codec mark) ≠ noRoot) :
    Transfer (disk r codec control mark u issued checked keys) policy r.material.digest noRoot
      (candidate r codec control mark) (object r codec control mark) ↔
      (candidate r codec control mark).ref ∈ keys := by
  have valid : (candidate r codec control mark).Checked policy :=
    ⟨Nat.le_min.mpr ⟨mask, Nat.le_trans r.material.bounded (by decide : 11 ≤ 18)⟩,
      Nat.min_le_right mark 18, admits⟩
  have rule := uploaded_transfer (candidate := candidate r codec control mark)
    (obj := object r codec control mark) (hash := r.material.digest)
    ((winner r codec control mark u issued checked).bind
      (RegisterObservation.carried (object r codec control mark) none))
    keys (MultiRoot.durable r []) [] [] [] (by simp) valid named valid
    (show policy.ValidLoss none from trivial) rfl rfl
  have pointer : (winner r codec control mark u issued checked).bind
      (RegisterObservation.carried (object r codec control mark) none) =
        some (candidate r codec control mark).ref := by
    rw [(selected r codec control mark u issued checked room).2]
    simp [RegisterObservation.carried, object]
  exact ⟨fun h => (rule.mp h).2, fun mem => rule.mpr ⟨pointer, mem⟩⟩

omit [DecidableEq R] in
/-- Bind the installed seal to exactly the report history used by the receiver. -/
theorem checkpoint :
    let w := candidate r codec control mark
    (_root_.Logkeeper.Ideal.Checkpoint.mk 18 w.ref.chain (history (state r codec control 18))
      w.evidence).Verified HistoryA.hash [] (state r codec control 18) := by
  intro w
  exact _root_.Logkeeper.Composition.Published.verified_cut HistoryA.inj
    (PublicationReentry.reachable18 r.row r.first r.data (suffix r codec control))
    (PublicationReentry.installed18 r.row r.first r.data (suffix r codec control))

include u in
/-- The survivor consumes a derived transfer. No receipt directory,
local-reader release or all-member native trim is implied. -/
theorem handoff (room : margin issued checked = true)
    (mask : r.material.maskingBase ≤ mark)
    (admits : policy.admits r.material.db (candidate r codec control mark).evidence 18
      (candidate r codec control mark).ref.chain)
    (named : r.material.digest (written r codec mark) ≠ noRoot)
    (received : (candidate r codec control mark).ref ∈ keys) :
    let next := PublicationReentry.survivor r.row r.first r.data (suffix r codec control)
    ThirdTenure.Input next 22 ∧
    CheckpointCovers HistoryA.hash [] next 18 ∧
    Agree (history next) (history (state r codec control 18)) 18 := by
  intro next
  have transfer := (transfer_iff r codec control mark u issued checked keys policy noRoot
    room mask admits named).mpr received
  have result := PublicationReentry.handoff r.row r.first r.data (suffix r codec control)
    (db := r.material.db) (root := r.material.digest (written r codec mark))
    (mask := min mark 18) (base := r.material.maskingBase) transfer
  exact ⟨result.2.1, result.2.2.1, result.2.2.2.1⟩

/-- The prior upload still exists after the new barrier.
This is no longer evidence that the earlier slot wins a fresh read. -/
theorem retained :
    durable r codec control mark (MultiRoot.candidate r).ref = some (MultiRoot.object r) ∧
    durable r codec control mark (candidate r codec control mark).ref =
      some (object r codec control mark) := by
  have pair := successive (MultiRoot.initialStore r) (MultiRoot.candidate r).ref
    (candidate r codec control mark).ref (MultiRoot.object r) (object r codec control mark)
    [] [] [] [] [] (by simp)
  have different : (MultiRoot.candidate r).ref ≠ (candidate r codec control mark).ref := by
    intro same
    exact (by decide : (11 : Nat) ≠ 18)
      (congrArg (fun ref : RootRef Nat (List R) => ref.through) same)
  exact ⟨pair.2.2 different (by simp), pair.2.1⟩

def files (delivered : List (Nat × Nat)) (name : Nat) : Option Bytes :=
  receiveMany (barrier (fun _ => none) (r.material.db, 3) (codec.encode GuardedClock.payload)
    [] [] []) delivered (r.material.db, name)

def reader (floor : Nat) (pages : CheckpointPages Nat) (delivered : List (Nat × Nat)) :=
  RootOpening.openAt r.material.tag r.material.hash r.material.enc codec.decode
    r.material.db 18 (min mark 18) floor (winner r codec control mark u issued checked)
    pages (files r codec delivered)

/-- Compare the completed file delivery with loss of the same name.
The second refusal instead retains the file and top but loses the index.
Direct physical access and continued protection are separate duties. -/
theorem opened (room : margin issued checked = true)
    (mask : r.material.maskingBase ≤ mark)
    (admits : policy.admits r.material.db (candidate r codec control mark).evidence 18
      (candidate r codec control mark).ref.chain)
    (named : r.material.digest (written r codec mark) ≠ noRoot)
    (received : (candidate r codec control mark).ref ∈ keys)
    (floor : Nat) (held : floor ≤ 18) (delivered : List (Nat × Nat)) :
    let d := disk r codec control mark u issued checked keys
    let w := candidate r codec control mark
    let t := tree r codec
    let pages := checkpointPages r.material.hash r.material.enc t
    let read := reader r codec control mark u issued checked floor
    ((r.material.db, 3) ∈ delivered →
      Opens d policy r.material.digest noRoot w (read pages delivered) (t, [GuardedClock.payload])) ∧
    ((r.material.db, 3) ∉ delivered → RootOpening.selected d w.ref (read pages delivered) = none) ∧
    RootOpening.selected d w.ref (read { pages with tables := [] } delivered) = none := by
  intro d w t pages read
  have transfer := (transfer_iff r codec control mark u issued checked keys policy noRoot
    room mask admits named).mpr received
  have found : select d w.ref w.ref = some (object r codec control mark) := transfer.selected
  have won := (selected r codec control mark u issued checked room).2
  have copy : files r codec delivered 3 =
      if (r.material.db, 3) ∈ delivered then some (codec.encode GuardedClock.payload) else none :=
    delivered_barrier (fun _ => none) (r.material.db, 3) (codec.encode GuardedClock.payload)
      [] [] [] (by simp) delivered
  refine ⟨?_, ?_, ?_⟩
  · intro present
    rw [ite_eq_left present] at copy
    exact RootOpening.opened_exact (tag := r.material.tag) (hash := r.material.hash)
      (enc := r.material.enc) (decode := codec.decode) (h := written r codec mark)
      (t := t) (f := GuardedClock.output r.material.hash codec) (files := files r codec delivered)
      (floor := floor) (db := r.material.db) (through := 18) (mask := min mark 18)
      transfer rfl rfl rfl rfl (fun _ => rfl) rfl rfl held won rfl rfl rfl rfl copy
      (codec.decode_encode GuardedClock.payload)
  · intro absent
    rw [ite_eq_right absent] at copy
    unfold RootOpening.selected
    rw [found]
    exact (RootOpening.required_missing (t := t) (f := GuardedClock.output r.material.hash codec)
      (tag := r.material.tag) (hash := r.material.hash) (enc := r.material.enc)
      (files := files r codec delivered) (decode := codec.decode) (db := r.material.db)
      (through := 18) (mask := min mark 18) (floor := floor)
      (winner := winner r codec control mark u issued checked) (h := written r codec mark)
      rfl copy (0, 0) none).1
  · unfold RootOpening.selected
    rw [found]
    change read { pages with tables := [] } delivered (written r codec mark) = none
    have lost : restore r.material.hash r.material.enc (r.material.hash pages.top)
        { pages with tables := [] } = none :=
      (GuardedClock.missing_index r.material.db r.material.hash codec r.material.enc).2
    simp only [read, reader, RootOpening.openAt, lost, Option.bind_none, ite_self]

theorem missing (ends : List (Nat × Nat)) (mask : r.material.maskingBase ≤ mark)
    (admits : policy.admits r.material.db (candidate r codec control mark).evidence 18
      (candidate r codec control mark).ref.chain)
    (named : r.material.digest (written r codec mark) ≠ noRoot) :
    let w := candidate r codec control mark
    let o := object r codec control mark
    let receiverAt := disk r codec control mark (quiet ends) 14 15
    let t := tree r codec
    restore r.material.hash r.material.enc (plan r codec).id.digest
      (checkpointPages r.material.hash r.material.enc t) = some t ∧
    Transfer (receiverAt [w.ref]) policy r.material.digest noRoot w o ∧
    ¬ Transfer (receiverAt []) policy r.material.digest noRoot w o := by
  intro w o receiverAt t
  have rule := transfer_iff r codec control mark (quiet ends) 14 15
  refine ⟨pages_roundtrip _ _ t,
    (rule [w.ref] policy noRoot (by decide) mask admits named).mpr List.mem_cons_self, ?_⟩
  intro h
  exact List.not_mem_nil ((rule [] policy noRoot (by decide) mask admits named).mp h)

/-- One successful sampled branch, from the two actual clock objects to
the new receiver. The upload times are local ticks. The survey, grants,
allocator, access snapshots and media observations still come from outside.
The clock observation says nothing about a document or its retry identity. -/
theorem guarded
    (priorKeys : List (RootRef Nat (List R)))
    (priorAdmits : policy.admits r.material.db (MultiRoot.candidate r).evidence 11
      (MultiRoot.«seal» r).chain)
    (priorNamed : r.material.digest (MultiRoot.written r) ≠ noRoot)
    (priorReceived : (MultiRoot.candidate r).ref ∈ priorKeys)
    (lineage : Nat) (trees : Nat → Option (CheckpointPages Nat))
    (objects : Nat → Nat → Option Bytes) (access : Nat → Repr.Catalog.Cold.Storage)
    (pages : trees lineage = some (checkpointPages r.material.hash r.material.enc (MultiRoot.catalog r)))
    (old : r.material.oldDigest = r.material.hash (codec.encode FrozenClock.first))
    (tail : r.material.fileDigest = r.material.hash (codec.encode FrozenClock.second))
    (first : objects lineage 1 = some (codec.encode FrozenClock.first))
    (second : objects lineage 2 = some (codec.encode FrozenClock.second))
    (direct : ∀ f ∈ required (MultiRoot.catalog r),
      Repr.Catalog.Cold.follow (access lineage) r.material.db 0 f = .opened f)
    (captured : TableCommit.Basis) (ends : List (Nat × Nat))
    (stable : ∀ e ∈ ends, ExplicitCompaction.markFor ⟨r.gates.db, captured, 14⟩ e.1 = some e.2)
    (ordered : r.gates.late.append ≤ 14)
    (grants : ServingAuthority.Current)
    (grant : ServingAuthority.Eligible grants r.gates.db ⟨0, 2⟩ 2)
    (ledger : Reclaim.State) (active : ledger.ended (.session r.gates.db) = none)
    (born : ledger.born (.obj ⟨r.gates.db, 3⟩))
    (held : ¬ ledger.dropped (.obj ⟨r.gates.db, 3⟩))
    (allocated : ledger.allocations (.obj ⟨r.gates.db, 3⟩) = some r.gates.db)
    (safe : ledger.safe)
    (mask : r.material.maskingBase ≤ mark)
    (admits : policy.admits r.material.db (candidate r codec control mark).evidence 18
      (candidate r codec control mark).ref.chain)
    (named : r.material.digest (written r codec mark) ≠ noRoot)
    (received : (candidate r codec control mark).ref ∈ keys)
    (delivered : List (Nat × Nat)) (copied : (r.material.db, 3) ∈ delivered)
    (afterAccess : Repr.Catalog.Cold.Storage)
    (allowed : Repr.Catalog.Cold.follow afterAccess r.material.db 0
      (GuardedClock.output r.material.hash codec) = .opened (GuardedClock.output r.material.hash codec)) :
    let s : TableCommit.Scope := ⟨r.gates.db, captured, 14⟩
    let before := RootOpening.selected (MultiRoot.disk r [] priorKeys) (MultiRoot.candidate r).ref
      (RootOpening.directRead (access lineage) r.material.db
        (RootOpening.fromRegister r.material.project r.material.hash r.material.enc codec.decode
          r.material.db 11 (MultiRoot.base r).mask 11 (MultiRoot.winner r)
          (trees lineage) (objects lineage)))
    let built := ExplicitCompaction.build Prod.fst r.material.hash codec before
      (GuardedClock.resident r.material.oldDigest r.material.fileDigest) s 15
      (ExplicitCompaction.receipts s (digest r codec)) ends
    let log := rows r codec control
    let now := disk r codec control mark (quiet ends) 14 15 keys
    let read := RootOpening.directRead afterAccess r.material.db
      (reader r codec control mark (quiet ends) 14 15 18
        (checkpointPages r.material.hash r.material.enc (tree r codec)) delivered)
    let after := RootOpening.ready (RootOpening.selected now (candidate r codec control mark).ref read)
    r.gates.late.append ≤ s.issued ∧ 15 ≤ (quiet ends).issued ∧
    Reclaim.Compaction.WriterAdmits ledger r.gates.db (fun n => .obj ⟨r.gates.db, n⟩)
      (rewrite r codec) ∧
    built.map (fun p => r.codec.putTable 18 (log 17) 1 p.1) = some (log 18) ∧
    built.map Prod.snd = files r codec delivered 3 ∧
    TwoFile.openFiles Prod.fst before = after ∧
    after = some GuardedClock.payload ∧
    ThirdTenure.Input (PublicationReentry.survivor r.row r.first r.data (suffix r codec control)) 22 := by
  intro s before built log now read after
  have previous := MultiRoot.opened r [] priorKeys policy noRoot codec FrozenClock.first
    FrozenClock.second priorAdmits priorNamed priorReceived lineage 11 (Nat.le_refl 11)
    trees objects access pages old tail first second direct
  obtain ⟨_, authorized, _, _, made, _, _, _⟩ :=
    GuardedClock.install r codec previous s rfl grants grant ledger active born held allocated
      safe 15 ends stable (by decide : 14 ≤ 15) (by decide : 14 + 900000000 < 2 ^ 63)
      (by decide : 15 + 300000000 < 14 + 900000000) (objects lineage)
  have builtEq : built = some (rewrite r codec, codec.encode GuardedClock.payload) := made
  have plain := (opened r codec control mark (quiet ends) 14 15 keys policy noRoot
    (by decide) mask admits named received 18 (Nat.le_refl 18) delivered).1 copied
  have result : Opens now policy r.material.digest noRoot (candidate r codec control mark)
      read (tree r codec, [GuardedClock.payload]) := by
    obtain ⟨o, found, complete, decoded⟩ := plain
    refine ⟨o, found, complete, ?_⟩
    have one : required (tree r codec) = [GuardedClock.output r.material.hash codec] := rfl
    simp [read, RootOpening.directRead, decoded, one, allowed]
  have same := GuardedClock.selected_clock r codec previous result
  have next := handoff r codec control mark (quiet ends) 14 15 keys policy noRoot
    (by decide) mask admits named received
  refine ⟨ordered, (by decide : 15 ≤ 16), authorized, ?_, ?_, same.1, same.2, next.1⟩
  · rw [builtEq] <;> rfl
  · have copy : files r codec delivered 3 =
        if (r.material.db, 3) ∈ delivered then some (codec.encode GuardedClock.payload) else none :=
      delivered_barrier (fun _ => none) (r.material.db, 3) (codec.encode GuardedClock.payload)
        [] [] [] (by simp) delivered
    rw [builtEq, copy, ite_eq_left copied] <;> rfl

end

end RTDB.System.Multi.MultiRoot.Advance

namespace RTDB.System.Multi.MultiRoot.Advance

open _root_.Logkeeper.Composition _root_.Logkeeper.Composition.Published
open RTDB.Log.RootStore (Object RootPolicy RootRef Transfer barrier receiver selected_iff successive uploaded_transfer)
open RTDB.Log.RootObservation (Scope exact_read observe)
open _root_.Logkeeper.Ideal
open RTDB.Repr.Catalog.Pages (Codec)
open RecoveredImage (Header Register)

noncomputable section
set_option maxRecDepth 16384
set_option maxHeartbeats 500000

variable {R : Type} (r : ProducedSuffix.L0 R) (codec : Codec FrozenClock.Clock)
  (control : Nat → R → R) (mark : Nat)

/-- The two root records change the frontier without extending the masking scan.
The catalog and settled debts must still be justified by the application fold. -/
def header20 : Header (List R) :=
  ⟨20, 60, min mark 18, (written r codec mark).catalog, []⟩

def candidate20 := RTDB.Log.RootRecurrence.checkpoint r.material.db
  (r.material.digest (header20 r codec mark)) (min mark 18) r.material.maskingBase 2
  (PublicationReentry.seal20 r.row r.first r.data (suffix r codec control))

def object20 : Object Nat (List R) (Header (List R)) :=
  ⟨candidate20 r codec control mark, none, header20 r codec mark⟩

/-- First promotion in the position-20 slot only.
A legal publication opportunity and a faithful register sample remain external. -/
def register20 := (Register.mk [] none []).add (header20 r codec mark).catalog true

theorem checkpoint20 [DecidableEq R] :
    let w := candidate20 r codec control mark
    (_root_.Logkeeper.Ideal.Checkpoint.mk 20 w.ref.chain (history (state r codec control 20))
      w.evidence).Verified HistoryA.hash [] (state r codec control 20) := by
  intro w
  exact verified_cut HistoryA.inj
    (PublicationReentry.reachable20 r.row r.first r.data (suffix r codec control))
    (PublicationReentry.installed20 r.row r.first r.data (suffix r codec control))

variable [DecidableEq R]

def durable20 := barrier (durable r codec control mark) (candidate20 r codec control mark).ref
  (object20 r codec control mark) [] [] []

theorem prior20 :
    durable20 r codec control mark (candidate r codec control mark).ref =
      some (object r codec control mark) := by
  have different : (candidate r codec control mark).ref ≠ (candidate20 r codec control mark).ref :=
    fun eq => (by decide : 18 ≠ 20) (congrArg (fun k : RootRef Nat (List R) => k.through) eq)
  exact (successive (MultiRoot.durable r []) (candidate r codec control mark).ref
    (candidate20 r codec control mark).ref (object r codec control mark)
    (object20 r codec control mark) [] [] [] [] [] (by simp)).2.2 different (by simp)

variable (keys : List (RootRef Nat (List R))) (policy : RootPolicy Nat (List R)) (noRoot : List R)

def disk20 := receiver ((register20 r codec mark).winner.bind
  (RegisterObservation.carried (object20 r codec control mark) none))
  (durable20 r codec control mark) keys

theorem pointer20 :
    (disk20 r codec control mark keys).1 = some (candidate20 r codec control mark).ref := by
  simp [disk20, receiver, register20, Register.add, RegisterObservation.carried, object20]

theorem transfer20_iff (mask : r.material.maskingBase ≤ mark)
    (admits : policy.admits r.material.db (candidate20 r codec control mark).evidence 20
      (candidate20 r codec control mark).ref.chain)
    (named : r.material.digest (header20 r codec mark) ≠ noRoot) :
    Transfer (disk20 r codec control mark keys) policy r.material.digest noRoot
      (candidate20 r codec control mark) (object20 r codec control mark) ↔
      (candidate20 r codec control mark).ref ∈ keys := by
  have valid : (candidate20 r codec control mark).Checked policy :=
    ⟨Nat.le_min.mpr ⟨mask, Nat.le_trans r.material.bounded (by decide : 11 ≤ 18)⟩,
      Nat.le_trans (Nat.min_le_right mark 18) (by decide : 18 ≤ 20), admits⟩
  have rule := uploaded_transfer (candidate := candidate20 r codec control mark)
    (obj := object20 r codec control mark) (hash := r.material.digest)
    (disk20 r codec control mark keys).1 keys (durable r codec control mark) [] [] []
    (by simp) valid named valid (show policy.ValidLoss none from trivial) rfl rfl
  exact ⟨fun h => (rule.mp h).2,
    fun mem => rule.mpr ⟨pointer20 r codec control mark keys, mem⟩⟩

/-- Only the current scoped selection and the one received object matter.
Other names, physical locations and prior receipts need not agree. -/
theorem observed20_iff (expected actual : Scope Nat)
    (db : expected.db = r.material.db) (cut : expected.through = 20)
    (mask : r.material.maskingBase ≤ mark)
    (admits : policy.admits r.material.db (candidate20 r codec control mark).evidence 20
      (candidate20 r codec control mark).ref.chain)
    (named : r.material.digest (header20 r codec mark) ≠ noRoot) :
    let w := candidate20 r codec control mark
    let d := disk20 r codec control mark keys
    let read := observe expected actual (register20 r codec mark).winner
      (fun _ => RegisterObservation.carried (object20 r codec control mark) none) w.ref
    Transfer (read, d.2) policy r.material.digest noRoot w (object20 r codec control mark) ↔
      actual = expected ∧ w.ref ∈ keys := by
  intro w d read
  have pointer : d.1 = some w.ref := pointer20 r codec control mark keys
  have rule := transfer20_iff r codec control mark keys policy noRoot mask admits named
  constructor
  · intro h
    have selected : read = some w.ref := ((selected_iff _ _ _ _).mp h.selected).1
    have same : read = d.1 := selected.trans pointer.symm
    rw [same] at h
    exact ⟨(exact_read.mp selected).1, rule.mp h⟩
  · rintro ⟨same, mem⟩
    have selected : read = some w.ref := exact_read.mpr
      ⟨same, db.symm.trans (congrArg Scope.db same.symm),
        cut.symm.trans (congrArg Scope.through same.symm), pointer⟩
    rw [selected.trans pointer.symm]
    exact rule.mpr mem

end
end RTDB.System.Multi.MultiRoot.Advance
