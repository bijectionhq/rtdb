import RTDB.System.Multi.GuardedClock
import RTDB.System.Multi.MultiRoot
import RTDB.System.Multi.PublicationReentry

set_option autoImplicit false

namespace RTDB.System.Multi.MultiRoot.Advance

open _root_.Logkeeper.Composition _root_.Logkeeper.Composition.Published
open _root_.Logkeeper.Ideal _root_.Logkeeper.Ideal.Export
open RTDB.Repr.Catalog.Pages
open CheckpointMaterial (required)
open RootPublication (Plan margin)
open NativePublication.Positioned (Section)
open ProducedSuffix (Control L0 Upload)
open RecoveredImage (Header)

noncomputable section
set_option maxRecDepth 16384
set_option maxHeartbeats 8000000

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
      some { rs with lsn := 22, stored := some rs.current } :=
  ⟨rfl, rfl, rfl, rfl⟩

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
  exact (plan r codec).readback_exact (written r codec mark).frontier
    (written r codec mark).catalog (MultiRoot.book r) (u.checks issued checked)
    (rows r codec control) (fun row => (r.readTable row).map Prod.fst)
    (sectionAt r codec control) rfl pub cov

theorem vacant :
    (MultiRoot.book r).value.epoch = 2 ∧
    ((MultiRoot.book r).value.roots 18).winner = none := by
  unfold MultiRoot.book MultiRoot.prior RootAppend.Request.register
  simp only [Plan.finish, r.earlyFences.accepts, r.lateFences.accepts, ite_true]
  have first : r.initial.plan.closed = true :=
    (RootPublication.covered_iff r.initial.plan (by decide : 6 ≤ 8)).2 rfl
  have second : (MultiRoot.plan r).closed = true :=
    (RootPublication.covered_iff (MultiRoot.plan r) (by decide : 11 ≤ 12)).2 rfl
  simp only [Plan.registered, first, second, ite_true]
  exact ⟨rfl, rfl⟩

theorem selected (room : margin issued checked = true) :
    let p := plan r codec
    p.afterPass u.debt u.jobs = p ∧
    winner r codec control mark u issued checked = some (written r codec mark).catalog := by
  intro p
  constructor
  · unfold Plan.afterPass
    rw [if_pos u.done] <;> rfl
  · unfold winner
    rw [readback]
    change ((book r codec mark u issued checked).value.roots 18).winner = _
    rw [book, Plan.finish, if_pos (u.fences room).accepts]
    exact RootPublication.winner (p := plan r codec) (prior := MultiRoot.book r)
      (catalog := (written r codec mark).catalog) (vacant r).1.le (vacant r).2 rfl
      (Nat.le_refl 18)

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

/-- Bind the installed seal to exactly the report history used by the receiver. -/
theorem checkpoint :
    let w := candidate r codec control mark
    (_root_.Logkeeper.Ideal.Checkpoint.mk 18 w.ref.chain (history (state r codec control 18))
      w.evidence).Verified HistoryA.hash [] (state r codec control 18) := by
  intro w
  exact _root_.Logkeeper.Composition.Published.verified_cut HistoryA.inj
    (PublicationReentry.reachable18 r.row r.first r.data (suffix r codec control))
    (PublicationReentry.installed18 r.row r.first r.data (suffix r codec control))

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

/-- A changed issuer observation prevents promotion even after staging.
Neither the header digest nor the recorded file changes. -/
theorem moved (room : margin issued checked = true) (ends : List (Nat × Nat))
    (different : u.planned ≠ ends) :
    let p := plan r codec
    let name := (written r codec mark).catalog
    let staged := (p.finish name (MultiRoot.book r)
      { u.checks issued checked with refreshed := ends }).value.roots 18
    staged.protects name ∧ staged.winner = none ∧
      ((book r codec mark u issued checked).value.roots 18).winner = some name :=
  RootPublication.orphan_or_lost_reply (p := plan r codec) (prior := MultiRoot.book r)
    (catalog := (written r codec mark).catalog) (u.checks issued checked)
    (vacant r).1.le (vacant r).2 rfl (Nat.le_refl 18) (u.fences room).accepts ends different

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
    rw [if_pos present] at copy
    exact RootOpening.opened_exact (tag := r.material.tag) (hash := r.material.hash)
      (enc := r.material.enc) (decode := codec.decode) (h := written r codec mark)
      (t := t) (f := GuardedClock.output r.material.hash codec) (files := files r codec delivered)
      (floor := floor) (db := r.material.db) (through := 18) (mask := min mark 18)
      transfer rfl rfl rfl rfl (fun _ => rfl) rfl rfl held won rfl rfl rfl rfl copy
      (codec.decode_encode GuardedClock.payload)
  · intro absent
    rw [if_neg absent] at copy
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

end

end RTDB.System.Multi.MultiRoot.Advance
