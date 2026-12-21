import RTDB.System.Multi.RegisteredPublication
import RTDB.System.Multi.FrozenPredecessor
import RTDB.System.Multi.PublicationCodec

set_option autoImplicit false

namespace RTDB.System.Multi.FreshFlush

open _root_.Logkeeper.Ideal _root_.Logkeeper.Ideal.Export
open _root_.Logkeeper.ControlPackets (report quorum accept write)
open ThirdTenure (Keeper Synchronized)
open HistoryA (votes)
open RootPublication (Plan Reservation)
open ProducedSuffix (Codec)

noncomputable section

set_option maxRecDepth 8192
set_option maxHeartbeats 4000000

/-- The sealed end is unchanged by Own.
Only the start of the table group advances. -/
def plan (digest : Nat) : Plan :=
  { RegisteredPublication.plan digest with start := 25 }

theorem positions (digest : Nat) :
    (plan digest).closed = true ∧ (plan digest).publishAt = 28 ∧ (plan digest).endAt = 29 :=
  ⟨(RootPublication.covered_iff (plan digest) (show 24 ≤ 25 by decide)).mpr rfl, rfl, rfl⟩

/-- Even one intervening write or puncture misses the earliest cover.
The quiet four-record construction has no slot for this Own. -/
theorem earliest (p : Plan) (cut : p.id.through = 24) (own : p.id.through < p.start)
    (tables : p.tables.length = 2) (closed : p.closed = true) :
    29 ≤ p.endAt ∧ (p.endAt = 29 ↔ p.start = 25 ∧ p.punctures = []) ∧
    p.endAt ≠ (RegisteredPublication.plan p.id.digest).endAt := by
  have clear := (RootPublication.covered_iff p (Nat.le_of_lt own)).mp closed
  change _ ∧ _ ∧ p.endAt ≠ 28
  unfold Plan.endAt Plan.publishAt
  rw [clear, tables]
  change 29 ≤ p.start + 2 + 1 + p.punctures.length + 1 ∧
    (p.start + 2 + 1 + p.punctures.length + 1 = 29 ↔ _) ∧
    p.start + 2 + 1 + p.punctures.length + 1 ≠ 28
  rw [← show p.punctures.length = 0 ↔ p.punctures = [] by simp]
  omega

/-- At the due handler, use the actual reservation, including its empty
staging domain and captured opening. A later write may make dirty true
again, but it cannot replace an unfinished cut. -/
theorem selection {epoch ack : Nat} (r : Reservation epoch ack)
    (clear : r.writer.rs.owed = false) :
    Schedule.Appends r.writer .cut ↔
      r.writer.rs.cut = none ∧ r.writer.rs.dirty = true := by
  have allowed : Schedule.canAppend Schedule.fixed r.writer :=
    ⟨Schedule.seatPhase_serving r.held.1, Or.inl clear⟩
  unfold Schedule.Appends
  change (Schedule.W.onFlush Schedule.fixed r.writer).log = _ ∧
    (Schedule.W.onFlush Schedule.fixed r.writer).base = _ ↔ _
  rw [Schedule.W.onFlush]
  split
  · rename_i h
    exact ⟨fun _ => h.2, fun _ => ⟨rfl, rfl⟩⟩
  · rename_i h
    constructor
    · intro same
      have impossible := congrArg List.length same.1
      simp at impossible
    · exact fun ready => False.elim (h ⟨allowed, ready⟩)

theorem resume {epoch ack : Nat} (r : Reservation epoch ack) (c : Schedule.Cut)
    (pending : r.writer.rs.cut = some c) :
    Schedule.advance r.writer .cut = r.writer ∧ ¬ Schedule.Appends r.writer .cut := by
  have unchanged : Schedule.advance r.writer .cut = r.writer := by
    change Schedule.W.onFlush Schedule.fixed r.writer = _
    simp [Schedule.W.onFlush, pending]
  refine ⟨unchanged, ?_⟩
  unfold Schedule.Appends
  rw [unchanged]
  intro same
  have impossible := congrArg List.length same.1
  simp at impossible

/-- Holding the local writer and window fixed leaves exactly the captured epoch
and the independently revocable opening to check at the next observation. -/
theorem same_writer {epoch ack : Nat} (r : Reservation epoch ack)
    (captured : Nat) (opening : Option Nat) :
    Schedule.HeldPrefix r.writer r.window epoch captured r.appliedEpoch ack opening ↔
      captured = epoch ∧ opening = some epoch := by
  constructor
  · intro held
    have same := held.1.symm.trans r.held.1
    exact ⟨by simpa using same, held.2.1⟩
  · rintro ⟨rfl, rfl⟩
    exact r.held

/-- At the due handler the reachable, nonrolling reservation discharges
the boundary guard. Only the transaction coordinate takes the offset.
The physical end requested from the signer is the acknowledged head. -/
theorem own_sample {epoch ack : Nat} (r : Reservation epoch ack)
    (reach : Schedule.Reachable Schedule.fixed r.writer) (idle : r.writer.rolling = false)
    (free : r.writer.rs.cut = none) (dirty : r.writer.rs.dirty = true)
    (offset : Nat) :
    Schedule.Appends r.writer .cut ∧
    (Schedule.advance r.writer .cut).rs.lsn = r.window.position ∧
    ((r.writer.rs.frame epoch r.window.position .cut).map fun f =>
      (f.lsn, (f.shift offset).kind)) =
        some (r.window.position, .cut ack (r.writer.rs.stamp.row + offset)) ∧
    ¬ Schedule.HeldPrefix (Schedule.advance r.writer .cut) r.window
      epoch epoch r.appliedEpoch ack (some epoch) := by
  obtain ⟨emits, position, spent⟩ := Schedule.held_flush_appends reach r.held idle free dirty
  refine ⟨emits, position, ?_, spent⟩
  rw [r.held.2.2.2.2.1]
  exact congrArg (fun n => some (r.writer.rs.lsn + 1,
    Schedule.Kind.cut n (r.writer.rs.stamp.row + offset))) r.held.2.2.2.1.symm

/-- The first file after retry uses the frozen transaction, including when
a later completed transaction has advanced both the head and the live row. -/
theorem resume_file {epoch ack : Nat} (r : Reservation epoch ack) (c : Schedule.Cut)
    (pending : r.writer.rs.cut = some c) (offset : Nat) :
    let resumed := Schedule.advance r.writer .cut
    ¬ Schedule.Appends r.writer .cut ∧
    (resumed.rs.frame epoch r.window.position (.file .batches)).map
      (fun f => (f.lsn, (f.shift offset).kind)) =
        some (r.window.position, .publish .batches (c.stamp.row + offset)) := by
  intro resumed
  obtain ⟨same, refused⟩ := resume r c pending
  refine ⟨refused, ?_⟩
  unfold resumed
  rw [same, r.held.2.2.2.2.1]
  simp [Schedule.RS.frame, pending, Schedule.Frame.shift, Schedule.Kind.shift]

/-- Timed singleton after the control at 23, on the offset-40 stream.
Use the live clock sampled after pre-cut erasure work. The sample and
reservation refer to the same tip, with no intervening control.
The upload must still refresh the ledgers after this append. -/
theorem fresh (r : Reservation 3 24) (before : Schedule.RS) (kind : Schedule.Timed)
    (time : Nat) (at23 : before.lsn = 23) (free : before.cut = none)
    (clear : before.owed = false)
    (timed : r.writer.rs = Schedule.absorb before (.tx (.at kind time)))
    (live : Repr.Flush.State Core.Time) (head : live.head = 63)
    (absorbed : live.absorbed ≤ live.head) :
    let completed := FrozenPredecessor.completed (FrozenPredecessor.tick live (some (Int.ofNat time)))
    let next := Schedule.advance r.writer .cut
    completed = some 64 ∧ r.window.position = 25 ∧ Schedule.Appends r.writer .cut ∧
    (r.writer.rs.frame 3 24 .cut).map (Schedule.Frame.shift 40) =
      some ⟨3, 25, 65, .cut 24 64, 64, time, 64, time, 25⟩ ∧
    next.rs.cut = some ⟨24, r.writer.rs.stamp, false⟩ ∧
    ¬ Schedule.HeldPrefix next r.window 3 3 r.appliedEpoch 24 (some 3) := by
  intro completed next
  have ready : Schedule.canAppend Schedule.fixed r.writer ∧
      r.writer.rs.cut = none ∧ r.writer.rs.dirty = true :=
    ⟨⟨Schedule.seatPhase_serving r.held.1, Or.inl (by rw [timed] <;> exact clear)⟩,
      by rw [timed] <;> exact free, by rw [timed] <;> rfl⟩
  have emits : next = r.writer.emit .cut := by
    change Schedule.W.onFlush Schedule.fixed r.writer = _
    rw [Schedule.W.onFlush, ite_eq_left ready]
  refine ⟨?_, r.next, (selection r (by rw [timed] <;> exact clear)).mpr ready.2, ?_, ?_, ?_⟩
  · have lt : live.absorbed < 64 := Nat.lt_succ_of_le (head ▸ absorbed)
    simp [completed, FrozenPredecessor.completed_tick, head, lt]
  · rw [timed]
    simp only [Schedule.absorb, Schedule.Stamp.after, at23] <;> rfl
  · rw [emits]
    change some (Schedule.Cut.mk r.writer.rs.lsn r.writer.rs.stamp false) = _
    rw [← r.held.2.2.2.1]
  · intro stale
    have old := stale.2.2.2.1
    rw [emits] at old
    change 24 = r.writer.rs.lsn + 1 at old
    rw [← r.held.2.2.2.1] at old
    omega

variable {R : Type} {t : Keeper R}

/-- The reports account for individual records, including the two
positions in the single table group. They do not prove upload custody. -/
def tip29 (t : Keeper R) (own a b pub cover : R) : Keeper R :=
  RegisteredPublication.afterTables (report t 3 24 own votes) 25 a b pub cover

private theorem report_wlen3 (s : Keeper R) (k : Nat) (v : R) :
    (report s 3 k v votes).wlen 3 = s.wlen 3 + 1 := by
  change upd s.wlen 3 (s.wlen 3 + 1) 3 = s.wlen 3 + 1
  simp [upd]
private theorem report_log3 (s : Keeper R) (k : Nat) (v : R) (p : Nat) :
    (report s 3 k v votes).log 3 p = if p = s.wlen 3 + 1 then v else s.log 3 p := by
  change (if (3 : Nat) = 3 ∧ p = s.wlen 3 + 1 then v else s.log 3 p) = _
  simp
private theorem report_installed (s : Keeper R) (k : Nat) (v : R) :
    (report s 3 k v votes).installed = s.installed := rfl

theorem packets (ready : Synchronized t 22 24) (own a b pub cover : R) :
    let u := tip29 t own a b pub cover
    Steps HistoryA.hash [] t u ∧ Synchronized u 22 29 ∧
    Committed u 3 29 ∧ Acked u 3 29 ∧ u.installed = t.installed ∧
    u.head = .hot 3 ∧ history u 25 = own ∧ history u 26 = a ∧
    history u 27 = b ∧ history u 28 = pub ∧ history u 29 = cover := by
  intro u
  obtain ⟨one, x, _⟩ := ThirdTenure.packet ready own (by decide)
  obtain ⟨more, done, committed, ack, same, hot, slots⟩ :=
    RegisteredPublication.suffixPackets x (by decide) a b pub cover
  obtain ⟨_, active⟩ := ready
  refine ⟨one.trans more, done, committed, ack, same.trans (report_installed t 24 own), hot, ?_, slots⟩
  have head : u.head = .hot 3 := hot
  unfold history
  rw [head]
  simp only [u, tip29, RegisteredPublication.afterTables, report_log3, report_wlen3, active.tip]
  simp

open RegisteredPublication.Installation (seated tables frozen published28)
open _root_.Logkeeper.RecurringPublication (attest attested)

set_option maxRecDepth 32768
set_option maxHeartbeats 8000000

/-- The selected occupancy projection really reaches the fresh branch.
After the fold, even a new timed decision cannot trigger a second Own
while this cut is pending. The later decision changes the live stamp. -/
theorem interrupted :
    Schedule.Appends seated .cut ∧ Schedule.advance seated .cut = frozen ∧
    frozen.rs.cut = some ⟨24, seated.rs.stamp, false⟩ ∧
    (frozen.rs.frame 3 27 (.file .batches)).map (Schedule.Frame.shift 40) =
      some ⟨3, 26, 66, .publish .batches 64, 64, 24, 65, 24, 27⟩ ∧
    let later := Schedule.step Schedule.fixed frozen (.tx (.at .terminal 26))
    later.rs.dirty = true ∧ later.rs.stamp.row = 26 ∧
    later.rs.cut = frozen.rs.cut ∧ Schedule.advance later .cut = later := by
  have hFrozenCut : frozen.rs.cut = some ⟨24, seated.rs.stamp, false⟩ := rfl
  have hFrozenCut2 : frozen.rs.cut = some ⟨24, ⟨24, 24, 24⟩, false⟩ := rfl
  refine ⟨(selection tables rfl).mpr ⟨rfl, rfl⟩, rfl, hFrozenCut, rfl, ?_⟩
  intro later
  have hCut : later.rs.cut = some ⟨24, ⟨24, 24, 24⟩, false⟩ := rfl
  refine ⟨rfl, rfl, hCut.trans hFrozenCut2.symm, ?_⟩
  change Schedule.W.onFlush Schedule.fixed later = later
  simp [Schedule.W.onFlush, hCut]

/-- A stopped upload, a later transaction and the first resumed file.
Reusing the live version would publish 66 instead of 64.
Neither the prior epoch nor a lost log opening admits the retry. -/
theorem interrupted_file :
    let later := Schedule.step Schedule.fixed frozen (.tx (.at .terminal 26))
    let r := RegisteredPublication.Installation.reserve later 26 rfl rfl
    Schedule.Appends seated .cut ∧
    later.rs.stamp.row + 40 = 66 ∧
    ¬ Schedule.HeldPrefix later r.window 3 2 r.appliedEpoch 26 (some 3) ∧
    ¬ Schedule.HeldPrefix later r.window 3 3 r.appliedEpoch 26 none ∧
    ¬ Schedule.Appends later .cut ∧
    ((Schedule.advance later .cut).rs.frame 3 27 (.file .batches)).map
      (fun f => (f.lsn, (f.shift 40).kind)) = some (27, .publish .batches 64) := by
  intro later r
  have freshCut := own_sample tables RegisteredPublication.Installation.reservations.1 rfl rfl rfl 40
  refine ⟨freshCut.1, rfl, ?_, ?_, resume_file r ⟨24, seated.rs.stamp, false⟩ rfl 40⟩
  · intro held
    exact (by decide : (2 : Nat) ≠ 3) ((same_writer r 2 (some 3)).mp held).1
  · intro held
    exact (by decide : (none : Option Nat) ≠ some 3) ((same_writer r 3 none).mp held).2

/-- The two position domains agree here only after shifting by 40.
The last timed batch and its seal are taken before Own. The records
are encoder outputs, not a purported inverse for unkeyed carriers.
The file bodies and catalog digest are producer inputs. Publication
still needs the upload, lease, ledger and register evidence of issue. -/
theorem issued {s : Keeper R} (reachable : Reachable HistoryA.hash [] s)
    (ready : Synchronized s 22 23) (data : R) (codec : Codec R)
    (live : Repr.Flush.State Core.Time) (head : live.head = 63)
    (absorbed : live.absorbed ≤ live.head)
    (left right : Repr.Catalog.Publication) (digest : Nat) :
    let t := report s 3 23 data votes
    let batch := attested HistoryA.hash [] s 3 23 data votes
    let id := (plan digest).id
    let own := codec.putCut tables.window.position data 64 batch
    let a := codec.putTable 26 own 0 left
    let b := codec.putTable 27 a 3 right
    let pub := codec.putSection 28 b (.publish id 64)
    let cover := codec.putSection 29 pub (.cover id 28)
    let u := tip29 t own a b pub cover
    (Evidence.committed 3 batch).Installed HistoryA.hash [] t 24 batch.chain ∧
    batch.last = id.through ∧
    FrozenPredecessor.completed (FrozenPredecessor.tick live (some 24)) = some 64 ∧
    (seated.rs.frame 3 24 .cut).map (Schedule.Frame.shift 40) =
      some ⟨3, 25, 65, .cut batch.last 64, 64, 24, 64, 24, 25⟩ ∧
    Schedule.Appends seated .cut ∧
    Steps HistoryA.hash [] s u ∧ Synchronized u 22 29 ∧
    history t 24 = data ∧ history u 25 = own ∧ history u 26 = a ∧
    history u 27 = b ∧ history u 28 = pub ∧ history u 29 = cover ∧
    (∀ n, RTDB.Writer.RootLife.acceptsCoverage id published28.rs.lsn 29 id n = true ↔
      n = 28) := by
  intro t batch id own a b pub cover u
  obtain ⟨step, sync, _, _, _, last⟩ := ThirdTenure.packet ready data (by decide)
  obtain ⟨_, active⟩ := ready
  have installed := (attest HistoryA.inj reachable active data (by decide)).2.2.2.2.2
  obtain ⟨more, done, _, _, _, _, h25, h26, h27, h28, h29⟩ :=
    packets sync own a b pub cover
  obtain ⟨_, _, _, _, _, _, _, _, reference⟩ :=
    RegisteredPublication.Installation.shifted digest
  let beforeRS : Schedule.RS :=
    { lsn := 23, stamp := ⟨23, 23, 23⟩, floor := 0, kept := 0, cut := none,
      stored := some ⟨0, 0, ⟨0, 0, 0⟩, 0⟩, owed := false, dirty := true }
  have hSeated : tables.writer.rs =
      { lsn := 24, stamp := ⟨24, 24, 24⟩, floor := 0, kept := 0, cut := none,
        stored := some ⟨0, 0, ⟨0, 0, 0⟩, 0⟩, owed := false, dirty := true } := rfl
  obtain ⟨completed, _, append, frame, _⟩ :=
    fresh tables beforeRS .terminal 24 rfl rfl rfl (by rw [hSeated]; rfl) live head absorbed
  exact ⟨installed, rfl, completed, frame, append, step.trans more, done, last,
    h25, h26, h27, h28, h29, reference⟩

/-- The trace supplies the singleton body and predecessor, not a
decoder for arbitrary cold bytes. The carrier alone can lose the seal. -/
def owner (codec : Codec R) (data : R) (batch : BatchSeal (List R))
    (left right : Repr.Catalog.Publication) (digest : Nat) :
    Nat → Option (R × ProducedSuffix.Control R) :=
  let id := (plan digest).id
  let own := codec.putCut 25 data 64 batch
  let a := codec.putTable 26 own 0 left
  let b := codec.putTable 27 a 3 right
  let pub := codec.putSection 28 b (.publish id 64)
  fun
    | 25 => some (data, .cut (64, batch))
    | 26 => some (own, .table (0, left))
    | 27 => some (a, .table (3, right))
    | 28 => some (b, .sectionAt (.publish id 64))
    | 29 => some (pub, .sectionAt (.cover id 28))
    | _ => none

def tableOf (codec : Codec R) (o : Nat → Option (R × ProducedSuffix.Control R))
    (record : R) : Option Nat :=
  match codec.read o record with
  | some (.table entry) => some entry.1
  | _ => none

def sectionOf (codec : Codec R) (o : Nat → Option (R × ProducedSuffix.Control R))
    (record : R) : Option NativePublication.Positioned.Section :=
  match codec.read o record with
  | some (.sectionAt sectionBody) => some sectionBody
  | _ => none

theorem decoded (codec : Codec R) (data : R) (batch : BatchSeal (List R))
    (left right : Repr.Catalog.Publication) (digest : Nat) :
    let id := (plan digest).id
    let own := codec.putCut 25 data 64 batch
    let a := codec.putTable 26 own 0 left
    let b := codec.putTable 27 a 3 right
    let pub := codec.putSection 28 b (.publish id 64)
    let cover := codec.putSection 29 pub (.cover id 28)
    let o := owner codec data batch left right digest
    codec.read o own = some (.cut (64, batch)) ∧
    tableOf codec o a = some 0 ∧ tableOf codec o b = some 3 ∧
    sectionOf codec o pub = some (.publish id 64) ∧
    sectionOf codec o cover = some (.cover id 28) := by
  intro id own a b pub cover o
  have ha : codec.read o a = some (.table (0, left)) :=
    codec.read_emit o 26 own (.table (0, left)) rfl
  have hb : codec.read o b = some (.table (3, right)) :=
    codec.read_emit o 27 a (.table (3, right)) rfl
  have hp : codec.read o pub = some (.sectionAt (.publish id 64)) :=
    codec.read_emit o 28 b (.sectionAt (.publish id 64)) rfl
  have hc : codec.read o cover = some (.sectionAt (.cover id 28)) :=
    codec.read_emit o 29 pub (.sectionAt (.cover id 28)) rfl
  refine ⟨codec.read_emit o 25 data (.cut (64, batch)) rfl, ?_⟩
  simp [tableOf, sectionOf, ha, hb, hp, hc]

/-- A changed ledger blocks root publication even when staging succeeded. -/
theorem overtaken (digest : Nat) (c : RootPublication.Checks)
    (changed : c.planned ≠ c.refreshed) (catalog : R) (prior : NativePublication.Tagged R)
    (staged : c.canStage = true) :
    (plan digest).finish catalog prior c = (plan digest).pending catalog prior := by
  have refused : c.accepts = false := by simp [RootPublication.Checks.accepts, changed]
  simp [RootPublication.Plan.finish, refused, staged]

end

end RTDB.System.Multi.FreshFlush
