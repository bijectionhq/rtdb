import RTDB.System.Multi.FrozenGroup
import RTDB.System.Multi.FrozenReservation
import RTDB.System.Multi.ProducedGates
import RTDB.System.Multi.ProducedSuffix
import RTDB.System.Multi.TwoFile

set_option autoImplicit false

namespace RTDB.System.Multi.FrozenClock

open CheckpointMaterial
open _root_.Logkeeper.Composition
open RTDB.Log.RootStore (RootPolicy RootWitness)
open RecoveredImage (Header)
open RootOpening
open FrozenPredecessor (afterB six)

noncomputable section
set_option maxRecDepth 16384
set_option maxHeartbeats 500000

/-- Only the stream's batch positions and times survive this observation.
No application effects or compact retry rows can be inferred from them. -/
abbrev Clock := Payload Unit (Nat × Core.Time)

def first : Clock := ⟨none, [], FrozenPredecessor.frozen afterB FrozenPredecessor.selected⟩
def second : Clock := ⟨none, [], Repr.Flush.tailAfter six.head afterB.live⟩

theorem ranges :
    first.effects.map Prod.fst = [42, 43, 44, 45, 46] ∧
    second.effects = [(48, 222)] ∧
    TwoFile.valid Prod.fst first second = true :=
  ⟨FrozenPredecessor.positions_eq, rfl, rfl⟩

variable {R : Type} (r : ProducedSuffix.L0 R)

def image := MultiCatalog.tree r.material.db r.material.oldDigest r.material.fileDigest

open FrozenGroup TableCommit
open _root_.Logkeeper.Ideal

/-- The clock-only projection has no data-table census.
Use the retained log to compute the cut rather than assuming a second batch at 47. -/
def clockFile (digest : Nat) : FrozenGroup.Run :=
  ⟨⟨1, 46, 2, digest, 2, []⟩, [.batch 0 48 222 []], 48, 48⟩

def request (old digest : Nat) (w : Work 11 (tailFile digest))
    (recorded : List Receipt) :=
  submit w.scope w.pending w.checked 48 (tail old digest)
    (FrozenGroup.ready w.scope 11 [clockFile digest]) recorded

theorem receipt_iff (old digest : Nat) (w : Work 11 (tailFile digest))
    (recorded : List Receipt) :
    request old digest w recorded = .append [clockFile digest] ↔ recorded = w.done := by
  have planned : plan 48 (tail old digest) = some [clockFile digest] := by
    simp only [plan, inputs, tail, List.mergeSort_nil]
    rfl
  unfold request submit
  rw [planned, w.same]
  change commit w.scope (some w.scope.basis) w.checked (w.basis.cutAt - 1)
    [clockFile digest] (FrozenGroup.ready w.scope 11 [clockFile digest]) recorded = _ ↔ _
  rw [w.cut, Nat.add_sub_cancel, atomic _ _ _ _ _ (List.Perm.refl _) recorded]
  have recorded_eq : receipts w.scope 11 [clockFile digest] = w.done := w.recorded.symm
  have room : RootPublication.margin w.scope.issued w.checked = true := w.margin_ok
  by_cases same : recorded = w.done <;> simp [recorded_eq, room, same]

/-- At the reachable cut, the same scoped receipts authorize the ordered group
and the reserved table slot. Neither the table record nor its live set is an input. -/
theorem grouped :
    let s := SuccessorRun.controlState r.row r.first r.data r.suffix 12
    let t := SuccessorRun.controlState r.row r.first r.data r.suffix 13
    let w := r.gates.b.work
    let start := r.gates.b.reserve.window.position
    let f := tail r.material.oldDigest r.material.fileDigest
    Reachable HistoryA.hash [] s ∧ Steps HistoryA.hash [] s t ∧ Committed t 2 13 ∧
    r.codec.read r.owner (history s 12) = some (.cut r.frozenTip) ∧
    (entries 48 f).map (fun es => (es.map Prod.fst, start, start + es.length)) =
      some ([1], 13, 14) ∧
    request r.material.oldDigest r.material.fileDigest w w.done =
      .append [clockFile r.material.fileDigest] ∧
    (entries 48 f).bind List.head? = r.readTable (history t 13) ∧
    (r.readTable (history t 13)).map (fun e =>
      (e.2.inputs, (Repr.Catalog.publish (before r.material.oldDigest) (start + 40) e.2).1.live)) =
        some ([], required (image r)) := by
  intro s t w start f
  have pos : start = 13 := r.gates.b.position
  have read : r.readTable (history t 13) = some (1, tailRecord r.material.fileDigest) :=
    r.admitted.1
  refine ⟨(SuccessorRun.control_prefix r.row r.first r.data r.suffix 12 (by decide)).reachable
    (SuccessorRun.reachable r.row r.first r.data),
    (SuccessorRun.control_step r.row r.first r.data r.suffix 12 (by decide) (by decide)).1,
    r.committed, r.codec.read_emit r.owner 12 r.eleven (.cut r.frozenTip) rfl, ?_,
    (receipt_iff r.material.oldDigest r.material.fileDigest w w.done).2 rfl, ?_, ?_⟩
  · rw [pos, show entries 48 f = _ from tail_group _ _] <;> rfl
  · rw [read, show entries 48 f = _ from tail_group _ _] <;> rfl
  · rw [read, pos] <;> rfl

/-- Read the clock from physical slots 1 through 8. Missing bytes abort the
observation, while a decoded untimed control still advances the version.
The first catalog result, reopened from slot 9, supplies the lower endpoint. -/
def fromHistory {V : Type} (p : ProducedSuffix.L0 (RecoveredImage.Packet V)) :
    Option (List Entry) := do
  let s := SuccessorRun.throughB p.row p.first p.data
  let packets := (List.range 8).map (fun i => history s (i + 1))
  let times ← (packets.map FrozenPredecessor.observe).mapM id
  let state := FrozenPredecessor.live times
  let hi ← FrozenPredecessor.completed state
  let prior ← p.readTable p.nine
  let (catalog, .applied) := Repr.Catalog.publish {} 49 prior.2 | none
  let rows : List (Nat × Core.Time × List Nat) := (Repr.Flush.tailAfter catalog.flushed state.live).map fun b => (b.1, b.2, [])
  entries hi ⟨0, hi, rows, ⟨prior.1, catalog.flushed, 2, p.material.fileDigest, 2, []⟩, []⟩

theorem from_packets {V : Type} (p : ProducedSuffix.L0 (RecoveredImage.Packet V))
    (prior : (RecoveredA.retained p.row).records.map FrozenPredecessor.observe =
      FrozenPredecessor.clocks.map some)
    (control : FrozenPredecessor.observe p.first = some none)
    (batch : FrozenPredecessor.observe p.data = some (some 222)) :
    fromHistory p = some [(1, tailRecord p.material.fileDigest)] ∧
    (fromHistory p).bind List.head? = p.readTable p.thirteen ∧
    request p.material.oldDigest p.material.fileDigest p.gates.b.work p.gates.b.work.done =
      .append [clockFile p.material.fileDigest] := by
  have observed := (FrozenPredecessor.throughB p.row p.first p.data prior control batch).2.1
  have nine : p.readTable p.nine = some (1, boundaryOutput p.material.oldDigest) := by
    rw [ProducedSuffix.L0.readTable, p.readNine] <;> rfl
  have computed : fromHistory p = some [(1, tailRecord p.material.fileDigest)] := by
    unfold fromHistory
    simp only [observed, nine]
    exact tail_group p.material.oldDigest p.material.fileDigest
  exact ⟨computed, by rw [computed, p.admitted.1] <;> rfl, (grouped p).2.2.2.2.2.1⟩

/-- If the data census also contains one row at 48, the second publication
takes the slot otherwise used by RootPublish. Stop before its report.
This is a keeper packet schedule, not an assertion about native packet splitting. -/
theorem interrupted :
    let f := { tail r.material.oldDigest r.material.fileDigest with
      tables := [⟨5, other, [(48, 0, 60)]⟩] }
    let w := r.gates.b.work
    let rs := [clockFile r.material.fileDigest, lastRun]
    let next := r.codec.putTable 14 r.thirteen 4 (lastRun.entry 48).2
    let logs := fun n => if n = 14 then next else r.suffix n
    let s := SuccessorRun.controlState r.row r.first r.data logs 13
    entries 48 f = some [(1, tailRecord r.material.fileDigest), lastRun.entry 48] ∧
    (entries 48 f).map (fun es => 13 + es.length) = some 15 ∧
    submit w.scope w.pending w.checked 48 f
      (FrozenGroup.ready w.scope 11 [lastRun, clockFile r.material.fileDigest])
      (receipts w.scope 11 rs) = .append rs ∧
    Reachable HistoryA.hash [] s ∧ Acked s 2 13 ∧
    r.readTable (history s 13) = some (1, tailRecord r.material.fileDigest) ∧
    ∃ w v q, Step HistoryA.hash [] s w ∧ Step HistoryA.hash [] w v ∧
      Step HistoryA.hash [] v q ∧ w.log 2 14 = next ∧ Committed q 2 14 ∧ ¬ Acked q 2 14 := by
  intro f work rs next logs s
  have planned : plan 48 f = some rs := by
    simp only [plan, inputs, f, tail, List.mergeSort_singleton]
    rfl
  have orderedRequest : submit work.scope work.pending work.checked 48 f
      (FrozenGroup.ready work.scope 11 [lastRun, clockFile r.material.fileDigest])
      (receipts work.scope 11 rs) = .append rs := by
    have perm : (FrozenGroup.ready work.scope 11 [lastRun, clockFile r.material.fileDigest]).Perm
        (FrozenGroup.ready work.scope 11 rs) :=
      List.Perm.swap (⟨work.scope, 11, clockFile r.material.fileDigest⟩ : FrozenGroup.Ready)
        ⟨work.scope, 11, lastRun⟩ []
    unfold submit
    rw [planned, work.same]
    change commit work.scope (some work.scope.basis) work.checked (work.basis.cutAt - 1)
      rs _ _ = _
    rw [work.cut, Nat.add_sub_cancel, atomic _ _ _ _ _ perm (receipts work.scope 11 rs)]
    have room : RootPublication.margin work.scope.issued work.checked = true := work.margin_ok
    simp [room, rs]
  obtain ⟨w, v, q, sent, accepted, quorum, _, slot, durable, pending⟩ :=
    SuccessorRun.control_edges r.row r.first r.data logs 13 (by decide) (by decide)
  have files : entries 48 f = some [(1, tailRecord r.material.fileDigest), lastRun.entry 48] := by
    rw [entries, planned] <;> rfl
  exact ⟨files, by rw [files] <;> rfl, orderedRequest,
    (SuccessorRun.control_prefix r.row r.first r.data logs 13 (by decide)).reachable
      (SuccessorRun.reachable r.row r.first r.data),
    (SuccessorRun.control_step r.row r.first r.data logs 12 (by decide) (by decide)).2.2.2.2.2.1,
    r.admitted.1, w, v, q, sent, accepted, quorum, slot, durable, pending⟩

/-- A different catalog sample at planning time. The replacement descriptor
belongs to a separately reuploaded file. The witness cannot produce masked bytes. -/
theorem remask (old digest replacement : Nat) :
    let c := { before old with erased := [52] }
    let fresh := { tailFile replacement with name := 3, descriptor := 3 }
    let masked := { tailRecord replacement with outputs := [fresh], absorbsErase := some 52 }
    Repr.Catalog.decide c 53 (tailRecord digest) = .refused (.erasedSincePlan 52) ∧
    planTables c 53 (tailUpload old digest) = none ∧
    planTables c 53 (some (1, masked)) = some (1, masked) ∧
    (Repr.Catalog.publish c 53 masked).1.live = [predecessor old, fresh] ∧
    prepare r.gates.b.work.scope 11 (effects r.gates.b.work.scope 11 (tailFile digest))
      (some (1, masked)) = none ∧
    prepare r.gates.b.work.scope 11 (effects r.gates.b.work.scope 11 fresh)
      (some (1, masked)) = some (1, masked) := by
  intro c fresh masked
  refine ⟨rfl, rfl, rfl, rfl, ?_, ?_⟩
  · have different : effects r.gates.b.work.scope 11 (tailFile digest) ≠
        effects r.gates.b.work.scope 11 fresh := by
      intro h
      have put := congrArg Prod.snd (List.cons.inj h).1
      have impossible : (2 : Nat) = 3 :=
        congrArg Repr.Catalog.File.name (Effect.put.inj put)
      cases impossible
    change (if effects r.gates.b.work.scope 11 (tailFile digest) =
      effects r.gates.b.work.scope 11 fresh then some (1, masked) else none) = _
    exact ite_eq_right different
  · change (if effects r.gates.b.work.scope 11 fresh =
      effects r.gates.b.work.scope 11 fresh then some (1, masked) else none) = _
    exact ite_eq_left rfl

theorem abandoned :
    let w := r.gates.b.work
    let rs := [clockFile r.material.fileDigest]
    let done := FrozenGroup.ready w.scope 11 rs
    commit w.scope none w.checked 11 rs done w.done = .stale ∧
    commit w.scope (some { w.basis with tip := w.basis.tip + 1 })
      w.checked 11 rs done w.done = .stale ∧
    commit w.scope (some { w.basis with erase := (1, 52) :: w.basis.erase })
      w.checked 11 rs done w.done = .retry := by
  intro w rs done
  refine ⟨rfl, (stale w.scope w.checked 11 rs done w.done).1, ?_⟩
  have moved : (1, 52) :: w.basis.erase ≠ w.basis.erase := by
    intro h
    have length := congrArg List.length h
    simp at length
  simp [commit, Work.scope, moved]

/-- Match the whole group to the retained control before taking its singleton projection. -/
theorem submitted :
    let f := FrozenGroup.tail r.material.oldDigest r.material.fileDigest
    FrozenGroup.entries 48 f = (r.readTable r.thirteen).map (fun e => [e]) ∧
    r.gates.b.work.commit r.gates.b.reserve (before r.material.oldDigest)
      ((FrozenGroup.entries 48 f).bind List.head?) = r.readTable r.thirteen ∧
    (r.readTable r.thirteen).map (fun e =>
      (Repr.Catalog.publish (before r.material.oldDigest) 53 e.2).1.live) =
        some (required (image r)) := by
  intro f
  have slot : (entries 48 f).bind List.head? = r.readTable r.thirteen :=
    (grouped r).2.2.2.2.2.2.1
  have read : r.readTable r.thirteen = some (1, tailRecord r.material.fileDigest) :=
    by rw [← slot, show entries 48 f = _ from tail_group _ _] <;> rfl
  rw [read]
  exact ⟨FrozenGroup.tail_group _ _,
    FrozenGroup.tail_commit _ _ r.gates.b.work r.gates.b.reserve, rfl⟩

/-- Construct the ordinary reservations and storage observations from Quiet.
The parsed B that drains the decision window supplies the final clock row.
The earlier edit is received before the second issue. -/
theorem quiet_decision {V A C : Type}
    (m : ProducedSuffix.Material (RecoveredImage.Packet V)) (db : Compose.DatabaseId)
    (database : m.db = 1) (row : Nat → RecoveredImage.Packet V)
    (boundary : RecoveredImage.Packet V) (data : Core.Framed V)
    (codec : ProducedSuffix.Codec (RecoveredImage.Packet V))
    {reader : Record.Codec V A C} {tx : Core.Resolve.Retained.Tx A} {ops : List (Core.Op V)}
    (prior : (RecoveredA.retained row).records.map FrozenPredecessor.observe =
      FrozenPredecessor.clocks.map some)
    (control : FrozenPredecessor.observe boundary = some none)
    (parsed : reader.read HistoryA.basis data = some (.tx tx ops))
    (key : tx.request.slot.ticket = List.replicate 31 (9 : UInt8))
    (version : tx.pos = 48) (time : tx.time = 222) (answer : ∃ a, tx.decision = .applied a) :
    let p := ProducedSuffix.Quiet.ordinary m db database row boundary (some data) codec
    let s := SuccessorRun.controlState row boundary (some data) p.suffix 12
    let t := SuccessorRun.controlState row boundary (some data) p.suffix 13
    RTDB.Writer.Window.acknowledge (FlushSettlement.stage FlushSettlement.opened tx)
      (FlushSettlement.ticket tx) = FlushSettlement.drained ∧
    SecondFlush.observed row boundary (some data) p.prefixRows p.initial.id.digest 10 p.received =
      some (m.tag p.initial.id.digest, p.frozenTip) ∧
    p.gates.early.append ≤ p.gates.b.issued ∧
    Reachable HistoryA.hash [] s ∧ Steps HistoryA.hash [] s t ∧ Committed t 2 13 ∧
    fromHistory p = some [(1, tailRecord m.fileDigest)] ∧
    (fromHistory p).bind List.head? = p.readTable (history t 13) ∧
    request m.oldDigest m.fileDigest p.gates.b.work p.gates.b.work.done =
      .append [clockFile m.fileDigest] ∧
    (p.readTable (history t 13)).map (fun e =>
      (Repr.Catalog.publish (before m.oldDigest) 53 e.2).1.live) =
        some (required (image p)) := by
  intro p s t
  obtain ⟨clock, drained⟩ := FrozenPredecessor.decision parsed key version time answer
  obtain ⟨entriesAtCut, read, sent⟩ := from_packets p prior control clock
  obtain ⟨reachable, steps, committed, _⟩ := grouped p
  exact ⟨drained, p.observed.2.1, p.observed.2.2.1, reachable, steps, committed,
    entriesAtCut, read, sent, (submitted p).2.2⟩

variable {D : Type} [DecidableEq D]
  {disk : Log.RootStore.RootDisk Nat D (Header D)} {policy : RootPolicy Nat D}
  {digest : Header D → D} {noRoot : D} {candidate : RootWitness Nat D}
  {reader : Header D → Option (Tree × List Clock)}

/-- The media premise belongs to the authenticated opener.
Range validity and equality with the live batch clock are derived here. -/
theorem replay
    (opened : Log.RootStore.Opens disk policy digest noRoot candidate reader (image r, [first, second])) :
    (r.readTable r.thirteen).map (fun e =>
      (Repr.Catalog.publish (before r.material.oldDigest) 53 e.2).1.live) =
        (selected disk candidate.ref reader).map (fun pair => required pair.1) ∧
    TwoFile.openFiles Prod.fst (selected disk candidate.ref reader) =
      some (⟨none, [], afterB.live⟩ : Clock) := by
  rw [MultiCatalog.selected_pair opened]
  refine ⟨(submitted r).2.2, ?_⟩
  unfold image
  rw [TwoFile.opened _ _ _ _ _ _ ranges.2.2]
  have split : afterB.live = first.effects ++ second.effects := FrozenPredecessor.partition.2.1
  change some (⟨none, [], first.effects ++ second.effects⟩ : Clock) = _
  rw [← split]

end

end RTDB.System.Multi.FrozenClock
