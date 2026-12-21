import RTDB.System.Multi.SeatedOpening
import RTDB.Repr.Flush

set_option autoImplicit false

namespace RTDB.System.Multi.FrozenPredecessor

open RecoveredImage
open _root_.Logkeeper.Ideal _root_.Logkeeper.Ideal.Export

noncomputable section
set_option maxRecDepth 8192
set_option maxHeartbeats 8000000

/- The post-birth branch of pipeline/seat.rs segment_opening.
   Written and beacon are different successful outcomes of the inspection.
   Neither causes start_writer to append a boundary. -/
inductive Prior where
  | segment | checkpoint | root | empty

inductive Opening where
  | written | beacon | boundary (stop : Nat)

def segmentOpening (prior : Prior) (base stop head : Nat) : Option Opening :=
  if base ≤ head then some .written
  else if head ≠ stop then none
  else match prior with
    | .segment => some (.boundary head)
    | .checkpoint | .root | .empty => some .beacon

structure Cut where
  stop : Nat
  throughTx : Option Nat

/-- Only the completed batch index matters here.
    A keyed empty decision still contributes a batch, unlike a control. -/
def boundaryKey (s : Repr.Flush.State Core.Time) : Option (Nat × Core.Time) :=
  s.live.getLast?.filter (fun key => s.absorbed < key.1)

def completed (s : Repr.Flush.State Core.Time) : Option Nat :=
  (boundaryKey s).map Prod.fst

/-- The section stores only the version. A successful empty cut is distinct
from a version mismatch, which rejects the section. -/
def replayBoundary (s : Repr.Flush.State Core.Time) (recorded : Option Nat) :
    Option (Option (Nat × Core.Time)) :=
  if recorded = completed s then some (boundaryKey s) else none

/-- Publication can remove an arbitrary prefix. The remaining selection and
every replay result still follow from the journal and the absorbed version. -/
theorem boundary_exact {s : Repr.Flush.State Core.Time} {journal : List (Nat × Core.Time)}
    (reached : Repr.Flush.Reached Core.Time s journal) (recorded : Option Nat) :
    let key := journal.getLast?.filter (fun k => s.absorbed < k.1)
    completed s = key.map Prod.fst ∧
      replayBoundary s recorded = if recorded = key.map Prod.fst then some key else none := by
  intro key
  have last : boundaryKey s = key := by
    simp [boundaryKey, Repr.Flush.live_boundary reached, key]
  simp [replayBoundary, completed, last]

#print axioms boundary_exact

def cutBoundary (base head stop : Nat) (s : Repr.Flush.State Core.Time) : Option Cut :=
  if head = stop ∧ stop + 1 = base then some ⟨stop, completed s⟩ else none

/-- Projection of a successful install with no birth append due.
    The second head is sampled at cut_boundary, after the opening decision. -/
def startWriter (prior : Prior) (base stop applied head : Nat)
    (s : Repr.Flush.State Core.Time) : Option Cut :=
  match segmentOpening prior base stop applied with
  | some (.boundary tip) => cutBoundary base head tip s
  | some .written | some .beacon | none => none

def source := sourceA (Record.ExampleA.codec Command) Record.ExampleA.producer
def table := source.table
theorem table_eq : table = 1 := rfl

def items := Record.ExampleA.front Command ++ Record.ExampleA.back Command

/-- Use only the batch clock of the retained items.
    In particular this projection forgets request identities and operation values. -/
def clock {V A : Type} : Record.Item V A Command → Option Core.Time
  | .control .. => none
  | .tx tx _ => some tx.time

def clocks := items.map clock

def tick (s : Repr.Flush.State Core.Time) : Option Core.Time → Repr.Flush.State Core.Time
  | none => s.note (s.head + 1)
  | some time => s.batch (s.head + 1) [time]

theorem completed_tick (s : Repr.Flush.State Core.Time) (time : Core.Time) :
    completed (tick s (some time)) =
      if s.absorbed < s.head + 1 then some (s.head + 1) else none := by
  by_cases fresh : s.absorbed < s.head + 1 <;>
    simp [completed, boundaryKey, tick, Repr.Flush.State.batch, List.getLast?_append,
      Option.filter_some, fresh]

def live (xs : List (Option Core.Time)) :=
  xs.foldl tick (⟨source.basis.offset, 0, []⟩ : Repr.Flush.State Core.Time)

theorem live_frontier (xs : List (Option Core.Time)) :
    (live xs).head = xs.length + source.basis.offset ∧ (live xs).absorbed = 0 := by
  have advance (s : Repr.Flush.State Core.Time) :
      (xs.foldl tick s).head = xs.length + s.head ∧ (xs.foldl tick s).absorbed = s.absorbed := by
    induction xs generalizing s with
    | nil => simp
    | cons time tail ih =>
      rw [List.foldl_cons, (ih _).1, (ih _).2]
      cases time <;> simp [tick, Repr.Flush.State.note, Repr.Flush.State.batch,
        Nat.add_right_comm, ← Nat.add_assoc]
  exact advance _

def batches (base : Nat) (xs : List (Option Core.Time)) : List (Nat × Core.Time) :=
  (xs.zipIdx (base + 1)).filterMap fun (time, pos) => time.map (pos, ·)

/-- Every packet advances the version, even if it contributes no batch. -/
theorem tick_reached {s : Repr.Flush.State Core.Time} {journal : List (Nat × Core.Time)}
    (reached : Repr.Flush.Reached Core.Time s journal) (xs : List (Option Core.Time)) :
    Repr.Flush.Reached Core.Time (xs.foldl tick s) (journal ++ batches s.head xs) := by
  induction xs generalizing s journal with
  | nil => simpa [batches] using reached
  | cons time xs ih =>
    cases time with
    | none => exact ih (reached.note (s.head + 1) (Nat.lt_succ_self _))
    | some t =>
      have next := ih (reached.batch (s.head + 1) [t] (Nat.lt_succ_self _))
      rw [List.append_assoc] at next
      exact next

theorem live_reached (xs : List (Option Core.Time)) :
    Repr.Flush.Reached Core.Time (live xs) (batches source.basis.offset xs) :=
  tick_reached (Repr.Flush.Reached.start.note source.basis.offset (by decide)) xs

/-- Two reachable clocks can accept exactly the same section yet recover
different keys. Agreement on the section cannot authenticate the time. -/
theorem version_not_time (p q : Core.Time) (different : p ≠ q) :
    let writer := live [some p]
    let reader := live [some q]
    completed writer = completed reader ∧
      replayBoundary reader (completed writer) = some (some (41, q)) ∧
      replayBoundary reader (completed writer) ≠ replayBoundary writer (completed writer) := by
  intro writer reader
  refine ⟨rfl, rfl, ?_⟩
  change some (some (41, q)) ≠ some (some (41, p))
  simp [Ne.symm different]

#print axioms live_reached
#print axioms version_not_time

def six := live clocks
def selected : Cut := ⟨clocks.length, completed six⟩

theorem selected_eq : selected = ⟨6, some 46⟩ := rfl

theorem retained :
    let row := Record.ExampleA.row
    WriterOpening.loadBirth source (HistoryA.packets row) (RecoveredA.retained row).records =
      some (emptyMaterial, (events [items]).foldl Directory.step
        (directory (Core.Resolve.Retained.project []))) ∧
    (Record.ExampleA.beforeFrames ++ Record.ExampleA.afterFrames).mapM
      (source.codec.read source.basis) = some items ∧
    source.basis.version selected.stop = selected.throughTx :=
  ⟨WriterOpening.loadedExample, rfl, rfl⟩

/-- The sealed end and the installed base are observations of the takeover.
    The retained page supplies the applied length independently. -/
theorem opening {R : Type} (row : Nat → R) :
    (SuccessorRun.takeover row).sealed 1 = some ⟨6, HistoryA.votes, 39⟩ ∧
    (SuccessorRun.takeover row).gen 2 = some SuccessorRun.liveGen ∧
    startWriter .segment SuccessorRun.liveGen.base (SuccessorRun.takeover row).frontier
      (RecoveredA.retained row).records.length (SuccessorRun.takeover row).frontier six =
        some selected := by
  obtain ⟨sealed, _, installed, frontier, _, _⟩ := SuccessorRun.cuts row
  refine ⟨sealed, installed, ?_⟩
  rw [frontier] <;> rfl

theorem controls :
    segmentOpening .segment 7 6 7 = some .written ∧
    segmentOpening .root 7 6 6 = some .beacon ∧
    startWriter .segment 7 6 7 7 six = none ∧
    startWriter .root 7 6 6 6 six = none ∧
    segmentOpening .segment 7 6 5 = none ∧
    startWriter .segment 7 6 6 7 six = none ∧
    startWriter .segment 7 6 6 6 (six.absorb 46) = some ⟨6, none⟩ :=
  ⟨rfl, rfl, rfl, rfl, rfl, rfl, rfl⟩

/- Schedule has a coarser alphabet.
   A beacon projects the first untimed control and sibling projects only a timed batch.
   Reopen the replayed state with genesis owed, without inventing a stored root at six. -/
def entry : Option Core.Time → Schedule.Entry
  | none => .beacon
  | some time => .tx (.at .sibling time.toNat)

def recovered := (clocks.map entry).foldl Schedule.absorb Schedule.init.rs

def installed := Schedule.init.reopen Schedule.fixed Schedule.birth
  (Schedule.absorb recovered .genesis) true

def opened := Schedule.step Schedule.fixed installed .boundaryCut

def writer := Schedule.step Schedule.fixed opened (.tx (.at .sibling 222))

def nextSlot := writer.rs.lsn + 1

theorem writer_tip : writer.rs.lsn = 8 := rfl
theorem writer_serving : writer.phase = .serving := rfl
theorem nextSlot_eq : nextSlot = 9 := rfl

/-- The pending stamp survives B, even though the live stamp advances.
    The file control records the frozen stamp and an Own cut cannot overtake it. -/
theorem pending :
    Schedule.replay Schedule.verify Schedule.init.rs (clocks.map entry) = some recovered ∧
    Schedule.replay Schedule.verify writer.base.rs writer.log = some writer.rs ∧
    (Schedule.step Schedule.fixed installed (.tx (.at .sibling 222))) = installed ∧
    opened.rs.cut = some ⟨selected.stop, recovered.stamp, true⟩ ∧
    writer.rs.cut = opened.rs.cut ∧ writer.rs.stamp.row + source.basis.offset = 48 ∧
    (Schedule.step Schedule.fixed writer .flush) = writer ∧
    opened.frames.getLast?.map (fun f => (f.shift source.basis.offset).kind) =
      some (.boundary 6 46) ∧
    (Schedule.step Schedule.fixed writer (.file .batches)).frames.getLast?.map
      (fun f => (f.lsn, (f.shift source.basis.offset).kind)) =
      some (nextSlot, .publish .batches 46) :=
  ⟨rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl⟩

def afterB := tick (tick six none) (some 222)

def frozen (s : Repr.Flush.State Core.Time) (cut : Cut) :=
  match cut.throughTx with
  | none => []
  | some hi => Repr.Flush.freeze s.absorbed hi s.live

def positions := (frozen afterB selected).map Prod.fst
def tailPositions := (Repr.Flush.tailAfter six.head afterB.live).map Prod.fst

theorem positions_eq : positions = [42, 43, 44, 45, 46] := rfl
theorem tailPositions_eq : tailPositions = [48] := rfl

theorem partition :
    frozen afterB selected = six.live ∧
    afterB.live = frozen afterB selected ++ [(48, 222)] ∧
    completed afterB = some 48 ∧ selected.throughTx ≠ none :=
  ⟨rfl, rfl, rfl, by rw [selected_eq]; intro h; cases h⟩

/-- Missing bytes differ from an untimed control.
    This clock forgets payloads and does not decode a boundary section. -/
def observe {V : Type} (packet : Packet V) : Option (Option Core.Time) := do
  let f ← packet
  match f.stored.entry with
  | .batch b => return if b.key.isSome then some b.t else none
  | _ => return none

theorem retained_clocks :
    (RecoveredA.retained Record.ExampleA.row).records.map observe = clocks.map some := rfl

/-- Transport the projection to the actual packets, without constraining payload values.
    The caller still owes authentication and the native section correspondence. -/
theorem throughB {V : Type} (row : Nat → Packet V) (first data : Packet V)
    (prior : (RecoveredA.retained row).records.map observe = clocks.map some)
    (control : observe first = some none) (batch : observe data = some (some 222)) :
    let s := SuccessorRun.throughB row first data
    Acked s 2 8 ∧
    ((List.range 8).map (fun i => history s (i+1))).map observe =
      (clocks ++ [none, some 222]).map some ∧
    live (clocks ++ [none, some 222]) = afterB ∧ s.wlen 2 + 1 = nextSlot := by
  intro s
  refine ⟨SuccessorRun.ack row first data, ?_, rfl, rfl⟩
  change (HistoryA.birthPage row).records.map observe = clocks.map some at prior
  dsimp only [s]
  rw [SuccessorRun.records, List.map_append, prior, List.map_cons, control,
    List.map_cons, batch, List.map_nil, List.map_append] <;> rfl

end

end RTDB.System.Multi.FrozenPredecessor
