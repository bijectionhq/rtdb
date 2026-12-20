import RTDB.Core.Temporal.FoldRows
import RTDB.Query.ReadAdmission
import RTDB.Core.Resolve
import RTDB.Erase.Temporal
import RTDB.System.Compose.Database

set_option autoImplicit false

namespace RTDB.System.Execution

open Core

private def batchesAt {Value : Type} (slots : List (Compose.Database.Slot Value)) : List (Batch Value) :=
  batches (slots.filterMap frameEntry)

/-- Use a physical prefix so that an inert slot occupies a position without advancing time. -/
def recordedTimeThrough {Value : Type} (view : Log.View (Compose.Database.Slot Value)) (cut : Pos) : Time :=
  (Resolve.lastBatchTime ((view.history.take cut).map frameEntry)).getD (tMin - 1)

private theorem recordedTimeThrough_eq {Value : Type} (view : Log.View (Compose.Database.Slot Value)) (cut : Pos) :
    recordedTimeThrough view cut = (((batchesAt (view.history.take cut)).getLast?).map Batch.t_c).getD (tMin - 1) := by
  simp only [recordedTimeThrough, Resolve.lastBatchTime, batchesAt]
  rw [List.filterMap_map, Function.id_comp]

private theorem actual_batch_member {Value : Type} {slots : List (Compose.Database.Slot Value)}
    {frame : Framed Value} {batch : Batch Value} {index : Nat}
    (positioned : slots[index]? = some (some frame)) (stored : frame.stored.entry = .batch batch) :
    batch ∈ batchesAt slots := by
  have found : Entry.batch batch ∈ slots.filterMap frameEntry :=
    List.mem_filterMap.mpr ⟨some frame, List.mem_of_getElem? positioned, by simp [frameEntry, stored]⟩
  exact List.mem_filterMap.mpr ⟨.batch batch, found, rfl⟩

private theorem earlier_batch_time {Value : Type} {bs : List (Batch Value)} {batch : Batch Value}
    (ordered : bs.Pairwise (fun left right => left.t_c < right.t_c)) (member : batch ∈ bs) :
    ∃ last, bs.getLast? = some last ∧ batch.t_c ≤ last.t_c := by
  rcases List.eq_nil_or_concat bs with empty | ⟨before, last, nonempty⟩
  · simp [empty] at member
  · rw [nonempty, List.concat_eq_append] at member ordered ⊢
    refine ⟨last, List.getLast?_concat, ?_⟩
    rcases List.mem_append.mp member with earlier | current
    · exact Int.le_of_lt ((List.pairwise_append.mp ordered).2.2 _ earlier _ (by simp))
    · exact (List.mem_singleton.mp current) ▸ Int.le_refl _

private theorem batchesAt_split {Value : Type} (slots : List (Compose.Database.Slot Value)) (n : Nat) :
    batchesAt slots = batchesAt (slots.take n) ++ batchesAt (slots.drop n) := by
  calc
    batchesAt slots = batchesAt (slots.take n ++ slots.drop n) :=
      congrArg batchesAt (List.take_append_drop n slots).symm
    _ = _ := by simp only [batchesAt, batches, List.filterMap_append]

theorem batch_time_matches_physical_cut {Value : Type} (view : Log.View (Compose.Database.Slot Value))
    (cut : Pos) {position : Pos} {frame : Framed Value} {batch : Batch Value}
    (valid : WF (view.history.filterMap Core.frameEntry))
    (positive : 0 < position) (located : view.history[position - 1]? = some (some frame))
    (stored : frame.stored.entry = .batch batch) :
    batch.t_c ≤ recordedTimeThrough view cut ↔ position ≤ cut := by
  have ordered : (batchesAt view.history).Pairwise (fun left right => left.t_c < right.t_c) := valid.1
  rw [batchesAt_split view.history cut, List.pairwise_append] at ordered
  constructor
  · intro included
    apply Nat.le_of_not_gt
    intro follows
    have after : (view.history.drop cut)[position - 1 - cut]? = some (some frame) := by
      have pastCut : cut ≤ position - 1 := Nat.le_pred_of_lt follows
      rw [List.getElem?_drop, Nat.add_sub_of_le pastCut, located]
    have member := actual_batch_member after stored
    have beyond : recordedTimeThrough view cut < batch.t_c := by
      rw [recordedTimeThrough_eq]
      cases last : (batchesAt (view.history.take cut)).getLast? with
      | none =>
        have fromGenesis := (valid.2 batch (actual_batch_member located stored)).1.1
        simpa [last] using Int.lt_of_lt_of_le (Int.sub_lt_self tMin (by decide : (0 : Int) < 1)) fromGenesis
      | some observed =>
        have timeBefore := ordered.2.2 observed (List.mem_of_getLast? last) batch member
        simpa [last] using timeBefore
    exact Int.not_lt.mpr included beyond
  · intro included
    have before : (view.history.take cut)[position - 1]? = some (some frame) := by
      have within : position - 1 < cut :=
        Nat.lt_of_lt_of_le (Nat.sub_lt positive (Nat.succ_pos 0)) included
      rw [List.getElem?_take_of_lt within, located]
    obtain ⟨last, ends, dominates⟩ := earlier_batch_time ordered.1 (actual_batch_member before stored)
    simpa [recordedTimeThrough_eq, ends] using dominates

/-- A control-only suffix need not change the recorded time.
The last batch selected at the older position still occurs in the observed prefix. -/
theorem recorded_time_through_mono {Value : Type} (view : Log.View (Compose.Database.Slot Value))
    (valid : WF (view.history.filterMap Core.frameEntry)) {cut seen : Pos} (ordered : cut ≤ seen) :
    recordedTimeThrough view cut ≤ recordedTimeThrough view seen := by
  have full : (batchesAt view.history).Pairwise (fun left right => left.t_c < right.t_c) := valid.1
  rw [batchesAt_split view.history seen, List.pairwise_append] at full
  have selectedPrefix := batchesAt_split (view.history.take seen) cut
  rw [List.take_take, Nat.min_eq_left ordered] at selectedPrefix
  rw [recordedTimeThrough_eq, recordedTimeThrough_eq]
  cases selected : (batchesAt (view.history.take cut)).getLast? with
  | none =>
    cases observed : (batchesAt (view.history.take seen)).getLast? with
    | none => exact Int.le_refl _
    | some last =>
      have member : last ∈ batchesAt view.history := by
        rw [batchesAt_split view.history seen]
        exact List.mem_append_left _ (List.mem_of_getLast? observed)
      exact Int.le_trans (Int.le_of_lt (Int.sub_lt_self tMin (by decide : (0 : Int) < 1)))
        (valid.2 last member).1.1
  | some batch =>
    have member : batch ∈ batchesAt (view.history.take seen) := by
      rw [selectedPrefix]
      exact List.mem_append_left _ (List.mem_of_getLast? selected)
    obtain ⟨last, observed, dominates⟩ := earlier_batch_time full.1 member
    simpa [observed] using dominates

def physicalReadBasis {Value : Type} (view : Log.View (Compose.Database.Slot Value))
    (cut seen : Pos) (cap : Time) : Option Temporal.Basis :=
  let throughCut := recordedTimeThrough view cut
  let throughSeen := recordedTimeThrough view seen
  if cut ≤ seen ∧ seen ≤ view.head ∧ throughCut ≤ throughSeen ∧ cap ≤ throughCut + 1 then
    some ⟨throughCut, throughSeen, cap⟩
  else none

/-- The selected and observed positions determine both horizons without
a separately supplied successful capture or ordering of timestamps. -/
theorem physical_basis_from_positions {Value : Type} (view : Log.View (Compose.Database.Slot Value))
    (valid : WF (view.history.filterMap Core.frameEntry)) {cut seen : Pos} {cap : Time}
    (ordered : cut ≤ seen) (within : seen ≤ view.head) (window : cap ≤ recordedTimeThrough view cut + 1) :
    physicalReadBasis view cut seen cap =
      some ⟨recordedTimeThrough view cut, recordedTimeThrough view seen, cap⟩ := by
  dsimp only [physicalReadBasis]
  exact ite_eq_left ⟨ordered, within, recorded_time_through_mono view valid ordered, window⟩

private theorem physical_basis_has_recorded_times {Value : Type}
    {view : Log.View (Compose.Database.Slot Value)} {cut seen : Pos} {cap : Time} {basis : Temporal.Basis}
    (captured : physicalReadBasis view cut seen cap = some basis) :
    basis.cut = recordedTimeThrough view cut ∧ basis.seen = recordedTimeThrough view seen := by
  dsimp only [physicalReadBasis] at captured
  split at captured
  · cases captured
    exact ⟨rfl, rfl⟩
  · contradiction

/-- Additional restrictions installed by read_prefix on durable assertions.
The snapshot's own limits, statement cap, overlays and masks are separate. -/
def rowPrefixAllows (foldEnd cut : Pos) (recorded : Option Time) (position : Pos) (time : Time) : Prop :=
  if foldEnd ≤ cut then True
  else position ≤ cut ∧ ∀ limit, recorded = some limit → time ≤ limit

/-- Equal recorded times cannot replace the version test, even when both
selections are from the same immutable fold. -/
theorem tied_prefix_separator :
    ¬ rowPrefixAllows 2 1 (some 100) 2 100 ∧ rowPrefixAllows 2 2 (some 100) 2 100 := by
  simp [rowPrefixAllows]

/-- On the physical view's ordered stream, derive both bounds from a batch
actually located in the row fold. Inert slots can put the cut above that fold.
The version check still applies when History has no recorded time. -/
theorem row_prefix_at_physical_cut {Value : Type}
    (view : Log.View (Compose.Database.Slot Value)) (foldEnd cut : Pos)
    {position : Pos} {frame : Framed Value} {batch : Batch Value}
    (valid : WF (view.history.filterMap Core.frameEntry)) (positive : 0 < position)
    (resident : (view.history.take foldEnd)[position - 1]? = some (some frame))
    (stored : frame.stored.entry = .batch batch) :
    rowPrefixAllows foldEnd cut (Resolve.lastBatchTime ((view.history.take cut).map frameEntry))
      position batch.t_c ↔ position ≤ cut := by
  obtain ⟨index, _⟩ := List.getElem?_eq_some_iff.mp resident
  rw [List.length_take] at index
  have within : position - 1 < foldEnd := Nat.lt_of_lt_of_le index (Nat.min_le_left _ _)
  rw [List.getElem?_take_of_lt within] at resident
  unfold rowPrefixAllows
  by_cases earlier : foldEnd ≤ cut
  · rw [ite_eq_left earlier]
    have included : position ≤ foldEnd := Nat.le_of_pred_lt within
    exact iff_of_true trivial (Nat.le_trans included earlier)
  · rw [ite_eq_right earlier]
    refine ⟨And.left, fun included => ⟨included, ?_⟩⟩
    intro limit atLimit
    have byCut := (batch_time_matches_physical_cut view cut valid positive resident stored).mpr included
    rwa [recordedTimeThrough, atLimit, Option.getD_some] at byCut

/-- Connect the version filter to the ordinary event branch of the captured
read. Erasures instead use the seen horizon in physical_scan_admits_a_later_recorded_erase. -/
theorem row_prefix_matches_admission {Value : Type}
    (view : Log.View (Compose.Database.Slot Value)) (foldEnd : Pos)
    {cut seen position : Pos} {cap : Time} {basis : Temporal.Basis}
    {frame : Framed Value} {batch : Batch Value} (event : Temporal.Event Iid Value)
    (valid : WF (view.history.filterMap Core.frameEntry))
    (captured : physicalReadBasis view cut seen cap = some basis)
    (positive : 0 < position)
    (resident : (view.history.take foldEnd)[position - 1]? = some (some frame))
    (stored : frame.stored.entry = .batch batch)
    (ordinary : event.op.isErase = false) (stamp : event.time = batch.t_c) :
    Temporal.atAdmission basis event = true ↔
      event.time ≤ basis.seen ∧ rowPrefixAllows foldEnd cut
        (Resolve.lastBatchTime ((view.history.take cut).map frameEntry)) position event.time := by
  simp only [Temporal.atAdmission, ordinary, Bool.false_or, Temporal.inCut, Bool.and_eq_true,
    decide_eq_true_eq, stamp, (physical_basis_has_recorded_times captured).1]
  rw [row_prefix_at_physical_cut view foldEnd cut valid positive resident stored]
  obtain ⟨index, _⟩ := List.getElem?_eq_some_iff.mp resident
  rw [List.length_take] at index
  rw [List.getElem?_take_of_lt (Nat.lt_of_lt_of_le index (Nat.min_le_left _ _))] at resident
  rw [batch_time_matches_physical_cut view cut valid positive resident stored]

theorem row_admission_from_positions {Value : Type}
    (view : Log.View (Compose.Database.Slot Value)) (foldEnd : Pos)
    {cut seen position : Pos} {cap : Time} {frame : Framed Value} {batch : Batch Value}
    (event : Temporal.Event Iid Value) (valid : WF (view.history.filterMap Core.frameEntry))
    (ordered : cut ≤ seen) (within : seen ≤ view.head) (window : cap ≤ recordedTimeThrough view cut + 1)
    (positive : 0 < position)
    (resident : (view.history.take foldEnd)[position - 1]? = some (some frame))
    (stored : frame.stored.entry = .batch batch)
    (ordinary : event.op.isErase = false) (stamp : event.time = batch.t_c) :
    Temporal.atAdmission ⟨recordedTimeThrough view cut, recordedTimeThrough view seen, cap⟩ event = true ↔
      event.time ≤ recordedTimeThrough view seen ∧ rowPrefixAllows foldEnd cut
        (Resolve.lastBatchTime ((view.history.take cut).map frameEntry)) position event.time :=
  row_prefix_matches_admission view foldEnd event valid
    (physical_basis_from_positions view valid ordered within window) positive resident stored ordinary stamp

theorem recorded_time_stable_at_old_cut {Value : Type} {earlier later : Log.View (Compose.Database.Slot Value)}
    (grows : earlier.Grows later) {cut : Pos} (recorded : cut ≤ earlier.head) :
    recordedTimeThrough later cut = recordedTimeThrough earlier cut := by
  obtain ⟨suffix, history⟩ := grows.1
  unfold recordedTimeThrough
  rw [← history, List.take_append_of_le_length recorded]

theorem physical_read_basis_stable_at_old_pair {Value : Type}
    {earlier later : Log.View (Compose.Database.Slot Value)} (grows : earlier.Grows later)
    {cut seen : Pos} {cap : Time} {basis : Temporal.Basis}
    (captured : physicalReadBasis earlier cut seen cap = some basis) :
    physicalReadBasis later cut seen cap = some basis := by
  dsimp only [physicalReadBasis] at captured ⊢
  split at captured
  next admitted =>
    obtain ⟨ordered, within, timeOrder, capBound⟩ := admitted
    have cutStable := recorded_time_stable_at_old_cut grows (Nat.le_trans ordered within)
    have seenStable := recorded_time_stable_at_old_cut grows within
    have notRolledBack : seen ≤ later.head := Nat.le_trans within grows.1.length_le
    rw [cutStable, seenStable, ite_eq_left ⟨ordered, notRolledBack, timeOrder, capBound⟩]
    exact captured
  next => contradiction

structure RecordedErasure {Value : Type} (view : Log.View (Compose.Database.Slot Value))
    (table : TableRef) (event : Temporal.Event Iid Value) where
  position : Pos
  positive : 0 < position
  batch : Batch Value
  located : ∃ frame, view.history[position - 1]? = some (some frame) ∧ frame.stored.entry = .batch batch
  time : event.time = batch.t_c
  scope : EraseScope
  bound : Pos
  operation : batch.ops[event.ordinal]? = some (.erase scope bound)
  sameTable : scope.table = table
  covered : event.iid ∈ scope.iids
  bounded : bound ≤ position
  lowered : event.op = if bound = position then .erase
    else .eraseBefore (recordedTimeThrough view (bound - 1) + 1)

theorem RecordedErasure.is_marker {Value : Type} {view : Log.View (Compose.Database.Slot Value)}
    {table : TableRef} {event : Temporal.Event Iid Value} (placement : RecordedErasure view table event) :
    event.op.isErase = true := by
  rw [placement.lowered]
  split <;> rfl

theorem RecordedErasure.time_matches_cut {Value : Type}
    {view : Log.View (Compose.Database.Slot Value)} {table : TableRef} {event : Temporal.Event Iid Value}
    (placement : RecordedErasure view table event) (valid : WF (view.history.filterMap Core.frameEntry))
    (cut : Pos) : event.time ≤ recordedTimeThrough view cut ↔ placement.position ≤ cut := by
  obtain ⟨_, located, stored⟩ := placement.located
  rw [placement.time]
  exact batch_time_matches_physical_cut view cut valid placement.positive located stored

/-- For a bound before the erasure slot, the lowered time predicate selects exactly the batches before that bound. -/
theorem RecordedErasure.bounded_prefix {Value : Type}
    {view : Log.View (Compose.Database.Slot Value)} {table : TableRef} {event : Temporal.Event Iid Value}
    (placement : RecordedErasure view table event) (strict : placement.bound < placement.position)
    (valid : WF (view.history.filterMap Core.frameEntry))
    {position : Pos} {frame : Framed Value} {batch : Batch Value}
    (positive : 0 < position) (located : view.history[position - 1]? = some (some frame))
    (stored : frame.stored.entry = .batch batch) :
    event.op.erasesAt batch.t_c = true ↔ position < placement.bound := by
  rw [placement.lowered, ite_eq_right (Nat.ne_of_lt strict)]
  simp only [Temporal.Operation.erasesAt, decide_eq_true_eq]
  have exactCut : batch.t_c ≤ recordedTimeThrough view (placement.bound - 1) ↔ position ≤ placement.bound - 1 :=
    batch_time_matches_physical_cut view (placement.bound - 1) valid positive located stored
  constructor
  · intro erased
    have included : position ≤ placement.bound - 1 := exactCut.mp (Int.le_of_lt_add_one erased)
    have boundPositive := Nat.lt_of_lt_of_le positive (Nat.le_trans included (Nat.sub_le ..))
    exact Nat.lt_of_le_pred boundPositive included
  · intro beforeBound
    exact Int.lt_add_one_of_le (exactCut.mpr (Nat.le_pred_of_lt beforeBound))

/-- At a cut containing the erasure, two histories with that marker have the same answer if they agree after clipping. -/
theorem fresh_erasure_independent_at_physical_cut {Value : Type} {table : TableRef}
    (view : Log.View (Compose.Database.Slot Value)) {cut seen : Pos} {cap : Time} {basis : Temporal.Basis}
    (valid : WF (view.history.filterMap Core.frameEntry))
    (captured : physicalReadBasis view cut seen cap = some basis)
    (eraser : Temporal.Event Iid Value) (placement : RecordedErasure view table eraser) (applied : placement.position ≤ cut)
    (left right : List (Temporal.Event Iid Value)) (meets : Iid → Bool) (window : Temporal.Window)
    (leftMarker : eraser ∈ left) (rightMarker : eraser ∈ right)
    (sameRemaining : left.filter (Erase.Temporal.keepMarker eraser) = right.filter (Erase.Temporal.keepMarker eraser)) :
    Temporal.answer left basis meets window = Temporal.answer right basis meets window := by
  have ordered : basis.cut ≤ basis.seen := by
    dsimp only [physicalReadBasis] at captured
    split at captured
    next bounds =>
      cases captured
      exact bounds.2.2.1
    next => contradiction
  have atCut := (physical_basis_has_recorded_times captured).1
  have byCut : eraser.time ≤ basis.cut := by
    rw [atCut]
    exact (placement.time_matches_cut valid cut).mpr applied
  have included : Temporal.atAdmission basis eraser = true := by
    simp [Temporal.atAdmission, placement.is_marker, Int.le_trans byCut ordered]
  exact Erase.Temporal.fresh_noninterference left right basis eraser meets window
    leftMarker rightMarker included sameRemaining

/-- Clipping an observed erase leaves the captured answer at an older cut unchanged. -/
theorem clipped_old_cut_keeps_its_masked_answer {Value : Type} {table : TableRef}
    (view : Log.View (Compose.Database.Slot Value)) {cut seen : Pos} {cap : Time} {basis : Temporal.Basis}
    (valid : WF (view.history.filterMap Core.frameEntry))
    (captured : physicalReadBasis view cut seen cap = some basis)
    (eraser : Temporal.Event Iid Value) (placement : RecordedErasure view table eraser)
    (observed : placement.position ≤ seen)
    (events : List (Temporal.Event Iid Value)) (meets : Iid → Bool) (window : Temporal.Window)
    (present : eraser ∈ events) :
    Temporal.answer (events.filter (Erase.Temporal.keepMarker eraser)) basis meets window =
      .ok (Temporal.capturedAnswer events basis window) := by
  have atSeen := (physical_basis_has_recorded_times captured).2
  have markerSeen : eraser.time ≤ basis.seen := by
    rw [atSeen]
    exact (placement.time_matches_cut valid seen).mpr observed
  have included : Temporal.atAdmission basis eraser = true := by
    simp [Temporal.atAdmission, placement.is_marker, markerSeen]
  exact Erase.Temporal.successor_exact events basis eraser meets window present included

theorem a_barrier_preserves_the_read_cut_and_erase_bound :
    let digest : Digest := Vector.replicate 32 0
    let iid : Iid := Vector.replicate 16 0
    let table : TableRef := ⟨"public", "people"⟩
    let scope : EraseScope := ⟨table, [iid]⟩
    let first : Framed Unit := ⟨1, ⟨digest, none⟩, ⟨.batch ⟨6, [], none, none⟩, digest⟩⟩
    let batch : Batch Unit := ⟨7, [.assert digest, .erase scope 2], none, none⟩
    let later : Framed Unit := ⟨3, ⟨digest, none⟩, ⟨.batch batch, digest⟩⟩
    let view : Log.View (Compose.Database.Slot Unit) := ⟨[some first, none, some later], 0, by decide⟩
    let extended : Log.View (Compose.Database.Slot Unit) := ⟨view.history ++ [none], 0, by decide⟩
    let eraser : Temporal.Event Iid Unit := ⟨iid, ⟨7, 1⟩, .eraseBefore 7⟩
    physicalReadBasis view 2 3 7 = some ⟨6, 7, 7⟩ ∧
      physicalReadBasis extended 2 3 7 = some ⟨6, 7, 7⟩ ∧ Nonempty (RecordedErasure view table eraser) := by
  refine ⟨rfl, rfl, ⟨{
    position := 3
    positive := by decide
    batch := _
    located := ⟨_, rfl, rfl⟩
    time := rfl
    scope := _
    bound := 2
    operation := rfl
    sameTable := rfl
    covered := by simp
    bounded := by decide
    lowered := rfl }⟩⟩

open Core.Temporal

/-- For supplied ordered events, the fold uses the captured physical basis and returns the reference answer or a shell refusal. -/
theorem read_fold_at_physical_basis_refines_the_reference {Value : Type}
    (view : Log.View (Compose.Database.Slot Value))
    {cut seen : Core.Pos} {cap : Core.Time} {basis : Basis}
    (captured : physicalReadBasis view cut seen cap = some basis)
    (events : List (Event Core.Iid Value)) (meets : Core.Iid → Bool) (queryWindow : Window)
    (ordered : events.Pairwise (fun prior next => orderedAfter next prior = true))
    (ready : Except ReadFailure Unit) :
    basis.seen = recordedTimeThrough view seen ∧
      (completeRead ready (Temporal.fold events basis meets queryWindow) = .ok (capturedAnswer events basis queryWindow) ∨
        ∃ refusal, ready = .error refusal ∧
          completeRead ready (Temporal.fold events basis meets queryWindow) = .error (.inl refusal)) :=
  ⟨(physical_basis_has_recorded_times captured).2, shell_only_refuses basis meets queryWindow ordered ready⟩

open Query.ReadAdmission

private def tableEvent {Value : Type} (selection : Core.TableRef × Event Core.Iid Value) :
    Event (Core.TableRef × Core.Iid) Value :=
  ⟨(selection.1, selection.2.iid), selection.2.coord, selection.2.op⟩

private def tableScan (selection : Core.TableRef × ScanDomain Core.Iid) :
    ScanDomain (Core.TableRef × Core.Iid) :=
  ⟨selection.2.basis, fun (table, iid) => decide (table = selection.1) && selection.2.meets iid⟩

def tableErases {Value : Type} (events : List (Core.TableRef × Event Core.Iid Value))
    (table : Core.TableRef) (scan : ScanDomain Core.Iid) : List (Event (Core.TableRef × Core.Iid) Value) :=
  admittedErases (events.map tableEvent) (tableScan (table, scan))

theorem physical_scan_admits_a_later_recorded_erase {Value : Type}
    {view : Log.View (Compose.Database.Slot Value)} {cut seen : Core.Pos} {cap : Core.Time}
    {table : Core.TableRef} {scan : ScanDomain Core.Iid} {eraser : Event Core.Iid Value}
    {events : List (Core.TableRef × Event Core.Iid Value)}
    (valid : Core.WF (view.history.filterMap Core.frameEntry))
    (captured : physicalReadBasis view cut seen cap = some scan.basis)
    (placement : RecordedErasure view table eraser)
    (observed : placement.position ≤ seen)
    (present : (table, eraser) ∈ events) (touches : scan.meets eraser.iid = true) :
    tableEvent (table, eraser) ∈ tableErases events table scan := by
  have atSeen := (physical_basis_has_recorded_times captured).2
  apply (admitted_erase_iff _ _ _).mpr
  refine ⟨List.mem_map.mpr ⟨_, present, rfl⟩, placement.is_marker, ?_, ?_⟩
  · change eraser.time ≤ scan.basis.seen
    rw [atSeen]
    exact (placement.time_matches_cut valid seen).mpr observed
  · simpa [tableScan, tableEvent] using touches

/-- The scan uses the same physical pair as ordinary admission.
A recorded marker strictly beyond the selected position is still required. -/
theorem later_erase_from_positions {Value : Type}
    {view : Log.View (Compose.Database.Slot Value)} {cut seen : Core.Pos} {cap : Core.Time}
    {table : Core.TableRef} {eraser : Event Core.Iid Value}
    {events : List (Core.TableRef × Event Core.Iid Value)} (meets : Core.Iid → Bool)
    (valid : Core.WF (view.history.filterMap Core.frameEntry))
    (placement : RecordedErasure view table eraser)
    (later : cut < placement.position) (observed : placement.position ≤ seen)
    (within : seen ≤ view.head) (window : cap ≤ recordedTimeThrough view cut + 1)
    (present : (table, eraser) ∈ events) (touches : meets eraser.iid = true) :
    recordedTimeThrough view cut < eraser.time ∧
      tableEvent (table, eraser) ∈ tableErases events table
        ⟨⟨recordedTimeThrough view cut, recordedTimeThrough view seen, cap⟩, meets⟩ := by
  refine ⟨Int.lt_of_not_ge (fun before => Nat.not_le_of_lt later
    ((placement.time_matches_cut valid cut).mp before)), ?_⟩
  exact physical_scan_admits_a_later_recorded_erase
    (scan := ⟨⟨recordedTimeThrough view cut, recordedTimeThrough view seen, cap⟩, meets⟩)
    valid (physical_basis_from_positions view valid (Nat.le_trans (Nat.le_of_lt later) observed) within window)
    placement observed present touches

theorem unscanned_table_keeps_query_admission {Value : Type}
    (events : List (Core.TableRef × Event Core.Iid Value)) (scan : ScanDomain Core.Iid)
    (table other : Core.TableRef) (event : Event Core.Iid Value) (outside : other ≠ table) :
    tableErases (events ++ [(other, event)]) table scan = tableErases events table scan := by
  simp [tableErases, admittedErases, tableScan, tableEvent, outside]

theorem query_admission_keeps_erasures_in_their_table :
    let selected : Core.TableRef := ⟨"public", "items"⟩
    let other : Core.TableRef := ⟨"archive", "items"⟩
    let iid : Core.Iid := Vector.replicate 16 0
    let marker : Event Core.Iid Unit := ⟨iid, ⟨5, 0⟩, .erase⟩
    let scan : ScanDomain Core.Iid := ⟨⟨3, 6, 4⟩, fun candidate => candidate == iid⟩
    tableErases [(other, marker)] selected scan = [] ∧
      tableErases [(selected, marker)] selected scan = [tableEvent (selected, marker)] := by
  exact ⟨rfl, rfl⟩

end RTDB.System.Execution
