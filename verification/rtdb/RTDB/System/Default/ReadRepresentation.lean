import RTDB.Core.Temporal.FoldRows
import RTDB.Query.ReadAdmission
import RTDB.System.Default.ReadBasis

set_option autoImplicit false

namespace RTDB.System.Default

open Compose Core.Temporal

private theorem recorded_basis_matches_cuts {Value : Type} {view : Log.View (Database.Slot Value)}
    {cut seen : Core.Pos} {cap : Core.Time} {basis : Basis}
    (captured : Execution.physicalReadBasis view cut seen cap = some basis) :
    basis.cut ≤ basis.seen ∧ basis.cut = Execution.recordedTimeThrough view cut ∧
      basis.seen = Execution.recordedTimeThrough view seen := by
  dsimp only [Execution.physicalReadBasis] at captured
  split at captured
  next within =>
    cases captured
    exact ⟨within.2.2.1, rfl, rfl⟩
  next => contradiction

/-- For supplied ordered events, the fold uses the captured Kafka basis and returns the reference answer or a shell refusal. -/
theorem kafka_read_fold_refines_the_reference {Value : Type}
    (run : Run (machine (Kafka.backend Value))) (db : DatabaseId) (observation : Nat)
    {cut seen : Core.Pos} {cap : Core.Time} {basis : Basis}
    (captured : Execution.physicalReadBasis ((run.state observation).database db).journal.view cut seen cap = some basis)
    (events : List (Event Core.Iid Value)) (meets : Core.Iid → Bool) (queryWindow : Window)
    (ordered : events.Pairwise (fun prior next => orderedAfter next prior = true))
    (ready : Except ReadFailure Unit) :
    completeRead ready (fold events basis meets queryWindow) =
        (answer events basis meets queryWindow).mapError Sum.inr ∨
      ∃ refusal, ready = .error refusal ∧ completeRead ready (fold events basis meets queryWindow) = .error (.inl refusal) :=
  shell_only_refuses basis meets queryWindow (recorded_basis_matches_cuts captured).1 ordered ready

/-- A touching erasure observed after the captured cut still refuses the clipped read when the shell is ready. -/
theorem kafka_read_fold_refuses_a_later_recorded_erasure {Value : Type}
    (view : Log.View (Database.Slot Value)) {cut seen : Core.Pos} {cap : Core.Time} {basis : Basis}
    (valid : Core.WF (view.history.filterMap (fun slot => slot.map (·.stored.entry))))
    (captured : Execution.physicalReadBasis view cut seen cap = some basis)
    {table : Core.TableRef} (eraser : Event Core.Iid Value) (placement : Execution.RecordedErasure view table eraser)
    (afterCut : cut < placement.position) (observed : placement.position ≤ seen)
    (events : List (Event Core.Iid Value)) (meets : Core.Iid → Bool) (queryWindow : Window)
    (present : eraser ∈ events) (touches : meets eraser.iid = true)
    (ordered : (events.filter (Erase.Temporal.keepMarker eraser)).Pairwise
      (fun prior next => orderedAfter next prior = true)) :
    completeRead (.ok ()) (fold (events.filter (Erase.Temporal.keepMarker eraser)) basis meets queryWindow) =
      .error (.inr .erasedUnderView) := by
  have clipped := Execution.clipped_old_cut_refuses_observed_erasure view valid captured eraser placement
    afterCut observed events meets queryWindow present touches
  rw [fold_eq_rows basis meets queryWindow (recorded_basis_matches_cuts captured).1 ordered, clipped]
  rfl

open Query.ReadAdmission

private def tableEvent {Value : Type} (selection : Core.TableRef × Event Core.Iid Value) :
    Event (Core.TableRef × Core.Iid) Value :=
  ⟨(selection.1, selection.2.iid), selection.2.coord, selection.2.op⟩

private def tableScan (selection : Core.TableRef × ScanDomain Core.Iid) :
    ScanDomain (Core.TableRef × Core.Iid) :=
  ⟨selection.2.basis, fun (table, iid) => decide (table = selection.1) && selection.2.meets iid⟩

/-- Check the admitted scans of one database with each IID qualified by its table. -/
def checkTableScans {Value : Type} (events : List (Core.TableRef × Event Core.Iid Value))
    (scans : List (Core.TableRef × ScanDomain Core.Iid)) : Except Refusal Unit :=
  check (events.map tableEvent) (scans.map tableScan)

/-- A scan that touches an erasure in its captured interval refuses the whole query. -/
theorem kafka_query_refuses_a_crossed_scan_cut {Value : Type}
    {view : Log.View (Database.Slot Value)} {cut seen : Core.Pos} {cap : Core.Time}
    {table : Core.TableRef} {scan : ScanDomain Core.Iid} {eraser : Event Core.Iid Value}
    {events : List (Core.TableRef × Event Core.Iid Value)} {scans : List (Core.TableRef × ScanDomain Core.Iid)}
    (valid : Core.WF (view.history.filterMap (fun slot => slot.map (·.stored.entry))))
    (captured : Execution.physicalReadBasis view cut seen cap = some scan.basis)
    (placement : Execution.RecordedErasure view table eraser)
    (afterCut : cut < placement.position) (observed : placement.position ≤ seen)
    (planned : (table, scan) ∈ scans) (present : (table, eraser) ∈ events) (touches : scan.meets eraser.iid = true) :
    checkTableScans events scans = .error .erasedUnderView := by
  obtain ⟨atCut, atSeen⟩ := (recorded_basis_matches_cuts captured).2
  apply refused_iff.mpr
  refine ⟨tableScan (table, scan), List.mem_map.mpr ⟨_, planned, rfl⟩,
    tableEvent (table, eraser), List.mem_map.mpr ⟨_, present, rfl⟩, placement.is_marker, ?_, ?_, ?_⟩
  · change scan.basis.cut < eraser.time
    rw [atCut]
    exact Int.lt_of_not_ge (fun early => Nat.not_le_of_lt afterCut ((placement.time_matches_cut valid cut).mp early))
  · change eraser.time ≤ scan.basis.seen
    rw [atSeen]
    exact (placement.time_matches_cut valid seen).mpr observed
  · simpa [tableScan, tableEvent] using touches

theorem unscanned_table_keeps_query_admission {Value : Type}
    (events : List (Core.TableRef × Event Core.Iid Value)) (scans : List (Core.TableRef × ScanDomain Core.Iid))
    (table : Core.TableRef) (event : Event Core.Iid Value)
    (outside : ∀ scan ∈ scans, table ≠ scan.1) :
    checkTableScans (events ++ [(table, event)]) scans = checkTableScans events scans := by
  suffices decisions : (scans.map tableScan).any (fun scan =>
      ((events ++ [(table, event)]).map tableEvent).any (erasureTouches scan.basis scan.meets)) =
        (scans.map tableScan).any (fun scan =>
          (events.map tableEvent).any (erasureTouches scan.basis scan.meets)) by
    unfold checkTableScans check
    rw [decisions]
  induction scans with
  | nil => rfl
  | cons scan rest ih =>
    have unchanged := ih (fun scan member => outside scan (List.mem_cons_of_mem _ member))
    simp only [List.map_cons, List.any_cons]
    rw [unchanged]
    simp [List.any_append, erasureTouches, tableEvent, tableScan, outside scan List.mem_cons_self]

theorem query_admission_keeps_erasures_in_their_table :
    let selected : Core.TableRef := ⟨"public", "items"⟩
    let other : Core.TableRef := ⟨"archive", "items"⟩
    let iid : Core.Iid := Vector.replicate 16 0
    let marker : Event Core.Iid Unit := ⟨iid, ⟨5, 0⟩, .erase⟩
    let scan : ScanDomain Core.Iid := ⟨⟨3, 6, 4⟩, fun candidate => candidate == iid⟩
    checkTableScans [(other, marker)] [(selected, scan)] = .ok () ∧
      checkTableScans [(selected, marker)] [(selected, scan)] = .error .erasedUnderView := by
  exact ⟨rfl, rfl⟩

end RTDB.System.Default
