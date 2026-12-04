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
    basis.seen = Execution.recordedTimeThrough ((run.state observation).database db).journal.view seen ∧
      (completeRead ready (fold events basis meets queryWindow) = .ok (capturedAnswer events basis queryWindow) ∨
        ∃ refusal, ready = .error refusal ∧ completeRead ready (fold events basis meets queryWindow) = .error (.inl refusal)) :=
  ⟨(recorded_basis_matches_cuts captured).2.2, shell_only_refuses basis meets queryWindow ordered ready⟩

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

theorem kafka_scan_admits_a_later_recorded_erase {Value : Type}
    {view : Log.View (Database.Slot Value)} {cut seen : Core.Pos} {cap : Core.Time}
    {table : Core.TableRef} {scan : ScanDomain Core.Iid} {eraser : Event Core.Iid Value}
    {events : List (Core.TableRef × Event Core.Iid Value)}
    (valid : Core.WF (view.history.filterMap (fun slot => slot.map (·.stored.entry))))
    (captured : Execution.physicalReadBasis view cut seen cap = some scan.basis)
    (placement : Execution.RecordedErasure view table eraser)
    (observed : placement.position ≤ seen)
    (present : (table, eraser) ∈ events) (touches : scan.meets eraser.iid = true) :
    tableEvent (table, eraser) ∈ tableErases events table scan := by
  have atSeen := (recorded_basis_matches_cuts captured).2.2
  apply (admitted_erase_iff _ _ _).mpr
  refine ⟨List.mem_map.mpr ⟨_, present, rfl⟩, placement.is_marker, ?_, ?_⟩
  · change eraser.time ≤ scan.basis.seen
    rw [atSeen]
    exact (placement.time_matches_cut valid seen).mpr observed
  · simpa [tableScan, tableEvent] using touches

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

end RTDB.System.Default
