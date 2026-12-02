import RTDB.Core.Temporal.FoldRows
import RTDB.System.Default.ReadBasis

set_option autoImplicit false

namespace RTDB.System.Default

open Compose Core.Temporal

private theorem recorded_basis_is_ordered {Value : Type} {view : Log.View (Database.Slot Value)}
    {cut seen : Core.Pos} {cap : Core.Time} {basis : Basis}
    (captured : Execution.physicalReadBasis view cut seen cap = some basis) : basis.cut ≤ basis.seen := by
  dsimp only [Execution.physicalReadBasis] at captured
  split at captured
  next within =>
    cases captured
    exact within.2.2.1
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
  shell_only_refuses basis meets queryWindow (recorded_basis_is_ordered captured) ordered ready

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
  rw [fold_eq_rows basis meets queryWindow (recorded_basis_is_ordered captured) ordered, clipped]
  rfl

end RTDB.System.Default
