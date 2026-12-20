import RTDB.Core.Temporal.FoldRows
import RTDB.Core.Temporal.Refusal
import RTDB.Erase.Reclamation
import RTDB.Erase.Views

namespace RTDB.Erase.Temporal

open RTDB.Core.Temporal

variable {Key Value : Type} [DecidableEq Key] [Ord Key]

def keepMarker (eraser event : Event Key Value) : Bool :=
  event.op.isErase || !(erases eraser event)

omit [Ord Key] in
private theorem only_marker_erases {candidate event : Event Key Value}
    (masks : erases candidate event = true) : candidate.op.isErase = true := by
  simp only [erases, Bool.and_eq_true] at masks
  have active := masks.2
  cases operation : candidate.op <;>
    simp [operation, Operation.erasesAt, Operation.isErase] at active ⊢

omit [DecidableEq Key] [Ord Key] in
private theorem any_keeps {history : List (Event Key Value)}
    {keep test : Event Key Value → Bool}
    (preserved : ∀ event, test event = true → keep event = true) :
    (history.filter keep).any test = history.any test := by
  rw [List.any_filter]
  congr 1
  funext event
  cases hit : test event with
  | false => simp
  | true => simp [preserved event hit]

omit [Ord Key] in
theorem clip_keeps_admitted_events (history : List (Event Key Value)) (basis : Basis)
    (eraser : Event Key Value) (member : eraser ∈ history)
    (included : atAdmission basis eraser = true) :
    liveAdmitted (history.filter (keepMarker eraser)) basis = liveAdmitted history basis := by
  have admitted : eraser ∈ history.filter (atAdmission basis) :=
    List.mem_filter.mpr ⟨member, included⟩
  have prefixOrder : (history.filter (keepMarker eraser)).filter (atAdmission basis) =
      (history.filter (atAdmission basis)).filter (keepMarker eraser) := by
    simp only [List.filter_filter, Bool.and_comm (atAdmission basis _) _]
  unfold liveAdmitted
  rw [prefixOrder, List.filter_filter]
  congr 1
  funext event
  have sameErases :
      ((history.filter (atAdmission basis)).filter (keepMarker eraser)).any (erases · event) =
        (history.filter (atAdmission basis)).any (erases · event) :=
    any_keeps (fun _ masks => by simp [keepMarker, only_marker_erases masks])
  cases keep : keepMarker eraser event with
  | true => simp only [liveIn, sameErases, Bool.and_true]
  | false =>
    have masks : erases eraser event = true := by
      simpa [keepMarker] using (Bool.or_eq_false_iff.mp keep).2
    have erased : (history.filter (atAdmission basis)).any (erases · event) = true :=
      List.any_eq_true.mpr ⟨eraser, admitted, masks⟩
    simp only [liveIn, erased, Bool.not_true, Bool.and_false]

theorem successor_exact (history : List (Event Key Value)) (basis : Basis)
    (eraser : Event Key Value) (window : Window)
    (member : eraser ∈ history) (included : atAdmission basis eraser = true) :
    answer (history.filter (keepMarker eraser)) basis window =
      answer history basis window := by
  simp [answer, capturedAnswer, admittedRows, clip_keeps_admitted_events history basis eraser member included]

theorem fresh_noninterference (left right : List (Event Key Value)) (basis : Basis)
    (eraser : Event Key Value) (window : Window)
    (leftMember : eraser ∈ left) (rightMember : eraser ∈ right)
    (included : atAdmission basis eraser = true)
    (sameRemaining : left.filter (keepMarker eraser) = right.filter (keepMarker eraser)) :
    answer left basis window = answer right basis window := by
  calc
    answer left basis window = answer (left.filter (keepMarker eraser)) basis window :=
      (successor_exact left basis eraser window leftMember included).symm
    _ = answer (right.filter (keepMarker eraser)) basis window := by rw [sameRemaining]
    _ = answer right basis window :=
      successor_exact right basis eraser window rightMember included

theorem unaffected_entity_exact (history : List (Event Key Value)) (basis : Basis)
    (eraser : Event Key Value) (iid : Key) (independent : iid ≠ eraser.iid)
    (window : Window) :
    answer ((history.filter (keepMarker eraser)).filter (·.iid == iid)) basis window =
      answer (history.filter (·.iid == iid)) basis window := by
  congr 1
  rw [List.filter_filter]
  apply List.filter_congr
  intro event member
  cases selected : event.iid == iid with
  | false => simp
  | true =>
    have different : eraser.iid ≠ event.iid := by
      intro same
      exact independent ((beq_iff_eq.mp selected).symm.trans same.symm)
    simp [keepMarker, erases, different]

/-- Compaction keeps the original marker and coordinates. A marker outside
admission supplies no authority to remove the preceding history. -/
theorem compacted_positioned_fold [Std.TransOrd Key] [Std.LawfulEqOrd Key]
    (stream : List (Positioned Key Value)) (basis : Basis) (window : Window)
    (marker : Positioned Key Value) (member : marker ∈ stream)
    (included : atAdmission basis marker.event = true)
    (ordered : stream.Pairwise Positioned.before) :
    fold ((stream.map Positioned.event).filter (keepMarker marker.event)) basis window =
      fold (stream.map Positioned.event) basis window := by
  have full := (positioned_stream_order stream).mpr ordered
  rw [fold_eq_rows basis window (List.Pairwise.filter _ full), fold_eq_rows basis window full]
  exact successor_exact _ basis marker.event window (List.mem_map_of_mem member) included

open RTDB.Reclaim in
theorem held_view_exact_before_deadline (history held : List (Event Key Value))
    (basis : Basis) (window : Window)
    (cut applied eraseAt : Nat) (touches inherited : Bool) {due : Bool}
    {ledger : State} {id : RootId} {root : Root} {needs : RTDB.Core.KeyName → Prop}
    (valid : ledger.inv) (live : ledger.live id root)
    (covered : ∀ key, needs key → Reach ledger.edges (ledger.expand root.target) (.key key))
    (captured : basis.seen = basis.cut)
    (complete : held.filter (inCut basis) = history.filter (inCut basis))
    (beforeDeadline : due = false) :
    (∀ key, needs key → ¬ ledger.closed (.key key)) ∧
      (if Views.withheld cut applied eraseAt touches due inherited then
        .error .erasedSinceBasis else answer held basis window) =
        .ok ((rows history basis).filterMap (project window)) := by
  have sameRows : rows held basis = rows history basis := by
    simp only [rows, liveEvents, complete]
  have clearGate : Views.withheld cut applied eraseAt touches due inherited = false := by
    simp [Views.withheld, beforeDeadline]
  exact ⟨fun key needed => Reclamation.recovery_root_keeps_its_keys valid live (covered key needed),
    by simp [clearGate, fresh_never_refuses (events := held) captured, sameRows]⟩

end RTDB.Erase.Temporal
