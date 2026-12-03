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
theorem clip_keeps_live_events (history : List (Event Key Value)) (basis : Basis)
    (eraser : Event Key Value) (member : eraser ∈ history)
    (included : inCut basis eraser = true) :
    liveEvents (history.filter (keepMarker eraser)) basis = liveEvents history basis := by
  have admitted : eraser ∈ history.filter (inCut basis) :=
    List.mem_filter.mpr ⟨member, included⟩
  have prefixOrder : (history.filter (keepMarker eraser)).filter (inCut basis) =
      (history.filter (inCut basis)).filter (keepMarker eraser) := by
    simp only [List.filter_filter, Bool.and_comm (inCut basis _) _]
  unfold liveEvents
  rw [prefixOrder, List.filter_filter]
  congr 1
  funext event
  have sameErases :
      ((history.filter (inCut basis)).filter (keepMarker eraser)).any (erases · event) =
        (history.filter (inCut basis)).any (erases · event) :=
    any_keeps (fun _ masks => by simp [keepMarker, only_marker_erases masks])
  cases keep : keepMarker eraser event with
  | true => simp only [liveIn, sameErases, Bool.and_true]
  | false =>
    have masks : erases eraser event = true := by
      simpa [keepMarker] using (Bool.or_eq_false_iff.mp keep).2
    have erased : (history.filter (inCut basis)).any (erases · event) = true :=
      List.any_eq_true.mpr ⟨eraser, admitted, masks⟩
    simp only [liveIn, erased, Bool.not_true, Bool.and_false]

omit [Ord Key] in
theorem clip_keeps_refusals (history : List (Event Key Value)) (basis : Basis)
    (eraser : Event Key Value) (meets : Key → Bool) :
    (history.filter (keepMarker eraser)).any (erasureTouches basis meets) =
      history.any (erasureTouches basis meets) :=
  any_keeps fun event touches => by
    obtain ⟨marker, _, _, _⟩ := erasureTouches_iff.mp touches
    simp [keepMarker, marker]

theorem successor_exact (history : List (Event Key Value)) (basis : Basis)
    (eraser : Event Key Value) (meets : Key → Bool) (window : Window)
    (member : eraser ∈ history) (included : inCut basis eraser = true) :
    answer (history.filter (keepMarker eraser)) basis meets window =
      answer history basis meets window := by
  have sameRows : rows (history.filter (keepMarker eraser)) basis = rows history basis := by
    unfold rows
    rw [clip_keeps_live_events history basis eraser member included]
  unfold answer
  rw [clip_keeps_refusals, sameRows]

theorem fresh_noninterference (left right : List (Event Key Value)) (basis : Basis)
    (eraser : Event Key Value) (meets : Key → Bool) (window : Window)
    (leftMember : eraser ∈ left) (rightMember : eraser ∈ right)
    (included : inCut basis eraser = true)
    (sameRemaining : left.filter (keepMarker eraser) = right.filter (keepMarker eraser)) :
    answer left basis meets window = answer right basis meets window := by
  calc
    answer left basis meets window = answer (left.filter (keepMarker eraser)) basis meets window :=
      (successor_exact left basis eraser meets window leftMember included).symm
    _ = answer (right.filter (keepMarker eraser)) basis meets window := by rw [sameRemaining]
    _ = answer right basis meets window :=
      successor_exact right basis eraser meets window rightMember included

theorem clipped_old_view_refuses (history : List (Event Key Value)) (basis : Basis)
    (eraser : Event Key Value) (meets : Key → Bool) (window : Window)
    (member : eraser ∈ history) (touches : erasureTouches basis meets eraser = true) :
    answer (history.filter (keepMarker eraser)) basis meets window = .error .erasedUnderView := by
  have matchInHistory := List.any_eq_true.mpr ⟨eraser, member, touches⟩
  unfold answer
  rw [clip_keeps_refusals, matchInHistory]
  rfl

theorem unaffected_entity_exact (history : List (Event Key Value)) (basis : Basis)
    (eraser : Event Key Value) (iid : Key) (independent : iid ≠ eraser.iid)
    (meets : Key → Bool) (window : Window) :
    answer ((history.filter (keepMarker eraser)).filter (·.iid == iid)) basis meets window =
      answer (history.filter (·.iid == iid)) basis meets window := by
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

open RTDB.Reclaim in
theorem held_view_exact_before_deadline (history held : List (Event Key Value))
    (basis : Basis) (meets : Key → Bool) (window : Window)
    (cut applied eraseAt : Nat) (touches inherited : Bool) {wall deadline : Int}
    {ledger : State} {id : RootId} {root : Root} {needs : RTDB.Core.KeyName → Prop}
    (valid : ledger.inv) (live : ledger.live id root)
    (covered : ∀ key, needs key → Reach ledger.edges (ledger.expand root.target) (.key key))
    (captured : basis.seen = basis.cut)
    (complete : held.filter (inCut basis) = history.filter (inCut basis))
    (before : wall < deadline) :
    (∀ key, needs key → ¬ ledger.closed (.key key)) ∧
      (if Views.withheld cut applied eraseAt touches (decide (deadline ≤ wall)) inherited then
        .error .erasedUnderView else answer held basis meets window) =
        .ok ((rows history basis).filterMap (project window)) := by
  have sameRows : rows held basis = rows history basis := by
    simp only [rows, liveEvents, complete]
  have clearGate :
      Views.withheld cut applied eraseAt touches (decide (deadline ≤ wall)) inherited = false := by
    simp [Views.withheld, Int.not_le.mpr before]
  exact ⟨fun key needed => Reclamation.recovery_root_keeps_its_keys valid live (covered key needed),
    by simp [clearGate, fresh_never_refuses (events := held) captured, sameRows]⟩

end RTDB.Erase.Temporal
