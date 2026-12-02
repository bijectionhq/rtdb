import RTDB.Core.History
import RTDB.Repr.PointTrace

namespace RTDB.Repr.HistoryTime

open RTDB.Core (Batch Entry batches tMin)

private def latest (history : List (Batch V)) : Int :=
  history.foldr (fun batch time => max batch.t_c time) (tMin - 1)

def through (history : List (Entry V)) (cut : Nat) : Int :=
  latest (batches (history.take cut))

def AtBatch (history : List (Entry V)) (position : Nat) (batch : Batch V) : Prop :=
  0 < position ∧ history[position - 1]? = some (.batch batch)

def CarriesCommitTimes (history : List (Entry V)) (pieces : List (Piece Image)) : Prop :=
  ∀ piece ∈ pieces, ∃ batch, AtBatch history piece.event.pos batch ∧ piece.event.prec.system = batch.t_c

private theorem batches_append (earlier later : List (Entry V)) :
    batches (earlier ++ later) = batches earlier ++ batches later := List.filterMap_append ..

private theorem belongs_if_entry {entries : List (Entry V)} {batch : Batch V}
    (member : Entry.batch batch ∈ entries) : batch ∈ batches entries :=
  List.mem_filterMap.mpr ⟨.batch batch, member, rfl⟩

private theorem latest_covers_member {history : List (Batch V)} {batch : Batch V}
    (member : batch ∈ history) : batch.t_c ≤ latest history := by
  induction history with
  | nil => simp at member
  | cons first tail earlier =>
    change batch.t_c ≤ max first.t_c (latest tail)
    rcases List.mem_cons.mp member with rfl | inTail
    · exact Int.le_max_left ..
    · exact Int.le_trans (earlier inTail) (Int.le_max_right ..)

private theorem latest_is_earlier {history : List (Batch V)} {time : Int}
    (aboveGenesis : tMin - 1 < time) (after : ∀ batch ∈ history, batch.t_c < time) :
    latest history < time := by
  induction history with
  | nil => exact aboveGenesis
  | cons first tail earlier =>
    change max first.t_c (latest tail) < time
    exact Int.max_lt.mpr ⟨after first (by simp),
      earlier (fun batch member => after batch (List.mem_cons_of_mem _ member))⟩

theorem batch_time_at_or_before_cut_iff (history : List (Entry V)) (cut position : Nat) (batch : Batch V)
    (valid : RTDB.Core.WF history) (atBatch : AtBatch history position batch) :
    batch.t_c ≤ through history cut ↔ position ≤ cut := by
  obtain ⟨positive, lookup⟩ := atBatch
  have inHistory := belongs_if_entry (List.mem_of_getElem? lookup)
  have defined : tMin ≤ batch.t_c := (valid.2 batch inHistory).1.1
  have genesis : tMin - 1 < batch.t_c := Int.lt_of_lt_of_le (by omega) defined
  constructor
  · intro included
    apply Nat.le_of_not_gt
    intro future
    have indexed : (history.drop cut)[position - 1 - cut]? = some (.batch batch) := by
      rw [List.getElem?_drop, show cut + (position - 1 - cut) = position - 1 by omega, lookup]
    have inSuffix := belongs_if_entry (List.mem_of_getElem? indexed)
    have sorted := valid.1
    rw [← List.take_append_drop cut history, batches_append, List.pairwise_append] at sorted
    have before : through history cut < batch.t_c := latest_is_earlier genesis
      (fun earlier member => sorted.2.2 earlier member batch inSuffix)
    exact Int.not_lt.mpr included before
  · intro included
    have index : position - 1 < cut := by omega
    have indexed : (history.take cut)[position - 1]? = some (.batch batch) := by
      rw [List.getElem?_take_of_lt index, lookup]
    exact latest_covers_member (belongs_if_entry (List.mem_of_getElem? indexed))

theorem denotation_coordinates_align_with_history (history : List (Entry V)) (pieces : List (Piece Image))
    (valid : RTDB.Core.WF history) (carried : CarriesCommitTimes history pieces) :
    Refinement.Aligned pieces (through history) := by
  intro piece member cut
  obtain ⟨batch, atBatch, time⟩ := carried piece member
  rw [time]
  exact batch_time_at_or_before_cut_iff history cut piece.event.pos batch valid atBatch

theorem appended_pieces_are_strictly_after_the_floor (history : List (Entry V))
    (pieces : List (Piece Image)) (cut : Nat) (valid : RTDB.Core.WF history)
    (carried : CarriesCommitTimes history pieces) (appended : ∀ piece ∈ pieces, cut < piece.event.pos) :
    (PointTrace.Floor.mk cut (through history cut)).precedes pieces := by
  intro piece member
  have position := appended piece member
  have time := denotation_coordinates_align_with_history history pieces valid carried piece member cut
  refine ⟨position, ?_⟩
  exact Int.lt_of_not_ge (fun older => Nat.not_lt_of_ge (time.mp older) position)

theorem marker_time_respects_the_floor (history : List (Entry V)) (pieces : List (Piece Image))
    (cut : Nat) (valid : RTDB.Core.WF history) (carried : CarriesCommitTimes history pieces)
    (marker : Event Image) (present : (den pieces).erases marker) (older : marker.pos ≤ cut) :
    marker.prec.system ≤ through history cut := by
  obtain ⟨_, piece, member, rfl⟩ := present
  exact (denotation_coordinates_align_with_history history pieces valid carried piece member cut).mpr older

theorem earlier_precedence_has_no_later_position (history : List (Entry V))
    (outside inside : List (Piece Image)) (valid : RTDB.Core.WF history)
    (outsideTimed : CarriesCommitTimes history outside) (insideTimed : CarriesCommitTimes history inside)
    (point : Int) (event marker : Event Image) (written : (den outside).writes point event)
    (erased : (den inside).erases marker) (earlier : event.prec.before marker.prec) : event.pos ≤ marker.pos := by
  have timeOrder : event.prec.system ≤ marker.prec.system := by
    unfold Prec.before at earlier
    omega
  obtain ⟨_, piece, member, rfl, _⟩ := written
  have atCut := marker_time_respects_the_floor history inside marker.pos valid insideTimed marker erased (Nat.le_refl _)
  exact (denotation_coordinates_align_with_history history outside valid outsideTimed piece member marker.pos).mp
    (Int.le_trans timeOrder atCut)

theorem masked_clipping_preserves_commit_times (history : List (Entry V))
    (floor : PointTrace.Floor) (input : List (Piece Image)) (markers : List (Event Image))
    (carried : CarriesCommitTimes history input) :
    CarriesCommitTimes history (PointTrace.clipStream floor [] (maskBeforeAll markers input)) := by
  intro fragment present
  obtain ⟨original, membership, event, _⟩ := PointTrace.clip_stream_sources floor [] _ fragment present
  have kept : original ∈ maskBeforeAll markers input := by simpa using membership
  rw [← event]
  exact carried original ((mask_membership markers input original).mp kept).1

#print axioms batch_time_at_or_before_cut_iff
#print axioms denotation_coordinates_align_with_history
#print axioms appended_pieces_are_strictly_after_the_floor
#print axioms marker_time_respects_the_floor
#print axioms earlier_precedence_has_no_later_position
#print axioms masked_clipping_preserves_commit_times

end RTDB.Repr.HistoryTime
