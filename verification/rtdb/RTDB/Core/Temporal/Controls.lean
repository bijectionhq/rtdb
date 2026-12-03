import RTDB.Core.Temporal.Fold

namespace RTDB.Core.Temporal.Controls

private def readsThroughCut := Basis.mk 10 20 11

private def ignoresLaterErase (basis : Basis) (time : Int) (erase : Bool) : Admission :=
  if basis.cut < time then .skip else admit basis time erase false

theorem ignoring_later_erase_changes_the_outcome :
    ignoresLaterErase readsThroughCut 20 true = .skip ∧
      admit readsThroughCut 20 true false = .refuse := by
  decide

theorem applying_the_cap_to_erase_resurrects_predecessors :
    admit { readsThroughCut with cap := 10 } 10 true false = .apply ∧
      admit { readsThroughCut with cap := 10 } 10 false false = .skip := by
  decide

theorem timestamp_only_cannot_order_a_batch :
    let first : Event Nat Unit := ⟨1, ⟨10, 0⟩, .erase⟩
    let next : Event Nat Unit := ⟨1, ⟨10, 1⟩, .erase⟩
    first.time = next.time ∧ orderedAfter first next = true ∧ orderedAfter next first = false := by
  decide

theorem a_later_put_overrides_only_its_span_after_a_same_batch_delete :
    let history : List (Event Nat Nat) := [
      ⟨0, ⟨1, 0⟩, .put 20 ⟨0, 10⟩⟩,
      ⟨0, ⟨2, 0⟩, .delete ⟨3, 7⟩⟩,
      ⟨0, ⟨2, 1⟩, .put 35 ⟨5, 8⟩⟩]
    let basis : Basis := ⟨2, 2, 3⟩
    [(1, 6), (2, 2), (2, 3), (2, 5), (2, 7), (2, 8), (2, 10)].map
        (fun (system, valid) => visibleValue history basis 0 system valid) =
      [some 20, some 20, none, some 35, some 35, some 20, none] := by
  simp [visibleValue, winner, liveEvents, inCut, liveIn, gated, erases, Event.earlier,
    Event.covers, Event.time, Event.ordinal, newestFirst, Operation.valid, Operation.isErase,
    Operation.erasesAt, RTDB.Core.Span.mem, List.mergeSort]

theorem adjacent_spans_at_one_system_end_form_one_row :
    Segments.coalesce [(⟨0, 5⟩, 2), (⟨5, 10⟩, 2)] = [(⟨0, 10⟩, 2)] := by
  rfl

private def writeAt (time : Int) (value : Nat) : Event Nat Nat :=
  ⟨1, ⟨time, 0⟩, .put value ⟨0, 10⟩⟩

theorem out_of_order_writes_cannot_emit_an_answer :
    foldFrom ⟨2, 2, 3⟩ (fun _ => true) none [writeAt 1 10, writeAt 2 20, writeAt 0 30] =
      .error .unsorted := by
  rfl

theorem unordered_events_can_emit_twice :
    let versions : List (Int × Nat) := [(1, 10), (2, 20), (0, 30)]
    let unchecked := versions.zip (RTDB.Core.tMax :: versions.map Prod.fst)
    unchecked.filterMap (fun ((time, value), upper) =>
      if time ≤ 1 ∧ 1 < upper then some value else none) = [10, 30] := by
  decide

theorem taking_the_smaller_position_does_not_cover_both_requests :
    LegacyBasis.coversPositions (LegacyBasis.mergePositions [1] [2]) [2] ∧
      ¬ LegacyBasis.coversPositions (List.zipWith min [1] [2]) [2] := by
  simp [LegacyBasis.mergePositions, LegacyBasis.coversPositions]
  decide

theorem a_timestamp_inside_the_first_second_is_present :
    LegacyBasis.decodeTime (LegacyBasis.encodeTime (some ⟨0, 1⟩)) = some ⟨0, 1⟩ ∧
      LegacyBasis.decodeTime (LegacyBasis.encodeTime (some LegacyBasis.epoch)) = none := by
  decide

theorem equal_offsets_do_not_certify_another_incarnation (current foreign : RTDB.Core.Incarnation)
    (distinct : foreign ≠ current) (through : Nat) :
    ¬ Covers ⟨foreign, through⟩ ⟨current, through⟩ :=
  foreign_incarnation_refused distinct

theorem a_single_installation_allows_inverted_reads (incarnation : RTDB.Core.Incarnation) :
    let first : RTDB.Core.Cut := ⟨incarnation, 1⟩
    let unsampled : RTDB.Core.Cut := ⟨incarnation, 0⟩
    Covers first first ∧ Covers unsampled unsampled ∧ ¬ Covers unsampled first := by
  simp [Covers]

end RTDB.Core.Temporal.Controls
