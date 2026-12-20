import RTDB.Repr.Catalog.Bounded

namespace RTDB.Repr.Catalog.Bounded

private def servingView (state : TableCat) : List File × Pos × Pos × Option Pos :=
  (state.live, state.flushed, state.floor, state.retired)

theorem applied_views_agree (bounded : State) (reference : TableCat) (position : Pos) (pub : Publication)
    (same : servingView bounded.view = servingView reference)
    (boundedAccepts : decideB bounded position pub = .applied)
    (referenceAccepts : Catalog.decide reference position pub = .applied) :
    servingView (Bounded.step bounded position (.publication pub)).1.view =
      servingView (Catalog.publish reference position pub).1 := by
  have live := congrArg Prod.fst same
  have flushed := congrArg (fun result => result.2.1) same
  have floor := congrArg (fun result => result.2.2.1) same
  have retired := congrArg (fun result => result.2.2.2) same
  simp only [servingView, State.view] at live flushed floor retired
  simp [Bounded.step, boundedAccepts, Catalog.publish, referenceAccepts, servingView, State.view,
    applyPublication, live, flushed, floor, retired]

private def flush : Publication where
  base := 0
  inputs := []
  tail := some ⟨0, 2⟩
  outputs := []
  dropMarkersBelow := none
  absorbsErase := none

theorem empty_output_retry_refuses_without_change :
    let bounded := (Bounded.step {} 3 (.publication flush)).1
    let reference := (Catalog.publish {} 3 flush).1
    decideB bounded 4 flush = .refused .tailMismatch ∧
      (Bounded.step bounded 4 (.publication flush)).1 = bounded ∧
      Catalog.decide reference 4 flush = .alreadyApplied := by decide

theorem retry_names_do_not_bind_a_distinct_descriptor :
    let original : File := ⟨1, 10, 20, 1, 2, true⟩
    let applied := { flush with outputs := [original] }
    let changed := { flush with outputs := [{ original with descriptor := 30 }] }
    let bounded := (Bounded.step {} 3 (.publication applied)).1
    let reference := (Catalog.publish {} 3 applied).1
    decideB bounded 4 changed = .alreadyApplied ∧
      (Bounded.step bounded 4 (.publication changed)).1 = bounded ∧
      Catalog.decide reference 4 changed = .refused (.outputNotFresh 1) := by decide

/-- A successful removal frames serving, but a prior positive retry
survives exactly when neither side loses a lifetime. This concerns the
bounded name decision only, without attributing the original descriptor. -/
theorem retry_after_removal (state next : State) (atPos : Pos) (names : List Name)
    (pub : Publication) (seen : retry state pub = true)
    (removed : step state atPos (.removed names) = (next, .applied)) :
    servingView next.view = servingView state.view ∧
      (retry next pub = true ↔
        (∀ file ∈ pub.outputs, file.name ∉ names) ∧ (∀ name ∈ pub.inputs, name ∉ names)) := by
  rw [step] at removed
  split at removed
  next =>
    cases removed
    refine ⟨rfl, ?_⟩
    simp only [retry, Bool.and_eq_true, List.all_eq_true, State.view, TableCat.bornNames,
      List.contains_iff_mem, List.mem_map, List.any_eq_true, beq_iff_eq,
      List.mem_filter, Bool.not_eq_true', Bool.eq_false_iff, ne_eq] at seen ⊢
    obtain ⟨⟨nonempty, outputs⟩, inputs⟩ := seen
    constructor
    · rintro ⟨⟨_, out⟩, ins⟩
      constructor
      · intro file h
        obtain ⟨life, ⟨_, kept⟩, same⟩ := out file h
        rw [← same]
        exact kept
      · intro name h
        obtain ⟨life, ⟨_, kept⟩, same, _⟩ := ins name h
        rw [← same]
        exact kept
    · rintro ⟨out, ins⟩
      refine ⟨⟨nonempty, ?_⟩, ?_⟩
      · intro file h
        obtain ⟨life, mem, same⟩ := outputs file h
        exact ⟨life, ⟨mem, by rw [same]; exact out file h⟩, same⟩
      · intro name h
        obtain ⟨life, mem, same, closed⟩ := inputs name h
        exact ⟨life, ⟨mem, by rw [same]; exact ins name h⟩, same, closed⟩
  next => cases removed

theorem two_replacements_same_live_different_retry :
    let file := fun name => (⟨name, name, name, 1, 2, true⟩ : File)
    let initial := { flush with outputs := [file 1] }
    let first := { flush with base := 3, inputs := [1], tail := none, outputs := [file 2] }
    let second := { first with base := 4, inputs := [2], outputs := [file 3] }
    let a := (step {} 3 (.publication initial)).1
    let b := (step a 4 (.publication first)).1
    let c := (step b 5 (.publication second)).1
    let d := (step c 6 (.removed [1])).1
    c.live = [file 3] ∧ servingView c.view = servingView d.view ∧
      step c 7 (.publication first) = (c, .alreadyApplied) ∧
      step d 7 (.publication first) = (d, .refused (.inputNotLive 1)) := by decide

theorem removed_names_require_writer_freshness :
    let original : File := ⟨1, 10, 20, 1, 2, true⟩
    let replacement : File := ⟨2, 11, 21, 1, 2, true⟩
    let first := { flush with outputs := [original] }
    let compact := { flush with base := 3, inputs := [1], tail := none, outputs := [replacement] }
    let afterFirst := (Bounded.step {} 3 (.publication first)).1
    let afterCompact := (Bounded.step afterFirst 4 (.publication compact)).1
    let bounded := (Bounded.step afterCompact 5 (.removed [1])).1
    let referenceFirst := (Catalog.publish {} 3 first).1
    let reference := (Catalog.publish referenceFirst 4 compact).1
    let reuse := { flush with base := 6, tail := some ⟨2, 6⟩, outputs := [original] }
    decideB bounded 7 reuse = .applied ∧
      Catalog.decide reference 7 reuse = .refused (.outputNotFresh 1) := by decide

theorem invalid_witness_payloads_can_differ :
    let old : TableCat := { erased := [10, 8] }
    let bounded : State := { lastErase := some 10 }
    let publication := { flush with base := 7, tail := some ⟨0, 10⟩, absorbsErase := some 9 }
    decideB bounded 11 publication = .refused (.erasedSincePlan 10) ∧
      Catalog.decide old 11 publication = .refused (.invalidErasureWitness 9) := by decide

theorem a_stale_live_entry_does_not_override_its_closed_life :
    let file : File := ⟨1, 10, 20, 1, 2, true⟩
    let state : State := { live := [file], life := [⟨file, 3, some 7⟩] }
    let planned := { flush with base := 6, inputs := [1], tail := none }
    decideB state 7 planned = .refused (.inputNotLive 1) ∧
      decideB state 8 planned = .refused (.inputNotLive 1) := by decide

theorem a_floor_record_cannot_retire_a_future_cut :
    let state : State := { floor := 3 }
    step state 5 (.noteFloor 6) = (state, .refused (.floorBeyondCut 6 5)) ∧
      (step (step state 5 (.noteFloor 5)).1 6 (.noteFloor 4)).1.floor = 5 := by decide

theorem a_late_plan_still_needs_the_current_erase_mask :
    let file : File := ⟨1, 10, 20, 1, 2, true⟩
    let state : State := { live := [file], life := [⟨file, 3, none⟩], lastErase := some 5 }
    let planned := { flush with base := 6, inputs := [1], tail := none }
    step state 7 (.publication planned) = (state, .refused (.taintedInput 1 5)) ∧
      decideB state 7 { planned with absorbsErase := some 4 } = .refused (.taintedInput 1 5) ∧
      decideB state 7 { planned with absorbsErase := some 5 } = .applied := by decide

#print axioms applied_views_agree
#print axioms empty_output_retry_refuses_without_change
#print axioms retry_names_do_not_bind_a_distinct_descriptor
#print axioms retry_after_removal
#print axioms two_replacements_same_live_different_retry
#print axioms removed_names_require_writer_freshness
#print axioms invalid_witness_payloads_can_differ
#print axioms a_stale_live_entry_does_not_override_its_closed_life
#print axioms a_floor_record_cannot_retire_a_future_cut
#print axioms a_late_plan_still_needs_the_current_erase_mask

end RTDB.Repr.Catalog.Bounded
