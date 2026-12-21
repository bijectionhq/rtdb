import RTDB.Repr.Catalog
import RTDB.Repr.HistoryTime

namespace RTDB.Repr.Catalog

open PointTrace

def represented (contents : File → List (Piece Image)) (catalog : TableCat)
    (tail : List (Piece Image)) : Den Image :=
  den (catalog.live.flatMap contents ++ tail)

def Life.fileAt (entry : Life) (cut : Pos) : Option File :=
  if entry.admitted ≤ cut && entry.removed.all (fun bound => cut < bound)
  then some entry.file else none

def filesAt (catalog : TableCat) (cut : Pos) : List File :=
  catalog.life.filterMap fun entry => entry.fileAt cut

theorem retirement_keeps_the_files_of_every_earlier_cut (catalog : TableCat) (position cut : Pos)
    (before : cut < position) : filesAt (retire catalog position) cut = filesAt catalog cut := by
  have preserved : ∀ entry : Life, (
      (if entry.removed.isNone then { entry with removed := some position } else entry) : Life).fileAt cut =
        entry.fileAt cut := by
    intro entry
    cases removed : entry.removed <;> simp [Life.fileAt, removed, before]
  unfold filesAt retire
  split
  · rfl
  · simp only [List.filterMap_map, Function.comp_def, preserved]

def absorbedBy (tail : Option Tail) (piece : Piece Image) : Bool :=
  tail.any (fun span => span.lower < piece.event.pos && piece.event.pos ≤ span.upper)

def inputs (contents : File → List (Piece Image)) (catalog : TableCat) (publication : Publication)
    (tail : List (Piece Image)) : List (Piece Image) :=
  (catalog.live.filter fun file => publication.inputs.contains file.name).flatMap contents ++
    tail.filter (absorbedBy publication.tail)

def remainingPieces (contents : File → List (Piece Image)) (catalog : TableCat) (publication : Publication)
    (tail : List (Piece Image)) : List (Piece Image) :=
  (catalog.live.filter fun file => !publication.inputs.contains file.name).flatMap contents ++
    tail.filter (fun piece => !absorbedBy publication.tail piece)

def remaining (contents : File → List (Piece Image)) (catalog : TableCat) (publication : Publication)
    (tail : List (Piece Image)) : Den Image :=
  den (remainingPieces contents catalog publication tail)

theorem represented_partitions_into_inputs_and_remaining (contents : File → List (Piece Image))
    (catalog : TableCat) (publication : Publication) (tail : List (Piece Image)) :
    represented contents catalog tail =
      (remaining contents catalog publication tail).join (den (inputs contents catalog publication tail)) := by
  have files := List.Perm.flatMap_right contents
    (List.filter_append_perm (fun file : File => !publication.inputs.contains file.name) catalog.live)
  have memory := List.filter_append_perm (fun piece => !absorbedBy publication.tail piece) tail
  have filesDen := den_perm files
  have memoryDen := den_perm memory
  simp only [List.flatMap_append, Bool.not_not, den_add] at filesDen memoryDen
  simp only [represented, remaining, remainingPieces, inputs, den_add, ← filesDen, ← memoryDen]
  rw [Den.join_assoc, Den.join_assoc, ← Den.join_assoc _ _ (den (List.filter _ tail)),
    Den.join_comm (den ((List.filter _ catalog.live).flatMap contents)) (den (List.filter _ tail)),
    Den.join_assoc]

theorem applied_represents_the_output_plus_the_remaining_input
    (contents : File → List (Piece Image)) (catalog next : TableCat) (publication : Publication)
    (tail : List (Piece Image)) (position : Pos)
    (applied : publish catalog position publication = (next, .applied)) :
    represented contents next (tail.filter (fun piece => !absorbedBy publication.tail piece)) =
      (remaining contents catalog publication tail).join (den (publication.outputs.flatMap contents)) := by
  have decision := publish_fn_sound catalog position publication
  rw [applied] at decision
  have state := publish_spec catalog position publication
  rw [applied, ← decision, ite_eq_left rfl] at state
  change next = applyPublication catalog position publication at state
  rw [state]
  simp only [represented, applyPublication, remaining, remainingPieces, List.flatMap_append,
    den_add, Den.join_assoc]
  rw [Den.join_comm (den (publication.outputs.flatMap contents))]

/-- A whole-row merge can retain the original valid span even when only a fragment
survives clipping. Compare event identity and coverage before considering a query. -/
def CoversPieces (outer inner : List (Piece Image)) : Prop :=
  ∀ piece ∈ inner, ∃ source ∈ outer, source.event = piece.event ∧ source.span.encloses piece.span

theorem CoversPieces.absorb {outer inner : List (Piece Image)} (covers : CoversPieces outer inner) :
    (den outer).join (den inner) = den outer := by
  unfold Den.join den
  congr
  · funext event
    apply propext
    refine ⟨fun present => present.elim id ?_, Or.inl⟩
    rintro ⟨marker, piece, member, rfl⟩
    obtain ⟨source, kept, same, _⟩ := covers piece member
    exact ⟨marker, source, kept, same⟩
  · funext valid event
    apply propext
    refine ⟨fun present => present.elim id ?_, Or.inl⟩
    rintro ⟨write, piece, member, rfl, inside⟩
    obtain ⟨source, kept, same, bounds⟩ := covers piece member
    exact ⟨write, source, kept, same, Int.le_trans bounds.1 inside.1, Int.lt_of_lt_of_le inside.2 bounds.2⟩

theorem packed_clipping_covers (floor : Floor) (markers : List (Event Image))
    (input output : List (Piece Image))
    (packed : output.Perm (clipStream floor [] (maskBeforeAll markers input))) :
    CoversPieces output (clipStream floor [] (maskBeforeAll markers input)) ∧ CoversPieces input output := by
  constructor
  · intro piece present
    exact ⟨piece, packed.mem_iff.mpr present, rfl, Int.le_refl _, Int.le_refl _⟩
  · intro piece present
    obtain ⟨source, member, event, span⟩ :=
      clip_stream_sources floor [] (maskBeforeAll markers input) piece (packed.mem_iff.mp present)
    have kept : source ∈ maskBeforeAll markers input := by simpa using member
    exact ⟨source, ((mask_membership markers input source).mp kept).1, event, span⟩

theorem applied_merge_preserves_admitted_points
    (contents : File → List (Piece Image)) (catalog next : TableCat) (publication : Publication)
    (tail : List (Piece Image)) (position head : Pos) (floor : Floor)
    (markers : List (Event Image)) (planned : publication.base ≤ head)
    (known : ∀ erase ∈ markers, (represented contents catalog tail).erases erase ∧ erase.pos ≤ publication.base)
    (applied : publish catalog position publication = (next, .applied))
    (kept : CoversPieces (publication.outputs.flatMap contents)
      (clipStream floor [] (maskBeforeAll markers (inputs contents catalog publication tail))))
    (fromInput : CoversPieces (inputs contents catalog publication tail) (publication.outputs.flatMap contents)) :
    SameInContext floor head
      (represented contents next (tail.filter (fun piece => !absorbedBy publication.tail piece)))
      (represented contents catalog tail) := by
  have split := represented_partitions_into_inputs_and_remaining contents catalog publication tail
  rw [split] at known ⊢
  rw [applied_represents_the_output_plus_the_remaining_input contents catalog next publication tail position applied]
  have same := masked_clip_stream_preserves_admitted_points floor (remaining contents catalog publication tail)
    (inputs contents catalog publication tail) markers publication.base head planned known
  have enlarged := same.prepend (den (publication.outputs.flatMap contents))
  have swap (d : Den Image) :
      (den (publication.outputs.flatMap contents)).join ((remaining contents catalog publication tail).join d) =
      (remaining contents catalog publication tail).join ((den (publication.outputs.flatMap contents)).join d) := by
    rw [← Den.join_assoc, Den.join_comm (den (publication.outputs.flatMap contents))
      (remaining contents catalog publication tail), Den.join_assoc]
  simp only [swap] at enlarged
  rw [kept.absorb, Den.join_comm (den (publication.outputs.flatMap contents))
    (den (inputs contents catalog publication tail)), fromInput.absorb] at enlarged
  exact enlarged

theorem marker_publication_covers_every_earlier_piece
    (contents : File → List (Piece Image)) (catalog : TableCat) (publication : Publication)
    (tail : List (Piece Image)) (position bound : Pos)
    (applied : decide catalog position publication = .applied)
    (elides : publication.dropMarkersBelow = some bound)
    (summaryCovers : ∀ file ∈ catalog.live, ∀ piece ∈ contents file,
      piece.event.pos ≤ bound → file.mightCoverBelow bound = true)
    (unflushed : ∀ piece ∈ tail, catalog.flushed < piece.event.pos) :
    ∀ piece ∈ remainingPieces contents catalog publication tail, bound < piece.event.pos := by
  intro piece member
  simp only [remainingPieces, List.mem_append, List.mem_flatMap, List.mem_filter,
    Bool.not_eq_true'] at member
  rcases member with ⟨file, ⟨live, outside⟩, included⟩ | ⟨inTail, _⟩
  · apply Nat.lt_of_not_ge
    intro earlier
    have covered := summaryCovers file live piece included earlier
    have input := applied_marker_floor_covers_lower_files applied elides file live covered
    rw [List.contains_iff_mem.mpr input] at outside
    contradiction
  · exact Nat.lt_of_le_of_lt (applied_requires_marker_floor applied elides).2 (unflushed piece inTail)

def ElisionSound (contents : File → List (Piece Image)) (catalog : TableCat)
    (publication : Publication) (tail : List (Piece Image)) (floor : Floor)
    (markers : List (Event Image)) (bound : Pos) : Prop :=
  let outside := remainingPieces contents catalog publication tail
  let clipped := clipStream floor [] (maskBeforeAll markers (inputs contents catalog publication tail))
  MasksAlreadyAbsorbed (den clipped) bound ∧
  (∀ marker, (den clipped).erases marker → marker.pos ≤ bound → marker.prec.system ≤ floor.system) ∧
  (∀ valid event, (den outside).writes valid event →
    ∀ marker, (den clipped).erases marker → marker.pos ≤ bound →
      event.prec.before marker.prec → event.pos ≤ marker.pos) ∧
  den (publication.outputs.flatMap contents) = den (dropMarkers bound clipped)

theorem elision_sound_from_timed_history (history : List (RTDB.Core.Entry V))
    (contents : File → List (Piece Image)) (catalog : TableCat) (publication : Publication)
    (tail : List (Piece Image)) (markers : List (Event Image)) (bound floorCut : Pos)
    (valid : RTDB.Core.WF history) (bounded : bound ≤ floorCut)
    (outsideTimed : HistoryTime.CarriesCommitTimes history (remainingPieces contents catalog publication tail))
    (inputTimed : HistoryTime.CarriesCommitTimes history (inputs contents catalog publication tail))
    (includes : ∀ marker, (den (inputs contents catalog publication tail)).erases marker →
      marker.pos ≤ bound → marker ∈ markers) :
    let floor : Floor := ⟨floorCut, HistoryTime.through history floorCut⟩
    let clipped := clipStream floor [] (maskBeforeAll markers (inputs contents catalog publication tail))
    den (publication.outputs.flatMap contents) = den (dropMarkers bound clipped) →
    ElisionSound contents catalog publication tail floor markers bound := by
  intro floor clipped output
  have timed : HistoryTime.CarriesCommitTimes history clipped :=
    HistoryTime.masked_clipping_preserves_commit_times history floor _ markers inputTimed
  refine ⟨masked_clip_absorbs_elided_markers floor _ markers bound includes, ?_, ?_, output⟩
  · intro marker erased below
    exact HistoryTime.marker_time_respects_the_floor history clipped floorCut valid timed marker erased
      (Nat.le_trans below bounded)
  · intro validAt event written marker erased _ earlier
    exact HistoryTime.earlier_precedence_has_no_later_position history _ clipped valid outsideTimed timed
      validAt event marker written erased earlier

theorem applied_marker_merge_preserves_future_points
    (contents : File → List (Piece Image)) (catalog next : TableCat) (publication : Publication)
    (tail : List (Piece Image)) (position head bound : Pos) (floor : Floor)
    (markers : List (Event Image)) (planned : publication.base ≤ head)
    (floorAligned : catalog.floor ≤ floor.position)
    (known : ∀ erase ∈ markers, (represented contents catalog tail).erases erase ∧ erase.pos ≤ publication.base)
    (applied : publish catalog position publication = (next, .applied))
    (elides : publication.dropMarkersBelow = some bound)
    (summaryCovers : ∀ file ∈ catalog.live, ∀ piece ∈ contents file,
      piece.event.pos ≤ bound → file.mightCoverBelow bound = true)
    (unflushed : ∀ piece ∈ tail, catalog.flushed < piece.event.pos)
    (sound : ElisionSound contents catalog publication tail floor markers bound) :
    SameAfterFloor floor head (represented contents next (tail.filter (fun piece => !absorbedBy publication.tail piece)))
      (represented contents catalog tail) := by
  let outside := remainingPieces contents catalog publication tail
  let clipped := clipStream floor [] (maskBeforeAll markers (inputs contents catalog publication tail))
  rcases sound with ⟨absorbed, markerTime, ordered, output⟩
  intro context point future admitted
  have decision := publish_fn_sound catalog position publication
  rw [applied] at decision
  have complete := marker_publication_covers_every_earlier_piece contents catalog publication tail
    position bound decision.symm elides summaryCovers unflushed
  have boundAtFloor := Nat.le_trans (applied_requires_marker_floor decision.symm elides).1 floorAligned
  have boundary : ∀ piece ∈ context ++ outside, bound < piece.event.pos := by
    intro piece member
    rcases List.mem_append.mp member with contextPiece | outsidePiece
    · exact Nat.lt_of_le_of_lt boundAtFloor (future piece contextPiece).1
    · exact complete piece outsidePiece
  have order : ∀ valid event, (den (context ++ outside)).writes valid event →
      ∀ marker, (den clipped).erases marker → marker.pos ≤ bound →
        event.prec.before marker.prec → event.pos ≤ marker.pos := by
    intro valid event written marker erased below precedes
    rw [den_add] at written
    rcases written with added | retained
    · obtain ⟨_, piece, member, same, _⟩ := added
      have later := (future piece member).2
      rw [same] at later
      have limit := markerTime marker erased below
      unfold Prec.before at precedes
      omega
    · exact ordered valid event retained marker erased below precedes
  have same := complete_marker_elision_preserves_admitted_point point (context ++ outside) clipped bound
    boundary absorbed order
  have split := represented_partitions_into_inputs_and_remaining contents catalog publication tail
  rw [split] at known ⊢
  rw [applied_represents_the_output_plus_the_remaining_input contents catalog next publication tail position applied,
    output]
  have clippedSame := (masked_clip_stream_preserves_admitted_points floor (den outside)
    (inputs contents catalog publication tail) markers publication.base head planned known)
    (den context) point admitted
  have elision : SamePoint point
      ((den context).join ((remaining contents catalog publication tail).join (den (dropMarkers bound clipped))))
      ((den context).join ((den outside).join (den clipped))) := by
    simpa only [den_add, Den.join_assoc, remaining] using same
  exact elision.trans clippedSame

private theorem non_applied_publication_frames_catalog {catalog next : TableCat}
    {position : Pos} {publication : Publication} {outcome : Outcome}
    (result : publish catalog position publication = (next, outcome))
    (refused : outcome ≠ .applied) : next = catalog := by
  have decision := publish_fn_sound catalog position publication
  rw [result] at decision
  have state := publish_spec catalog position publication
  rw [result, ← decision, ite_eq_right refused] at state
  exact state

inductive AppliedTrace (contents : File → List (Piece Image)) :
    TableCat → List (Piece Image) → Floor → Pos → Den Image → Prop where
  | start (catalog : TableCat) (tail : List (Piece Image)) (floor : Floor) (head : Pos) :
      AppliedTrace contents catalog tail floor head (represented contents catalog tail)
  | batch : AppliedTrace contents catalog tail floor head history →
      catalog.retired = none → next.retired = none →
      (pieces : List (Piece Image)) → floor.precedes pieces → next.live = catalog.live →
      AppliedTrace contents next (tail ++ pieces) floor head (history.join (den pieces))
  | publication : AppliedTrace contents catalog tail floor head history →
      (publication : Publication) → (position : Pos) →
      (markers : List (Event Image)) → publication.base ≤ head →
      (∀ erase ∈ markers,
        (represented contents catalog tail).erases erase ∧ erase.pos ≤ publication.base) →
      publish catalog position publication = (next, .applied) →
      CoversPieces (publication.outputs.flatMap contents)
        (clipStream floor [] (maskBeforeAll markers (inputs contents catalog publication tail))) →
      CoversPieces (inputs contents catalog publication tail) (publication.outputs.flatMap contents) →
      AppliedTrace contents next (tail.filter (fun piece => !absorbedBy publication.tail piece))
        floor head history
  | markerPublication : AppliedTrace contents catalog tail floor head history →
      (publication : Publication) → (position bound : Pos) →
      (markers : List (Event Image)) → publication.base ≤ head → catalog.floor ≤ floor.position →
      (∀ erase ∈ markers,
        (represented contents catalog tail).erases erase ∧ erase.pos ≤ publication.base) →
      publish catalog position publication = (next, .applied) →
      publication.dropMarkersBelow = some bound →
      (∀ file ∈ catalog.live, ∀ piece ∈ contents file,
        piece.event.pos ≤ bound → file.mightCoverBelow bound = true) →
      (∀ piece ∈ tail, catalog.flushed < piece.event.pos) →
      ElisionSound contents catalog publication tail floor markers bound →
      AppliedTrace contents next (tail.filter (fun piece => !absorbedBy publication.tail piece))
        floor head history
  | noChange : AppliedTrace contents catalog tail floor head history →
      (publication : Publication) → (position : Pos) →
      publish catalog position publication = (next, outcome) → outcome ≠ .applied →
      AppliedTrace contents next tail floor head history
  | advance : AppliedTrace contents catalog tail floor head history →
      floor.position ≤ nextFloor.position → floor.system ≤ nextFloor.system → head ≤ nextHead →
      AppliedTrace contents catalog tail nextFloor nextHead history
  | retireHead : AppliedTrace contents catalog tail floor head history →
      (position : Pos) → head < position → catalog.retired = none →
      AppliedTrace contents (retire catalog position) []
        { floor with position := max floor.position position } position (den [])
  | recover : AppliedTrace contents catalog tail floor head history →
      AppliedTrace contents (restore (checkpoint catalog)) tail floor head history

/-- Select markers from the very inputs removed by the publication, through its planning cut. -/
def selectedMarkers (pieces : List (Piece Image)) (base : Pos) : List (Event Image) :=
  (pieces.filter fun piece => piece.event.op.isErase && piece.event.pos ≤ base).map Piece.event

theorem selected_markers_exact (pieces : List (Piece Image)) (base : Pos) (marker : Event Image) :
    marker ∈ selectedMarkers pieces base ↔ (den pieces).erases marker ∧ marker.pos ≤ base := by
  constructor
  · intro member
    obtain ⟨piece, filtered, rfl⟩ := List.mem_map.mp member
    obtain ⟨present, keep⟩ := List.mem_filter.mp filtered
    simp only [Bool.and_eq_true, decide_eq_true_eq] at keep
    exact ⟨⟨keep.1, piece, present, rfl⟩, keep.2⟩
  · rintro ⟨⟨erase, piece, present, rfl⟩, below⟩
    exact List.mem_map.mpr ⟨piece, List.mem_filter.mpr ⟨present, by simp [erase, below]⟩, rfl⟩

/-- Only the marker-eliding publication needs a complete mask below its bound.
The decision supplies the floor bound and the selected files supply every marker. -/
theorem AppliedTrace.selected_elision (entries : List (RTDB.Core.Entry V))
    (floorCut : Pos) (valid : RTDB.Core.WF entries)
    (trace : AppliedTrace contents catalog tail ⟨floorCut, HistoryTime.through entries floorCut⟩ head history)
    (publication : Publication) (position bound : Pos) (planned : publication.base ≤ head)
    (aligned : catalog.floor ≤ floorCut) (atBase : bound ≤ publication.base)
    (applied : publish catalog position publication = (next, .applied))
    (elides : publication.dropMarkersBelow = some bound)
    (summaryCovers : ∀ file ∈ catalog.live, ∀ piece ∈ contents file,
      piece.event.pos ≤ bound → file.mightCoverBelow bound = true)
    (unflushed : ∀ piece ∈ tail, catalog.flushed < piece.event.pos)
    (outsideTimed : HistoryTime.CarriesCommitTimes entries (remainingPieces contents catalog publication tail))
    (inputTimed : HistoryTime.CarriesCommitTimes entries (inputs contents catalog publication tail))
    (packed :
      let selected := inputs contents catalog publication tail
      let markers := selectedMarkers selected publication.base
      (publication.outputs.flatMap contents).Perm (dropMarkers bound
        (clipStream ⟨floorCut, HistoryTime.through entries floorCut⟩ [] (maskBeforeAll markers selected)))) :
    AppliedTrace contents next (tail.filter (fun piece => !absorbedBy publication.tail piece))
      ⟨floorCut, HistoryTime.through entries floorCut⟩ head history := by
  let selected := inputs contents catalog publication tail
  let markers := selectedMarkers selected publication.base
  have decision := publish_fn_sound catalog position publication
  rw [applied] at decision
  have bounded := Nat.le_trans (applied_requires_marker_floor decision.symm elides).1 aligned
  refine AppliedTrace.markerPublication trace publication position bound markers planned aligned ?_
    applied elides summaryCovers unflushed ?_
  · intro marker member
    have exactMarker := (selected_markers_exact selected publication.base marker).mp member
    rw [represented_partitions_into_inputs_and_remaining contents catalog publication tail]
    exact ⟨Or.inr exactMarker.1, exactMarker.2⟩
  · refine elision_sound_from_timed_history entries contents catalog publication tail markers bound floorCut
      valid bounded outsideTimed inputTimed ?_ (den_perm packed)
    intro marker erased below
    exact (selected_markers_exact selected publication.base marker).mpr
      ⟨erased, Nat.le_trans below atBase⟩

theorem applied_trace_preserves_admitted_points
    (trace : AppliedTrace contents catalog tail floor head history) :
    SameAfterFloor floor head (represented contents catalog tail) history := by
  induction trace with
  | start catalog tail floor head => exact (SameInContext.refl floor head _).afterFloor
  | batch _ _ _ pieces future files preserved =>
    simpa only [represented, files, List.append_assoc, ← den_add] using preserved.append pieces future
  | publication _ publication position markers planned known applied kept fromInput preserved =>
    exact (applied_merge_preserves_admitted_points _ _ _ publication _ position _ _ markers
      planned known applied kept fromInput).afterFloor.trans preserved
  | markerPublication _ publication position bound markers planned floorAligned known applied elides
      summaryCovers unflushed sound preserved =>
    exact (applied_marker_merge_preserves_future_points _ _ _ publication _ position _ bound _ markers
      planned floorAligned known applied elides summaryCovers unflushed sound).trans preserved
  | noChange _ _ _ result refused preserved =>
    rw [non_applied_publication_frames_catalog result refused]
    exact preserved
  | advance _ cut system head preserved => exact preserved.advance cut system head
  | retireHead _ position _ openTable _ =>
    rw [represented, (retire_table _ position openTable).1]
    exact (SameInContext.refl _ _ _).afterFloor
  | recover _ preserved => simpa only [checkpoint_roundtrip] using preserved

theorem applied_trace_observation {floor : Floor} {point : Point}
    (trace : AppliedTrace contents catalog tail floor head history)
    (admitted : floor.admits head point) : SamePoint point (represented contents catalog tail) history :=
  (applied_trace_preserves_admitted_points trace).observe admitted

theorem catalog_substitution_preserves_winners (point : Point) (nextSeen : Nat)
    (contents : File → List (Piece Image)) (earlier later : TableCat)
    (earlierTail laterTail : List (Piece Image)) (prior suffix : Den Image)
    (floor nextFloor : Floor) (head nextHead : Pos)
    (earlierTrace : AppliedTrace contents earlier earlierTail floor head prior)
    (laterTrace : AppliedTrace contents later laterTail nextFloor nextHead (prior.join suffix))
    (admitted : floor.admits head point)
    (stillAdmitted : nextFloor.admits nextHead { point with seen := nextSeen })
    (advanced : point.seen ≤ nextSeen)
    (observed : ∀ marker, prior.erases marker → marker.pos ≤ point.seen)
    (writesAfter : ∀ event, suffix.writes point.valid event → point.cut < event.pos)
    (markersAfter : ∀ event, suffix.erases event → point.cut < event.pos)
    (untouched : ∀ marker, suffix.erases marker → marker.iid = point.iid →
      point.cut < marker.pos → nextSeen < marker.pos) :
    let reread := { point with seen := nextSeen }
    let earlierView := represented contents earlier earlierTail
    let laterView := represented contents later laterTail
    ∀ event, point.wins earlierView event ↔ reread.wins laterView event :=
  substitution_at_point point nextSeen _ _ prior suffix
    (applied_trace_observation earlierTrace admitted) (applied_trace_observation laterTrace stillAdmitted)
    advanced observed writesAfter markersAfter untouched

#print axioms represented_partitions_into_inputs_and_remaining
#print axioms retirement_keeps_the_files_of_every_earlier_cut
#print axioms applied_represents_the_output_plus_the_remaining_input
#print axioms applied_merge_preserves_admitted_points
#print axioms marker_publication_covers_every_earlier_piece
#print axioms elision_sound_from_timed_history
#print axioms applied_marker_merge_preserves_future_points
#print axioms applied_trace_preserves_admitted_points
#print axioms applied_trace_observation
#print axioms catalog_substitution_preserves_winners

end RTDB.Repr.Catalog
