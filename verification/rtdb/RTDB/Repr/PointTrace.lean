import RTDB.Repr.Merge
import RTDB.Repr.Refinement

namespace RTDB.Repr.PointTrace

open Refinement

structure Point where
  cut : Nat
  seen : Nat
  iid : Nat
  cap : Int
  system : Int
  valid : Int

structure Floor where
  position : Nat
  system : Int

def Floor.admits (floor : Floor) (head : Nat) (point : Point) : Prop :=
  floor.position ≤ point.cut ∧ floor.system ≤ point.system ∧ head ≤ point.seen ∧
    point.cut ≤ point.seen ∧ point.system < point.cap

def Point.refuses (point : Point) (denotation : Den Image) : Prop :=
  ErasedUnderView denotation point.cut point.seen point.iid

def Point.wins (point : Point) (denotation : Den Image) (event : Event Image) : Prop :=
  Winner (withinSystem denotation point.cap point.system) point.cut point.cut point.iid point.valid event

def SamePoint (point : Point) (left right : Den Image) : Prop :=
  (point.refuses left ↔ point.refuses right) ∧
    (¬ point.refuses left → ∀ event, point.wins left event ↔ point.wins right event)

theorem SamePoint.trans {point : Point} {left middle right : Den Image}
    (before : SamePoint point left middle) (after : SamePoint point middle right) : SamePoint point left right := by
  refine ⟨before.1.trans after.1, ?_⟩
  intro clear event
  exact (before.2 clear event).trans (after.2 (fun refused => clear (before.1.mpr refused)) event)

def SameInContext (floor : Floor) (head : Nat) (left right : Den Image) : Prop :=
  ∀ (context : Den Image) (point : Point),
    floor.admits head point → SamePoint point (context.join left) (context.join right)

theorem SameInContext.refl (floor : Floor) (head : Nat) (denotation : Den Image) :
    SameInContext floor head denotation denotation := fun _ _ _ => ⟨Iff.rfl, fun _ _ => Iff.rfl⟩

theorem SameInContext.observe {floor : Floor} {head : Nat} {left right : Den Image} {point : Point}
    (same : SameInContext floor head left right) (admitted : floor.admits head point) :
    SamePoint point left right := by
  simpa only [empty_den_join] using same (den []) point admitted

theorem SameInContext.trans {floor : Floor} {head : Nat} {left middle right : Den Image}
    (before : SameInContext floor head left middle) (after : SameInContext floor head middle right) :
    SameInContext floor head left right := fun context point admitted =>
  (before context point admitted).trans (after context point admitted)

theorem SameInContext.append {floor : Floor} {head : Nat} {left right : Den Image}
    (same : SameInContext floor head left right) (batch : Den Image) :
    SameInContext floor head (left.join batch) (right.join batch) := by
  intro context point admitted
  simpa only [Den.join_assoc, Den.join_comm batch] using same (context.join batch) point admitted

theorem SameInContext.prepend {floor : Floor} {head : Nat} {left right : Den Image}
    (same : SameInContext floor head left right) (earlier : Den Image) :
    SameInContext floor head (earlier.join left) (earlier.join right) := by
  intro context point admitted
  simpa only [Den.join_assoc] using same (context.join earlier) point admitted

theorem SameInContext.advance {floor nextFloor : Floor} {head nextHead : Nat} {left right : Den Image}
    (same : SameInContext floor head left right)
    (laterFloor : floor.position ≤ nextFloor.position) (laterTime : floor.system ≤ nextFloor.system)
    (advanced : head ≤ nextHead) : SameInContext nextFloor nextHead left right := by
  rintro context point ⟨cut, system, seen, through, cap⟩
  exact same context point
    ⟨Nat.le_trans laterFloor cut, Int.le_trans laterTime system, Nat.le_trans advanced seen, through, cap⟩

def Floor.precedes (floor : Floor) (pieces : List (Piece Image)) : Prop :=
  ∀ piece ∈ pieces, floor.position < piece.event.pos ∧ floor.system < piece.event.prec.system

def SameAfterFloor (floor : Floor) (head : Nat) (left right : Den Image) : Prop :=
  ∀ (context : List (Piece Image)) (point : Point),
    floor.precedes context → floor.admits head point →
      SamePoint point ((den context).join left) ((den context).join right)

theorem SameInContext.afterFloor {floor : Floor} {head : Nat} {left right : Den Image}
    (same : SameInContext floor head left right) : SameAfterFloor floor head left right :=
  fun context point _ admitted => same (den context) point admitted

theorem SameAfterFloor.trans {floor : Floor} {head : Nat} {left middle right : Den Image}
    (before : SameAfterFloor floor head left middle) (after : SameAfterFloor floor head middle right) :
    SameAfterFloor floor head left right := fun context point future admitted =>
  (before context point future admitted).trans (after context point future admitted)

theorem SameAfterFloor.append {floor : Floor} {head : Nat} {left right : Den Image}
    (same : SameAfterFloor floor head left right) (batch : List (Piece Image))
    (appended : floor.precedes batch) : SameAfterFloor floor head (left.join (den batch)) (right.join (den batch)) := by
  intro context point future admitted
  have suffix : floor.precedes (context ++ batch) := by
    intro piece member
    rcases List.mem_append.mp member with contextPiece | batchPiece
    · exact future _ contextPiece
    · exact appended _ batchPiece
  simpa only [den_add, Den.join_assoc, Den.join_comm (den batch)] using
    same (context ++ batch) point suffix admitted

theorem SameAfterFloor.advance {floor nextFloor : Floor} {head nextHead : Nat} {left right : Den Image}
    (same : SameAfterFloor floor head left right)
    (laterFloor : floor.position ≤ nextFloor.position) (laterTime : floor.system ≤ nextFloor.system)
    (advanced : head ≤ nextHead) : SameAfterFloor nextFloor nextHead left right := by
  rintro context point future ⟨cut, system, seen, through, cap⟩
  apply same context point _
    ⟨Nat.le_trans laterFloor cut, Int.le_trans laterTime system, Nat.le_trans advanced seen, through, cap⟩
  intro piece member
  exact ⟨Nat.lt_of_le_of_lt laterFloor (future piece member).1,
    Int.lt_of_le_of_lt laterTime (future piece member).2⟩

theorem SameAfterFloor.observe {floor : Floor} {head : Nat} {left right : Den Image} {point : Point}
    (same : SameAfterFloor floor head left right) (admitted : floor.admits head point) :
    SamePoint point left right := by
  simpa only [empty_den_join] using same [] point (by simp [Floor.precedes]) admitted

theorem fold_markers_preserve_admitted_points (outside : Den Image) (pieces : List (Piece Image))
    (markers : List (Event Image)) (floor : Floor) (base head : Nat) (planned : base ≤ head)
    (known : ∀ erase ∈ markers, (outside.join (den pieces)).erases erase ∧ erase.pos ≤ base) :
    SameInContext floor head (outside.join (den (maskBeforeAll markers pieces)))
      (outside.join (den pieces)) := by
  intro context point admitted
  rw [← Den.join_assoc, ← Den.join_assoc]
  have sameRefusal : (point.refuses ((context.join outside).join (den (maskBeforeAll markers pieces)))) ↔
      point.refuses ((context.join outside).join (den pieces)) := by
    simp only [Point.refuses, ErasedUnderView, Den.join, full_mask_keeps_markers]
  refine ⟨sameRefusal, ?_⟩
  intro clear event
  have present (erase : Event Image) (member : erase ∈ markers) :
      ((context.join outside).join (den pieces)).erases erase := by
    rw [Den.join_assoc]
    exact Or.inr (known erase member).1
  have atCut : ∀ erase ∈ markers, ((context.join outside).join (den pieces)).erases erase ∧
      (erase.iid = point.iid → erase.pos ≤ point.cut) := by
    intro erase member
    refine ⟨present erase member, ?_⟩
    intro iid
    have observed := Nat.le_trans (known erase member).2 (Nat.le_trans planned admitted.2.2.1)
    exact Nat.le_of_not_gt fun afterCut =>
      clear (sameRefusal.mpr ⟨erase, present erase member, iid, afterCut, observed⟩)
  simp only [Point.wins, Winner, bounded_candidate, full_mask_keeps_candidates _ _ _ atCut]

def StableBlocker (floor : Floor) (prior next : Event Image) : Prop :=
  next.op.isErase = false ∧ next.iid = prior.iid ∧ prior.prec.before next.prec ∧
    ((next.pos ≤ floor.position ∧ next.prec.system ≤ floor.system) ∨
      (next.pos ≤ prior.pos ∧ next.prec.system = prior.prec.system))

instance (floor : Floor) (prior next : Event Image) : Decidable (StableBlocker floor prior next) := by
  unfold StableBlocker
  infer_instance

def stableBlockers (floor : Floor) (prior : Piece Image) (retained : List (Piece Image)) : List Span :=
  (retained.filter fun next => decide (StableBlocker floor prior.event next.event)).map Piece.span

private theorem clipped_write_preserves_erasures (piece : Piece Image)
    (write : piece.event.op.isErase = false) (blockers : List Span) :
    (den (Merge.clipWrite piece write blockers)).erases = (den [piece]).erases := by
  funext event
  apply propext
  constructor
  · rintro ⟨marker, output, present, rfl⟩
    obtain ⟨fragment, _, rfl⟩ := List.mem_map.mp present
    simp [Merge.clippedPiece, write] at marker
  · rintro ⟨marker, input, member, rfl⟩
    have same := List.mem_singleton.mp member
    simp [same, write] at marker

private theorem single_write (piece : Piece Image) (write : piece.event.op.isErase = false)
    (event : Event Image) (valid : Int) :
    (den [piece]).writes valid event ↔ event = piece.event ∧ piece.span.contains valid := by
  constructor
  · rintro ⟨_, chosen, member, same, covers⟩
    have chosenEq := List.mem_singleton.mp member
    exact ⟨same.symm.trans (congrArg Piece.event chosenEq), chosenEq ▸ covers⟩
  · rintro ⟨same, covers⟩
    exact ⟨same.symm ▸ write, piece, by simp, same.symm, covers⟩

theorem clip_write_preserves_admitted_points (floor : Floor) (head : Nat) (piece : Piece Image)
    (write : piece.event.op.isErase = false) (retained : List (Piece Image)) :
    SameInContext floor head
      ((den retained).join (den (Merge.clipWrite piece write (stableBlockers floor piece retained))))
      ((den retained).join (den [piece])) := by
  let blockers := stableBlockers floor piece retained
  let before := den [piece]
  let after := den (Merge.clipWrite piece write blockers)
  have erasures : after.erases = before.erases := clipped_write_preserves_erasures piece write blockers
  intro context point admitted
  change SamePoint point (context.join ((den retained).join after))
    (context.join ((den retained).join before))
  refine ⟨?_, ?_⟩
  · simp only [Point.refuses, ErasedUnderView, Den.join, erasures]
  · intro _ event
    simp only [Point.wins]
    rw [bounded_join context ((den retained).join after), bounded_join context ((den retained).join before)]
    symm
    apply drop_invisible_in_context
    · exact congrArg (fun (markers : Event Image → Prop) erase =>
        (den retained).erases erase ∨ markers erase) erasures.symm
    · rintro other ⟨stored, time⟩
      rcases stored with left | right
      · exact ⟨Or.inl left, time⟩
      · obtain ⟨same, covers, _⟩ :=
          (Merge.clipped_writes_cover_exactly_unblocked_points piece write blockers point.valid other).mp right
        exact ⟨Or.inr ((single_write piece write other point.valid).mpr ⟨same, covers⟩), time⟩
    · intro old iid atCut stored removed
      obtain ⟨held, time⟩ := stored
      rcases held with kept | input
      · exact False.elim (removed ⟨Or.inl kept, time⟩)
      · obtain ⟨same, covers⟩ := (single_write piece write old point.valid).mp input
        rw [same] at iid atCut time removed ⊢
        have blocked : ∃ blocker ∈ blockers, blocker.contains point.valid := by
          apply Classical.byContradiction
          intro clear
          have clipped :=
            (Merge.clipped_writes_cover_exactly_unblocked_points piece write blockers point.valid piece.event).mpr
              ⟨rfl, covers, fun blocker member inside => clear ⟨blocker, member, inside⟩⟩
          exact removed ⟨Or.inr clipped, time⟩
        obtain ⟨blocker, member, coversPoint⟩ := blocked
        obtain ⟨newer, filtered, rfl⟩ := List.mem_map.mp member
        obtain ⟨retainedNewer, newerBlocks⟩ := List.mem_filter.mp filtered
        rcases of_decide_eq_true newerBlocks with ⟨isWrite, sameIid, precedes, atFloor | sameTime⟩
        · have atSystem := Int.le_trans atFloor.2 admitted.2.1
          exact ⟨newer.event, sameIid.trans iid, Nat.le_trans atFloor.1 admitted.1,
            ⟨Or.inl ⟨isWrite, newer, retainedNewer, rfl, coversPoint⟩,
              Int.lt_of_le_of_lt atSystem admitted.2.2.2.2, atSystem⟩, precedes⟩
        · exact ⟨newer.event, sameIid.trans iid, Nat.le_trans sameTime.1 atCut,
            ⟨Or.inl ⟨isWrite, newer, retainedNewer, rfl, coversPoint⟩, by simpa [sameTime.2] using time⟩, precedes⟩

def clipAppend (floor : Floor) (retained : List (Piece Image)) (piece : Piece Image) : List (Piece Image) :=
  if write : piece.event.op.isErase = false then
    retained ++ Merge.clipWrite piece write (stableBlockers floor piece retained)
  else
    retained ++ [piece]

def clipStream (floor : Floor) (retained input : List (Piece Image)) : List (Piece Image) :=
  input.foldl (clipAppend floor) retained

private theorem clip_append_sources (floor : Floor) (piece : Piece Image) (retained : List (Piece Image))
    (fragment : Piece Image) (present : fragment ∈ clipAppend floor retained piece) :
    ∃ original ∈ retained ++ [piece], original.event = fragment.event ∧ original.span.encloses fragment.span := by
  unfold clipAppend at present
  split at present
  · rename_i write
    rcases List.mem_append.mp present with kept | clipped
    · exact ⟨fragment, List.mem_append_left _ kept, rfl, ⟨Int.le_refl _, Int.le_refl _⟩⟩
    · obtain ⟨part, _, rfl⟩ := List.mem_map.mp clipped
      exact ⟨piece, by simp, rfl, Layout.Intervals.clipping_keeps_endpoints_within_input _ _ _ part.property⟩
  · exact ⟨fragment, present, rfl, ⟨Int.le_refl _, Int.le_refl _⟩⟩

theorem clip_stream_sources (floor : Floor) (retained input : List (Piece Image))
    (fragment : Piece Image) (present : fragment ∈ clipStream floor retained input) :
    ∃ original ∈ retained ++ input, original.event = fragment.event ∧ original.span.encloses fragment.span := by
  induction input generalizing retained with
  | nil => exact ⟨fragment, by simpa [clipStream] using present, rfl,
      ⟨Int.le_refl _, Int.le_refl _⟩⟩
  | cons piece rest prior =>
    change fragment ∈ clipStream floor (clipAppend floor retained piece) rest at present
    obtain ⟨intermediate, membership, event, span⟩ := prior (clipAppend floor retained piece) present
    rcases List.mem_append.mp membership with split | untouched
    · obtain ⟨source, sourceMember, sourceEvent, sourceSpan⟩ :=
        clip_append_sources floor piece retained intermediate split
      have member : source ∈ retained ++ piece :: rest := by
        rw [← List.singleton_append, ← List.append_assoc]
        exact List.mem_append_left _ sourceMember
      exact ⟨source, member, sourceEvent.trans event,
        ⟨Int.le_trans sourceSpan.1 span.1, Int.le_trans span.2 sourceSpan.2⟩⟩
    · exact ⟨intermediate, List.mem_append_right _ (List.mem_cons_of_mem _ untouched), event, span⟩

theorem masked_clip_absorbs_elided_markers (floor : Floor) (input : List (Piece Image))
    (markers : List (Event Image)) (bound : Nat)
    (includes : ∀ marker, (den input).erases marker → marker.pos ≤ bound → marker ∈ markers) :
    MasksAlreadyAbsorbed (den (clipStream floor [] (maskBeforeAll markers input))) bound := by
  have preclip := full_mask_absorbs_lower_markers input markers bound includes
  intro marker present below valid event written iid
  obtain ⟨isErase, markerPiece, markerPresent, rfl⟩ := present
  obtain ⟨isWrite, writePiece, writePresent, rfl, covers⟩ := written
  obtain ⟨markerSource, markerKept, markerEvent, _⟩ := clip_stream_sources floor [] _ _ markerPresent
  obtain ⟨writeSource, writeKept, writeEvent, enclosure⟩ := clip_stream_sources floor [] _ _ writePresent
  have markerUnclipped : (den (maskBeforeAll markers input)).erases markerPiece.event :=
    ⟨isErase, markerSource, by simpa using markerKept, markerEvent⟩
  have writeUnclipped : (den (maskBeforeAll markers input)).writes valid writePiece.event :=
    ⟨isWrite, writeSource, by simpa using writeKept, writeEvent,
      ⟨Int.le_trans enclosure.1 covers.1, Int.lt_of_lt_of_le covers.2 enclosure.2⟩⟩
  exact preclip _ markerUnclipped below _ _ writeUnclipped iid

theorem clip_append_preserves_admitted_points (floor : Floor) (head : Nat) (piece : Piece Image)
    (retained : List (Piece Image)) :
    SameInContext floor head (den (clipAppend floor retained piece)) (den (retained ++ [piece])) := by
  unfold clipAppend
  split
  · simp only [den_add]
    exact clip_write_preserves_admitted_points floor head piece ‹_› retained
  · exact SameInContext.refl _ _ _

theorem clip_stream_preserves_admitted_points (floor : Floor) (head : Nat)
    (retained input : List (Piece Image)) :
    SameInContext floor head (den (clipStream floor retained input)) (den (retained ++ input)) := by
  induction input generalizing retained with
  | nil => simpa [clipStream] using SameInContext.refl floor head (den retained)
  | cons piece remaining prior =>
    have step := clip_append_preserves_admitted_points floor head piece retained
    have rest := prior (clipAppend floor retained piece)
    have replace := rest.trans (by simpa only [← den_add] using step.append (den remaining))
    simpa [clipStream, List.append_assoc] using replace

theorem masked_clip_stream_preserves_admitted_points (floor : Floor) (outside : Den Image)
    (input : List (Piece Image)) (markers : List (Event Image)) (base head : Nat) (planned : base ≤ head)
    (known : ∀ erase ∈ markers, (outside.join (den input)).erases erase ∧ erase.pos ≤ base) :
    SameInContext floor head (outside.join (den (clipStream floor [] (maskBeforeAll markers input))))
      (outside.join (den input)) := by
  have mask := fold_markers_preserve_admitted_points outside input markers floor base head planned known
  have clip := clip_stream_preserves_admitted_points floor head [] (maskBeforeAll markers input)
  have replace := clip.prepend outside
  exact (by simpa only [List.nil_append] using replace : SameInContext floor head
    (outside.join (den (clipStream floor [] (maskBeforeAll markers input))))
    (outside.join (den (maskBeforeAll markers input)))).trans mask

theorem complete_marker_elision_preserves_admitted_point (point : Point)
    (outside pieces : List (Piece Image)) (bound : Nat) (admitted : bound ≤ point.cut)
    (complete : ∀ piece ∈ outside, bound < piece.event.pos)
    (absorbed : MasksAlreadyAbsorbed (den pieces) bound)
    (ordered : ∀ valid event, (den outside).writes valid event →
      ∀ marker, (den pieces).erases marker → marker.pos ≤ bound →
        event.prec.before marker.prec → event.pos ≤ marker.pos) :
    SamePoint point (den (outside ++ dropMarkers bound pieces)) (den (outside ++ pieces)) := by
  have kept : dropMarkers bound outside = outside := by
    apply List.filter_eq_self.mpr
    intro piece member
    simp [complete piece member]
  have distributed : dropMarkers bound (outside ++ pieces) = outside ++ dropMarkers bound pieces := by
    unfold dropMarkers
    rw [List.filter_append]
    change dropMarkers bound outside ++ dropMarkers bound pieces = _
    rw [kept]
    rfl
  have covered : MasksAlreadyAbsorbed (den (outside ++ pieces)) bound := by
    intro marker present below valid event written iid ⟨prior, applies⟩
    have presentInPieces : (den pieces).erases marker := by
      rw [den_add] at present
      rcases present with outsideMarker | insideMarker
      · obtain ⟨_, piece, member, rfl⟩ := outsideMarker
        exact False.elim (Nat.not_lt_of_ge below (complete piece member))
      · exact insideMarker
    rw [den_add] at written
    rcases written with outsideWrite | insideWrite
    · have before := ordered valid event outsideWrite marker presentInPieces below prior
      obtain ⟨_, piece, member, same, _⟩ := outsideWrite
      have after := complete piece member
      rw [same] at after
      omega
    · exact absorbed marker presentInPieces below valid event insideWrite iid ⟨prior, applies⟩
  rw [← distributed]
  refine ⟨marker_drop_preserves_refusal _ bound bound point.cut point.seen point.iid (Nat.le_refl _) admitted, ?_⟩
  intro _ event
  simp only [Point.wins, Winner, bounded_candidate, marker_drop_preserves_candidates _ bound covered]

theorem suffix_preserves_point_winners (point : Point) (prior suffix : Den Image)
    (writesAfter : ∀ event, suffix.writes point.valid event → point.cut < event.pos)
    (markersAfter : ∀ event, suffix.erases event → point.cut < event.pos) :
    ∀ event, point.wins (prior.join suffix) event ↔ point.wins prior event := by
  have maskSame (event : Event Image) :
      Masked (prior.join suffix) point.cut event ↔ Masked prior point.cut event := by
    simp only [Masked, Den.join]
    constructor
    · rintro ⟨marker, inPrefix | inSuffix, iid, atCut, earlier, applies⟩
      · exact ⟨marker, inPrefix, iid, atCut, earlier, applies⟩
      · exact False.elim (Nat.not_lt_of_ge atCut (markersAfter marker inSuffix))
    · rintro ⟨marker, inPrefix, iid, atCut, earlier, applies⟩
      exact ⟨marker, Or.inl inPrefix, iid, atCut, earlier, applies⟩
  have candidateSame (event : Event Image) :
      Candidate (prior.join suffix) point.cut point.cut point.iid point.valid event ↔
        Candidate prior point.cut point.cut point.iid point.valid event := by
    unfold Candidate
    rw [maskSame]
    simp only [Den.join]
    constructor
    · rintro ⟨iid, atCut, inPrefix | inSuffix, clear⟩
      · exact ⟨iid, atCut, inPrefix, clear⟩
      · exact False.elim (Nat.not_lt_of_ge atCut (writesAfter event inSuffix))
    · rintro ⟨iid, atCut, inPrefix, clear⟩
      exact ⟨iid, atCut, Or.inl inPrefix, clear⟩
  simp only [Point.wins, Winner, bounded_candidate, candidateSame, implies_true]

theorem suffix_preserves_point_refusal (point : Point) (nextSeen : Nat) (prior suffix : Den Image)
    (advanced : point.seen ≤ nextSeen)
    (observed : ∀ marker, prior.erases marker → marker.pos ≤ point.seen)
    (untouched : ∀ marker, suffix.erases marker → marker.iid = point.iid →
      point.cut < marker.pos → nextSeen < marker.pos) :
    ErasedUnderView (prior.join suffix) point.cut nextSeen point.iid ↔ point.refuses prior := by
  simp only [ErasedUnderView, Point.refuses, Den.join]
  constructor
  · rintro ⟨marker, inPrefix | inSuffix, iid, afterCut, atSeen⟩
    · exact ⟨marker, inPrefix, iid, afterCut, observed marker inPrefix⟩
    · exact False.elim (Nat.not_lt_of_ge atSeen (untouched marker inSuffix iid afterCut))
  · rintro ⟨marker, inPrefix, iid, afterCut, atSeen⟩
    exact ⟨marker, Or.inl inPrefix, iid, afterCut, Nat.le_trans atSeen advanced⟩

theorem substitution_at_point
    (point : Point) (nextSeen : Nat) (earlier later prior suffix : Den Image)
    (old : SamePoint point earlier prior)
    (new : SamePoint { point with seen := nextSeen } later (prior.join suffix))
    (advanced : point.seen ≤ nextSeen)
    (observed : ∀ marker, prior.erases marker → marker.pos ≤ point.seen)
    (writesAfter : ∀ event, suffix.writes point.valid event → point.cut < event.pos)
    (markersAfter : ∀ event, suffix.erases event → point.cut < event.pos)
    (untouched : ∀ marker, suffix.erases marker → marker.iid = point.iid →
      point.cut < marker.pos → nextSeen < marker.pos) :
    let reread := { point with seen := nextSeen }
    (point.refuses earlier ↔ reread.refuses later) ∧
      (¬ point.refuses earlier → ∀ event, point.wins earlier event ↔ reread.wins later event) := by
  have equivalentRefusal := old.1.trans
    ((suffix_preserves_point_refusal point nextSeen prior suffix advanced observed untouched).symm.trans new.1.symm)
  refine ⟨equivalentRefusal, ?_⟩
  intro clear event
  exact (old.2 clear event).trans
    ((suffix_preserves_point_winners point prior suffix writesAfter markersAfter event).symm.trans
      (new.2 (fun refused => clear (equivalentRefusal.mpr refused)) event).symm)

inductive Trace (Image : Type) : Floor → Nat → Den Image → Den Image → Prop where
  | start (floor : Floor) (head : Nat) (shared : Den Image) : Trace Image floor head shared shared
  | append : Trace Image floor head represented history → (batch : Den Image) →
      Trace Image floor head (represented.join batch) (history.join batch)
  | publish : Trace Image floor head represented history → SameInContext floor head next represented →
      Trace Image floor head next history
  | advance : Trace Image floor head represented history → floor.position ≤ nextFloor.position →
      floor.system ≤ nextFloor.system → head ≤ nextHead → Trace Image nextFloor nextHead represented history

theorem trace_preserves_admitted_points (trace : Trace Image floor head represented history) :
    SameInContext floor head represented history := by
  induction trace with
  | start floor head shared => exact SameInContext.refl floor head shared
  | append _ batch prior => exact prior.append batch
  | publish _ substitution prior => exact substitution.trans prior
  | advance _ laterFloor laterTime laterHead prior => exact prior.advance laterFloor laterTime laterHead

#print axioms SameInContext.append
#print axioms SameInContext.prepend
#print axioms SameInContext.observe
#print axioms SameInContext.advance
#print axioms SameAfterFloor.append
#print axioms SameAfterFloor.advance
#print axioms SameAfterFloor.observe
#print axioms fold_markers_preserve_admitted_points
#print axioms clip_write_preserves_admitted_points
#print axioms clip_stream_preserves_admitted_points
#print axioms clip_stream_sources
#print axioms masked_clip_absorbs_elided_markers
#print axioms masked_clip_stream_preserves_admitted_points
#print axioms complete_marker_elision_preserves_admitted_point
#print axioms suffix_preserves_point_winners
#print axioms suffix_preserves_point_refusal
#print axioms substitution_at_point
#print axioms trace_preserves_admitted_points

end RTDB.Repr.PointTrace
