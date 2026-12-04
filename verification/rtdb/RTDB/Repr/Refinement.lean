import RTDB.Core.Temporal.Ref
import RTDB.Repr.Floor

namespace RTDB.Repr.Refinement

open RTDB.Core

def referenceEvent (piece : Piece Image) : Temporal.Event Nat Image :=
  let valid : RTDB.Core.Span := ⟨piece.span.lower, piece.span.upper⟩
  let op := match piece.event.op with
    | .put image => Temporal.Operation.put image valid
    | .delete => .delete valid
    | .erase => .erase
    | .eraseBefore bound => .eraseBefore bound
  ⟨piece.event.iid, ⟨piece.event.prec.system, piece.event.prec.ordinal⟩, op⟩

theorem reference_event_erases (piece : Piece Image) :
    (referenceEvent piece).op.isErase = piece.event.op.isErase := by
  cases op : piece.event.op <;> simp [referenceEvent, op, Op.isErase, Temporal.Operation.isErase]

theorem reference_event_time (piece : Piece Image) :
    (referenceEvent piece).time = piece.event.prec.system := rfl

theorem reference_event_key (piece : Piece Image) :
    (referenceEvent piece).iid = piece.event.iid := rfl

private def referencePrec (event : Temporal.Event Nat Image) : Prec :=
  ⟨event.time, event.ordinal⟩

private theorem reference_earlier (old recent : Temporal.Event Nat Image) : old.earlier recent = true ↔
    (referencePrec old).before (referencePrec recent) := by
  simp only [Temporal.Event.earlier, referencePrec, Prec.before, Bool.or_eq_true, Bool.and_eq_true, beq_iff_eq]
  constructor
  · rintro (beforeTime | ⟨sameTime, beforeOrdinal⟩)
    · exact Or.inl (of_decide_eq_true beforeTime)
    · exact Or.inr ⟨sameTime, of_decide_eq_true beforeOrdinal⟩
  · rintro (beforeTime | ⟨sameTime, beforeOrdinal⟩)
    · exact Or.inl (decide_eq_true beforeTime)
    · exact Or.inr ⟨sameTime, decide_eq_true beforeOrdinal⟩

theorem reference_precedence (old recent : Piece Image) :
    (referenceEvent old).earlier (referenceEvent recent) = true ↔
      old.event.prec.before recent.event.prec :=
  reference_earlier _ _

private theorem reference_order (left right : Temporal.Event Nat Image) :
    Temporal.newestFirst left right = true ↔
      left.iid < right.iid ∨ (left.iid = right.iid ∧ ¬ (referencePrec left).before (referencePrec right)) := by
  cases order : compare left.iid right.iid with
  | lt =>
    have earlier := Nat.compare_eq_lt.mp order
    simp [Temporal.newestFirst, order, earlier]
  | eq =>
    have same := Nat.compare_eq_eq.mp order
    simp [Temporal.newestFirst, same, ← Bool.not_eq_true, reference_earlier]
  | gt =>
    have later := Nat.compare_eq_gt.mp order
    simp [Temporal.newestFirst, order, Nat.not_lt_of_ge (Nat.le_of_lt later), Nat.ne_of_gt later]

private theorem reference_order_trans (left middle right : Temporal.Event Nat Image)
    (first : Temporal.newestFirst left middle) (second : Temporal.newestFirst middle right) :
    Temporal.newestFirst left right := by
  rw [reference_order] at first second ⊢
  unfold Prec.before at *
  omega

private theorem reference_order_total (left right : Temporal.Event Nat Image) :
    Temporal.newestFirst left right || Temporal.newestFirst right left := by
  rw [Bool.or_eq_true, reference_order, reference_order]
  unfold Prec.before
  omega

theorem reference_erase_applies (marker : Piece Image) (system : Int) :
    (referenceEvent marker).op.erasesAt system = marker.event.op.erasesAt system := by
  cases op : marker.event.op <;> simp [referenceEvent, op, Op.erasesAt, Temporal.Operation.erasesAt]

theorem reference_event_covers (piece : Piece Image) (valid : Int) :
    (referenceEvent piece).covers valid = true ↔
      piece.event.op.isErase = false ∧ piece.span.contains valid := by
  cases op : piece.event.op <;> simp [referenceEvent, op, Temporal.Event.covers,
    Temporal.Operation.valid, Op.isErase, RTDB.Repr.Span.contains, RTDB.Core.Span.mem] <;>
    exact ⟨of_decide_eq_true, decide_eq_true⟩

def Aligned (pieces : List (Piece Image)) (time : Nat → Int) : Prop :=
  ∀ piece ∈ pieces, ∀ cut, piece.event.prec.system ≤ time cut ↔ piece.event.pos ≤ cut

theorem reference_mask_factors (pieces : List (Piece Image)) (piece : Piece Image)
    (time : Nat → Int)
    (aligned : Aligned pieces time)
    (cut : Nat) (seen cap : Int) :
    (((pieces.map referenceEvent).filter (Temporal.inCut ⟨time cut, seen, cap⟩)).any
      (Temporal.erases · (referenceEvent piece))) = true ↔ Masked (den pieces) cut piece.event := by
  have positionVisible (marker : Piece Image) (member : marker ∈ pieces) :
      (referenceEvent marker).time ≤ time cut ↔ marker.event.pos ≤ cut := by
    exact aligned marker member cut
  have eraseKind (op : Op Image) {system : Int} (erases : op.erasesAt system = true) :
      op.isErase = true := by
    cases op <;> simp [Op.isErase, Op.erasesAt] at *
  simp only [List.any_eq_true, List.mem_filter, List.mem_map, Temporal.inCut, Temporal.erases,
    Bool.and_eq_true, beq_iff_eq, decide_eq_true_eq]
  constructor
  · rintro ⟨_, ⟨⟨marker, member, rfl⟩, visible⟩, ⟨same, earlier⟩, erases⟩
    rw [reference_event_key, reference_event_key] at same
    rw [reference_event_time, reference_erase_applies] at erases
    exact ⟨marker.event, ⟨eraseKind marker.event.op erases, marker, member, rfl⟩, same,
      (positionVisible marker member).mp visible, (reference_precedence piece marker).mp earlier, erases⟩
  · rintro ⟨_, ⟨_, marker, member, rfl⟩, same, visible, earlier, erases⟩
    exact ⟨referenceEvent marker, ⟨⟨marker, member, rfl⟩, (positionVisible marker member).mpr visible⟩,
      ⟨same, (reference_precedence piece marker).mpr earlier⟩,
      by simpa only [reference_event_time, reference_erase_applies] using erases⟩

theorem reference_live_factors (pieces : List (Piece Image)) (piece : Piece Image)
    (member : piece ∈ pieces) (time : Nat → Int)
    (aligned : Aligned pieces time) (cut : Nat) (seen cap : Int) :
    referenceEvent piece ∈ Temporal.liveEvents (pieces.map referenceEvent) ⟨time cut, seen, cap⟩ ↔
      piece.event.pos ≤ cut ∧ piece.event.op.isErase = false ∧
        piece.event.prec.system < cap ∧ ¬ Masked (den pieces) cut piece.event := by
  have positionVisible : piece.event.prec.system ≤ time cut ↔ piece.event.pos ≤ cut :=
    aligned piece member cut
  have onPage : referenceEvent piece ∈ pieces.map referenceEvent := List.mem_map.mpr ⟨piece, member, rfl⟩
  have clear : (((pieces.map referenceEvent).filter (Temporal.inCut ⟨time cut, seen, cap⟩)).any
      (Temporal.erases · (referenceEvent piece))) = false ↔ ¬ Masked (den pieces) cut piece.event := by
    rw [Bool.eq_false_iff]
    have mask := reference_mask_factors pieces piece time aligned cut seen cap
    exact ⟨fun clear masked => clear (mask.mpr masked), fun clear masked => clear (mask.mp masked)⟩
  simp only [Temporal.liveEvents, List.mem_filter, Temporal.inCut, Temporal.liveIn, Temporal.gated,
    Bool.and_eq_true, Bool.or_eq_true, Bool.not_eq_true', onPage, true_and, reference_event_erases,
    reference_event_time, decide_eq_true_eq, positionVisible, clear]
  constructor
  · rintro ⟨visible, ⟨marker | beforeCap, write⟩, clear⟩
    · simp [write] at marker
    · exact ⟨visible, write, of_decide_eq_true beforeCap, clear⟩
  · rintro ⟨visible, write, beforeCap, clear⟩
    exact ⟨visible, ⟨Or.inr (decide_eq_true beforeCap), write⟩, clear⟩

theorem reference_admitted_live_factors (pieces : List (Piece Image)) (piece : Piece Image)
    (member : piece ∈ pieces) (time : Nat → Int) (aligned : Aligned pieces time)
    (cut seen : Nat) (cutSeen : cut ≤ seen) (cap : Int) :
    referenceEvent piece ∈ Temporal.liveAdmitted (pieces.map referenceEvent) ⟨time cut, time seen, cap⟩ ↔
      piece.event.pos ≤ cut ∧ piece.event.op.isErase = false ∧
        piece.event.prec.system < cap ∧ ¬ Masked (den pieces) seen piece.event := by
  let basis : Temporal.Basis := ⟨time cut, time seen, cap⟩
  let events := pieces.map referenceEvent
  let event := referenceEvent piece
  have onPage : event ∈ events := List.mem_map.mpr ⟨piece, member, rfl⟩
  have maskSame : events.any (Temporal.admittedMask basis · event) =
      (events.filter (Temporal.inCut ⟨time seen, time seen, cap⟩)).any (Temporal.erases · event) := by
    rw [List.any_filter] <;> rfl
  have clear : events.any (Temporal.admittedMask basis · event) = false ↔
      ¬ Masked (den pieces) seen piece.event := by
    rw [maskSame, Bool.eq_false_iff]
    have mask := reference_mask_factors pieces piece time aligned seen (time seen) cap
    exact ⟨fun unmasked masked => unmasked (mask.mpr masked), fun unmasked masked => unmasked (mask.mp masked)⟩
  have captured (ordinary : event.op.isErase = false) :
      event ∈ Temporal.capturedHistory events basis ↔ ¬ Masked (den pieces) seen piece.event := by
    simp only [Temporal.capturedHistory, List.mem_filter, onPage, true_and, ordinary, Bool.false_or,
      Bool.not_eq_true', clear]
  change event ∈ Temporal.liveAdmitted events basis ↔ _
  constructor
  · intro live
    have checks := (List.mem_filter.mp live).2
    simp only [Temporal.liveIn, Bool.and_eq_true, Bool.not_eq_true'] at checks
    have ordinary := checks.1.2
    obtain ⟨retained, _, visible, beforeCap⟩ :=
      (Temporal.live_admitted_ordinary_iff events basis event ordinary).mp live
    exact ⟨(aligned piece member cut).mp visible, by simpa only [event, reference_event_erases] using ordinary,
      beforeCap, (captured ordinary).mp retained⟩
  · rintro ⟨visible, write, beforeCap, unmasked⟩
    have ordinary : event.op.isErase = false := by simpa only [event, reference_event_erases] using write
    apply (Temporal.live_admitted_ordinary_iff events basis event ordinary).mpr
    exact ⟨(captured ordinary).mpr unmasked, (aligned piece member seen).mpr (Nat.le_trans visible cutSeen),
      (aligned piece member cut).mpr visible, beforeCap⟩

def pointCandidates (events : List (Temporal.Event Nat Image)) (basis : Temporal.Basis)
    (iid : Nat) (system valid : Int) : List (Temporal.Event Nat Image) :=
  (Temporal.liveEvents events basis).filter fun event =>
    event.iid == iid && event.time ≤ system && event.covers valid

def admittedPointCandidates (events : List (Temporal.Event Nat Image)) (basis : Temporal.Basis)
    (iid : Nat) (system valid : Int) : List (Temporal.Event Nat Image) :=
  (Temporal.liveAdmitted events basis).filter fun event =>
    event.iid == iid && event.time ≤ system && event.covers valid

def withinSystem (denotation : Den Image) (cap system : Int) : Den Image :=
  { denotation with
    writes := fun valid event => denotation.writes valid event ∧
      event.prec.system < cap ∧ event.prec.system ≤ system }

theorem bounded_candidate (denotation : Den Image) (cap system : Int) :
    Candidate (withinSystem denotation cap system) cut seen iid valid event ↔
      Candidate denotation cut seen iid valid event ∧
        event.prec.system < cap ∧ event.prec.system ≤ system := by
  constructor
  · rintro ⟨key, visible, ⟨write, belowCap, beforeSystem⟩, clear⟩
    exact ⟨⟨key, visible, write, clear⟩, belowCap, beforeSystem⟩
  · rintro ⟨⟨key, visible, write, clear⟩, belowCap, beforeSystem⟩
    exact ⟨key, visible, ⟨write, belowCap, beforeSystem⟩, clear⟩

theorem bounded_join (left right : Den Image) (cap system : Int) :
    withinSystem (left.join right) cap system =
      (withinSystem left cap system).join (withinSystem right cap system) := by
  unfold withinSystem Den.join
  congr
  funext valid event
  apply propext
  constructor
  · rintro ⟨held | held, time⟩
    · exact Or.inl ⟨held, time⟩
    · exact Or.inr ⟨held, time⟩
  · rintro (⟨held, time⟩ | ⟨held, time⟩)
    · exact ⟨Or.inl held, time⟩
    · exact ⟨Or.inr held, time⟩

theorem floor_prune_preserves_winners_in_context (before after context : Den Image)
    (cut iid : Nat) (floor system cap valid : Int)
    (coveredFloor : floor ≤ system) (belowCap : system < cap)
    (floorInCut : ∀ event, after.writes valid event → event.prec.system ≤ floor → event.pos ≤ cut)
    (sameErases : before.erases = after.erases)
    (subset : ∀ event, after.writes valid event → before.writes valid event)
    (shadowed : ∀ event, event.iid = iid → before.writes valid event → ¬ after.writes valid event →
      ∃ other, other.iid = iid ∧ after.writes valid other ∧
        event.prec.before other.prec ∧ other.prec.system ≤ floor) :
    ∀ event, Winner (withinSystem (context.join before) cap system) cut cut iid valid event ↔
      Winner (withinSystem (context.join after) cap system) cut cut iid valid event := by
  simp only [bounded_join]
  apply drop_invisible_in_context
  · exact sameErases
  · rintro event ⟨held, time⟩
    exact ⟨subset event held, time⟩
  · rintro event same _ ⟨held, time⟩ removed
    have noLongerWritten : ¬ after.writes valid event := fun kept => removed ⟨kept, time⟩
    obtain ⟨other, key, write, prior, byFloor⟩ := shadowed event same held noLongerWritten
    have atSystem := Int.le_trans byFloor coveredFloor
    exact ⟨other, key, floorInCut other write byFloor,
      ⟨write, Int.lt_of_le_of_lt atSystem belowCap, atSystem⟩, prior⟩

theorem reference_candidates_factor (pieces : List (Piece Image))
    (time : Nat → Int)
    (aligned : Aligned pieces time)
    (cut iid : Nat) (seen cap system valid : Int) (event : Event Image) :
    (∃ piece ∈ pieces, piece.event = event ∧ referenceEvent piece ∈
      pointCandidates (pieces.map referenceEvent) ⟨time cut, seen, cap⟩ iid system valid) ↔
      Candidate (withinSystem (den pieces) cap system) cut cut iid valid event := by
  have point (p : Piece Image) (member : p ∈ pieces) :
      referenceEvent p ∈ pointCandidates (pieces.map referenceEvent) ⟨time cut, seen, cap⟩ iid system valid ↔
        p.event.pos ≤ cut ∧ p.event.op.isErase = false ∧ p.event.prec.system < cap ∧
          ¬ Masked (den pieces) cut p.event ∧ p.event.iid = iid ∧
          p.event.prec.system ≤ system ∧ p.span.contains valid := by
    simp only [pointCandidates, List.mem_filter, Bool.and_eq_true, beq_iff_eq,
      reference_event_key, reference_event_time, reference_event_covers,
      reference_live_factors pieces p member time aligned cut seen cap]
    constructor
    · rintro ⟨⟨visible, write, beforeCap, unmasked⟩, ⟨key, beforeSystem⟩, _, covers⟩
      exact ⟨visible, write, beforeCap, unmasked, key, of_decide_eq_true beforeSystem, covers⟩
    · rintro ⟨visible, write, beforeCap, unmasked, key, beforeSystem, covers⟩
      exact ⟨⟨visible, write, beforeCap, unmasked⟩, ⟨key, decide_eq_true beforeSystem⟩, write, covers⟩
  constructor
  · rintro ⟨p, present, rfl, included⟩
    obtain ⟨visible, write, beforeCap, unmasked, key, beforeSystem, covers⟩ := (point p present).mp included
    exact ⟨key, visible, ⟨⟨write, p, present, rfl, covers⟩, beforeCap, beforeSystem⟩, unmasked⟩
  · rintro ⟨key, visible, ⟨⟨write, p, present, rfl, covers⟩, beforeCap, beforeSystem⟩, clear⟩
    exact ⟨p, present, rfl, (point p present).mpr ⟨visible, write, beforeCap, clear, key, beforeSystem, covers⟩⟩

theorem reference_admitted_candidates_factor (pieces : List (Piece Image))
    (time : Nat → Int)
    (aligned : Aligned pieces time)
    (cut seen iid : Nat) (cutSeen : cut ≤ seen) (cap system valid : Int) (event : Event Image) :
    (∃ piece ∈ pieces, piece.event = event ∧ referenceEvent piece ∈
      admittedPointCandidates (pieces.map referenceEvent) ⟨time cut, time seen, cap⟩ iid system valid) ↔
      Candidate (withinSystem (den pieces) cap system) cut seen iid valid event := by
  have point (p : Piece Image) (member : p ∈ pieces) :
      referenceEvent p ∈ admittedPointCandidates (pieces.map referenceEvent) ⟨time cut, time seen, cap⟩ iid system valid ↔
        p.event.pos ≤ cut ∧ p.event.op.isErase = false ∧ p.event.prec.system < cap ∧
          ¬ Masked (den pieces) seen p.event ∧ p.event.iid = iid ∧
          p.event.prec.system ≤ system ∧ p.span.contains valid := by
    simp only [admittedPointCandidates, List.mem_filter, Bool.and_eq_true, beq_iff_eq,
      reference_event_key, reference_event_time, reference_event_covers,
      reference_admitted_live_factors pieces p member time aligned cut seen cutSeen cap]
    constructor
    · rintro ⟨⟨visible, write, beforeCap, unmasked⟩, ⟨key, beforeSystem⟩, _, covers⟩
      exact ⟨visible, write, beforeCap, unmasked, key, of_decide_eq_true beforeSystem, covers⟩
    · rintro ⟨visible, write, beforeCap, unmasked, key, beforeSystem, covers⟩
      exact ⟨⟨visible, write, beforeCap, unmasked⟩, ⟨key, decide_eq_true beforeSystem⟩, write, covers⟩
  constructor
  · rintro ⟨p, present, rfl, included⟩
    obtain ⟨visible, write, beforeCap, unmasked, key, beforeSystem, covers⟩ := (point p present).mp included
    exact ⟨key, visible, ⟨⟨write, p, present, rfl, covers⟩, beforeCap, beforeSystem⟩, unmasked⟩
  · rintro ⟨key, visible, ⟨⟨write, p, present, rfl, covers⟩, beforeCap, beforeSystem⟩, clear⟩
    exact ⟨p, present, rfl, (point p present).mpr ⟨visible, write, beforeCap, clear, key, beforeSystem, covers⟩⟩

theorem reference_winner_sound (pieces : List (Piece Image)) (chosen : Piece Image)
    (member : chosen ∈ pieces) (time : Nat → Int)
    (aligned : Aligned pieces time)
    (cut iid : Nat) (seen cap system valid : Int)
    (result : Temporal.winner (pieces.map referenceEvent) ⟨time cut, seen, cap⟩ iid system valid =
      some (referenceEvent chosen)) : Winner (withinSystem (den pieces) cap system) cut cut iid valid chosen.event := by
  let candidates := pointCandidates (pieces.map referenceEvent) ⟨time cut, seen, cap⟩ iid system valid
  have selected : (candidates.mergeSort Temporal.newestFirst).head? = some (referenceEvent chosen) := result
  obtain ⟨suffix, head⟩ := List.head?_eq_some_iff.mp selected
  have occurrences := List.mergeSort_perm candidates Temporal.newestFirst
  have current : referenceEvent chosen ∈ candidates := occurrences.mem_iff.mp (by simp [head])
  have factor := reference_candidates_factor pieces time aligned cut iid seen cap system valid
  have present := (factor chosen.event).mp ⟨chosen, member, rfl, current⟩
  refine ⟨present, ?_⟩
  intro other otherPresent higher
  obtain ⟨piece, _, rfl, included⟩ := (factor other).mpr otherPresent
  have sortedMember := occurrences.mem_iff.mpr included
  rw [head] at sortedMember
  have precedence : (referencePrec (referenceEvent chosen)).before (referencePrec (referenceEvent piece)) := higher
  rcases List.mem_cons.mp sortedMember with equal | later
  · rw [equal] at precedence
    unfold Prec.before at precedence
    omega
  · have sorted := List.pairwise_mergeSort reference_order_trans reference_order_total candidates
    rw [head] at sorted
    have order := (reference_order _ _).mp (List.rel_of_pairwise_cons sorted later)
    have same : (referenceEvent chosen).iid = (referenceEvent piece).iid :=
      present.1.trans otherPresent.1.symm
    rcases order with lower | ⟨_, unpreceded⟩
    · omega
    · exact unpreceded precedence

theorem reference_point_factor (pieces : List (Piece Image))
    (time : Nat → Int)
    (aligned : Aligned pieces time)
    (unique : ∀ left ∈ pieces, ∀ right ∈ pieces,
      left.event.iid = right.event.iid → left.event.prec = right.event.prec → left.event = right.event)
    (cut iid : Nat) (seen cap system valid : Int) (event : Event Image) :
    Winner (withinSystem (den pieces) cap system) cut cut iid valid event ↔
      ∃ piece ∈ pieces, piece.event = event ∧
        Temporal.winner (pieces.map referenceEvent) ⟨time cut, seen, cap⟩ iid system valid =
          some (referenceEvent piece) := by
  constructor
  · intro winner
    let candidates := pointCandidates (pieces.map referenceEvent) ⟨time cut, seen, cap⟩ iid system valid
    have factor := reference_candidates_factor pieces time aligned cut iid seen cap system valid
    obtain ⟨p, present, rfl, included⟩ := (factor event).mpr winner.1
    have occurrences := List.mergeSort_perm candidates Temporal.newestFirst
    have sortedMember := occurrences.mem_iff.mpr included
    cases sorted : candidates.mergeSort Temporal.newestFirst with
    | nil => simp [sorted] at sortedMember
    | cons selected rest =>
      have selectedIncluded : selected ∈ candidates := occurrences.mem_iff.mp (by simp [sorted])
      have fromPieces : selected ∈ pieces.map referenceEvent := by
        unfold candidates pointCandidates Temporal.liveEvents at selectedIncluded
        exact (List.mem_filter.mp (List.mem_filter.mp (List.mem_filter.mp selectedIncluded).1).1).1
      obtain ⟨q, kept, rfl⟩ := List.mem_map.mp fromPieces
      have result : Temporal.winner (pieces.map referenceEvent) ⟨time cut, seen, cap⟩ iid system valid =
          some (referenceEvent q) := List.head?_eq_some_iff.mpr ⟨rest, sorted⟩
      have selectedWinner := reference_winner_sound pieces q kept time aligned cut iid seen cap system valid result
      have same : p.event.iid = q.event.iid := winner.1.1.trans selectedWinner.1.1.symm
      have older := winner.2 q.event selectedWinner.1
      have newer := selectedWinner.2 p.event winner.1
      have samePrec := Prec.eq_of_neither_before older newer
      exact ⟨q, kept, (unique p present q kept same samePrec).symm, result⟩
  · rintro ⟨piece, present, rfl, result⟩
    exact reference_winner_sound pieces piece present time aligned cut iid seen cap system valid result

theorem erase_refusal_factors (pieces : List (Piece Image)) (time : Nat → Int)

    (aligned : Aligned pieces time)
    (cut seen : Nat) (cap : Int) (meets : Nat → Bool) :
    Temporal.Erased (pieces.map referenceEvent) ⟨time cut, time seen, cap⟩ meets ↔
      ∃ iid, meets iid = true ∧ ErasedUnderView (den pieces) cut seen iid := by
  have visibleOrder (piece : Piece Image) (member : piece ∈ pieces) :
      time cut < piece.event.prec.system ∧ piece.event.prec.system ≤ time seen ↔
        cut < piece.event.pos ∧ piece.event.pos ≤ seen := by
    simp only [← Int.not_le, ← Nat.not_le, aligned piece member cut, aligned piece member seen]
  constructor
  · rintro ⟨event, present, marker, afterCut, observed, touching⟩
    obtain ⟨piece, member, rfl⟩ := List.mem_map.mp present
    rw [reference_event_erases] at marker
    rw [reference_event_time] at afterCut observed
    obtain ⟨past, seen⟩ := (visibleOrder piece member).mp ⟨afterCut, observed⟩
    exact ⟨piece.event.iid, touching, piece.event, ⟨marker, piece, member, rfl⟩, rfl, past, seen⟩
  · rintro ⟨iid, touching, event, ⟨marker, piece, member, rfl⟩, key, past, seen⟩
    obtain ⟨afterCut, observed⟩ := (visibleOrder piece member).mpr ⟨past, seen⟩
    refine ⟨referenceEvent piece, List.mem_map.mpr ⟨piece, member, rfl⟩, ?_, ?_, ?_, ?_⟩
    · simpa only [reference_event_erases] using marker
    · simpa only [reference_event_time] using afterCut
    · simpa only [reference_event_time] using observed
    · simpa only [reference_event_key, key] using touching

theorem masked_removal_preserves_refusal (pieces : List (Piece Image)) (erase : Event Image)
    (cut seen iid : Nat) :
    ErasedUnderView (den (maskBefore erase pieces)) cut seen iid ↔
      ErasedUnderView (den pieces) cut seen iid := by
  simp only [ErasedUnderView, erase_frontier_survives_mask]

theorem masked_removal_preserves_admitted_point (pieces : List (Piece Image)) (erase : Event Image)
    (cut seen iid : Nat) (cap system valid : Int)
    (marker : (den pieces).erases erase) (key : erase.iid = iid) (known : erase.pos ≤ seen)
    (accepted : ¬ ErasedUnderView (den pieces) cut seen iid) :
    ∀ event, Winner (withinSystem (den (maskBefore erase pieces)) cap system) cut cut iid valid event ↔
      Winner (withinSystem (den pieces) cap system) cut cut iid valid event := by
  have inCut : erase.pos ≤ cut := by
    by_cases earlier : erase.pos ≤ cut
    · exact earlier
    · exact False.elim (accepted ⟨erase, marker, key, Nat.lt_of_not_ge earlier, known⟩)
  intros
  simp only [Winner, bounded_candidate, masked_candidates_equal pieces erase marker inCut]

theorem marker_floor_preserves_bounded_point (pieces : List (Piece Image))
    (bound cut iid : Nat) (cap system valid : Int)
    (absorbed : MasksAlreadyAbsorbed (den pieces) bound) :
    ∀ event, Winner (withinSystem (den (dropMarkers bound pieces)) cap system) cut cut iid valid event ↔
      Winner (withinSystem (den pieces) cap system) cut cut iid valid event := by
  intros
  simp only [Winner, bounded_candidate, marker_drop_preserves_candidates pieces bound absorbed]

#print axioms reference_event_erases
#print axioms reference_event_time
#print axioms reference_event_key
#print axioms reference_precedence
#print axioms reference_order_trans
#print axioms reference_order_total
#print axioms reference_erase_applies
#print axioms reference_event_covers
#print axioms reference_mask_factors
#print axioms reference_live_factors
#print axioms bounded_candidate
#print axioms bounded_join
#print axioms floor_prune_preserves_winners_in_context
#print axioms reference_candidates_factor
#print axioms reference_winner_sound
#print axioms reference_point_factor
#print axioms erase_refusal_factors
#print axioms masked_removal_preserves_refusal
#print axioms masked_removal_preserves_admitted_point
#print axioms marker_floor_preserves_bounded_point

end RTDB.Repr.Refinement
