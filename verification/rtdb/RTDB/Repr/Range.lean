import RTDB.Repr.Refinement
import RTDB.Repr.Range.Normal
import RTDB.Core.Temporal.Segments

namespace RTDB.Repr.Range

open RTDB.Core.Temporal
open Refinement

def Adjacent (first second : Row Nat Image) : Prop :=
  first.iid = second.iid ∧ first.coord = second.coord ∧ first.value = second.value ∧
    first.system = second.system ∧ first.valid.hi = second.valid.lo ∧
    first.valid.lo ≤ first.valid.hi ∧ second.valid.lo ≤ second.valid.hi

instance [DecidableEq Image] (first second : Row Nat Image) : Decidable (Adjacent first second) := by
  unfold Adjacent
  infer_instance

def combine (first second : Row Nat Image) : Row Nat Image :=
  { first with valid := ⟨first.valid.lo, second.valid.hi⟩ }

def coalesceAcrossPieces [DecidableEq Image] : List (Row Nat Image) → List (Row Nat Image)
  | [] => []
  | first :: remainder =>
    match coalesceAcrossPieces remainder with
    | [] => [first]
    | second :: rest =>
      if Adjacent first second then combine first second :: rest else first :: second :: rest

structure Probe (Image : Type) where
  iid : Nat
  coord : RTDB.Core.Coord
  image : Image
  system : Int
  valid : Int

def Probe.covers (point : Probe Image) (row : Row Nat Image) : Prop :=
  row.iid = point.iid ∧ row.coord = point.coord ∧ row.value = point.image ∧
    row.system.mem point.system ∧ row.valid.mem point.valid

def Probe.observed (point : Probe Image) (rows : List (Row Nat Image)) : Prop :=
  ∃ row ∈ rows, point.covers row

theorem combining_preserves_visible_points {first second : Row Nat Image}
    (adjacent : Adjacent first second) (point : Probe Image) :
    point.covers (combine first second) ↔ point.covers first ∨ point.covers second := by
  obtain ⟨iid, coord, image, system, next, orderedFirst, orderedSecond⟩ := adjacent
  have adjacentSpans := RTDB.Core.Span.adjacent first.valid.lo first.valid.hi
    second.valid.hi point.valid ⟨orderedFirst, next ▸ orderedSecond⟩
  unfold Probe.covers combine
  simp only [← iid, ← coord, ← image, ← system]
  rw [adjacentSpans]
  change _ ∧ _ ∧ _ ∧ _ ∧
    (first.valid.mem point.valid ∨ (RTDB.Core.Span.mk first.valid.hi second.valid.hi).mem point.valid) ↔ _
  rw [next]
  simp only [and_or_left]

private theorem observed_cons (point : Probe Image) (row : Row Nat Image) (rest : List (Row Nat Image)) :
    point.observed (row :: rest) ↔ point.covers row ∨ point.observed rest := by
  simp [Probe.observed, or_and_right, exists_or]

theorem coalescing_preserves_visible_points [DecidableEq Image] (rows : List (Row Nat Image))
    (point : Probe Image) : point.observed (coalesceAcrossPieces rows) ↔ point.observed rows := by
  induction rows with
  | nil => rfl
  | cons first remainder prior =>
    simp only [coalesceAcrossPieces, observed_cons]
    rw [← prior]
    cases coalesceAcrossPieces remainder with
    | nil => simp [Probe.observed]
    | cons second rest =>
      by_cases adjacent : Adjacent first second
      · simp only [adjacent, ite_true, observed_cons, combining_preserves_visible_points adjacent, or_assoc]
      · simp [adjacent, observed_cons]

def rangeOrder (first second : Row Nat Image) : Bool :=
  if first.iid ≠ second.iid then first.iid < second.iid
  else if first.coord.t ≠ second.coord.t then second.coord.t < first.coord.t
  else if first.coord.ord ≠ second.coord.ord then second.coord.ord < first.coord.ord
  else first.valid.lo ≤ second.valid.lo

def normalizeRows [DecidableEq Image] (rows : List (Row Nat Image)) : List (Row Nat Image) :=
  coalesceAcrossPieces (rows.mergeSort rangeOrder)

theorem normalization_preserves_visible_points [DecidableEq Image] (rows : List (Row Nat Image))
    (point : Probe Image) : point.observed (normalizeRows rows) ↔ point.observed rows := by
  rw [normalizeRows, coalescing_preserves_visible_points]
  simp [Probe.observed]

private theorem coalescing_preserves_system_time [DecidableEq Image] (rows : List (Row Nat Image))
    (holds : RTDB.Core.Coord → RTDB.Core.Span → Prop)
    (source : ∀ row ∈ rows, holds row.coord row.system) :
    ∀ row ∈ coalesceAcrossPieces rows, holds row.coord row.system := by
  induction rows with
  | nil => simp [coalesceAcrossPieces]
  | cons first rest smaller =>
    have head := source first (by simp)
    have tail := smaller (fun row member => source row (List.mem_cons_of_mem _ member))
    cases normalized : coalesceAcrossPieces rest with
    | nil =>
      simpa [coalesceAcrossPieces, normalized] using head
    | cons second remaining =>
      by_cases adjacent : Adjacent first second
      · intro row member
        rcases List.mem_cons.mp (by simpa only [coalesceAcrossPieces, normalized, adjacent, ite_true]
          using member : row ∈ combine first second :: remaining) with rfl | inTail
        · exact head
        · exact tail row (normalized.symm ▸ List.mem_cons_of_mem second inTail)
      · simpa [coalesceAcrossPieces, normalized, adjacent, List.forall_mem_cons] using And.intro head tail

private def laterEvents (events : List (RTDB.Core.Temporal.Event Nat Image)) (basis : Basis) (event : RTDB.Core.Temporal.Event Nat Image) :
    List (RTDB.Core.Temporal.Event Nat Image) :=
  ((liveEvents events basis).mergeSort newestFirst).filter
    (fun newer => newer.iid == event.iid && event.earlier newer)

private theorem mem_later_events (events : List (RTDB.Core.Temporal.Event Nat Image)) (basis : Basis) (event newer : RTDB.Core.Temporal.Event Nat Image) :
    newer ∈ laterEvents events basis event ↔
      newer ∈ liveEvents events basis ∧ newer.iid = event.iid ∧ event.earlier newer = true := by
  simp [laterEvents]

private theorem fold_ceiling_after (events : List (RTDB.Core.Temporal.Event Nat Image)) (system valid top : Int) :
    system < events.foldl (fun stop event => if event.covers valid then min stop event.time else stop) top ↔
      system < top ∧ ∀ event ∈ events, event.covers valid = true → system < event.time := by
  induction events generalizing top with
  | nil => simp
  | cons event rest prior =>
    rw [List.foldl_cons, prior, List.forall_mem_cons]
    by_cases hits : event.covers valid = true
    · simp only [hits, ite_true, Int.lt_min, true_implies, and_assoc]
    · simp [hits]

private theorem from_rows_for {event : RTDB.Core.Temporal.Event Nat Image} {later : List (RTDB.Core.Temporal.Event Nat Image)} {row : Row Nat Image}
    (member : row ∈ rowsFor event later) :
    row.iid = event.iid ∧ row.coord = event.coord ∧ ∃ valid, event.op = .put row.value valid := by
  cases operation : event.op with
  | delete | erase | eraseBefore => simp [rowsFor, operation] at member
  | put value span =>
    rw [rowsFor, operation] at member
    obtain ⟨⟨valid, ceiling⟩, _, selected⟩ := List.mem_filterMap.mp member
    simp only [Option.ite_none_right_eq_some, Option.some.injEq] at selected
    obtain ⟨_, rfl⟩ := selected
    exact ⟨rfl, rfl, span, rfl⟩

private theorem put_before_projection (piece : Piece Image) (value : Image) (span : RTDB.Core.Span) :
    (referenceEvent piece).op = .put value span ↔
      piece.event.op = .put value ∧ span = ⟨piece.span.lower, piece.span.upper⟩ := by
  cases op : piece.event.op <;> simp [referenceEvent, op, eq_comm]

def Probe.winningPut (point : Probe Image) (denotation : Den Image) (cut : Nat) (cap : Int) : Prop :=
  ∃ event, (⟨event.prec.system, event.prec.ordinal⟩ : RTDB.Core.Coord) = point.coord ∧
    event.op = .put point.image ∧
    Winner (withinSystem denotation cap point.system) cut cut point.iid point.valid event

theorem range_row_coverage_factors (pieces : List (Piece Image)) (time : Nat → Int) (cut : Nat)
    (seen cap : Int) (point : Probe Image) (aligned : Aligned pieces time)
    (proper : ∀ piece ∈ pieces, piece.span.lower ≤ piece.span.upper)
    (addressable : point.system < RTDB.Core.tMax) :
    point.observed (rows (pieces.map referenceEvent) ⟨time cut, seen, cap⟩) ↔
      point.winningPut (den pieces) cut cap := by
  let events := pieces.map referenceEvent
  let basis : Basis := ⟨time cut, seen, cap⟩
  let factor := reference_candidates_factor pieces time aligned cut point.iid seen cap point.system point.valid
  have candidates (piece : Piece Image) :
      referenceEvent piece ∈ pointCandidates events basis point.iid point.system point.valid ↔
        referenceEvent piece ∈ liveEvents events basis ∧ piece.event.iid = point.iid ∧
        piece.event.prec.system ≤ point.system ∧ (referenceEvent piece).covers point.valid = true := by
    simp [pointCandidates, reference_event_key, reference_event_time, and_assoc]
    exact fun _ _ _ => ⟨of_decide_eq_true, decide_eq_true⟩
  have contributed (event : RTDB.Core.Temporal.Event Nat Image) (row : Row Nat Image) :
      event ∈ liveEvents events basis → row ∈ rowsFor event (laterEvents events basis event) →
        row ∈ rows events basis := by
    intro live output
    exact List.mem_flatMap.mpr ⟨event, List.mem_mergeSort.mpr live, output⟩
  have fromInput (event : RTDB.Core.Temporal.Event Nat Image) :
      event ∈ liveEvents events basis → ∃ piece ∈ pieces, referenceEvent piece = event := by
    intro live
    apply List.mem_map.mp
    exact (List.mem_filter.mp (List.mem_filter.mp live).1).1
  constructor
  · rintro ⟨row, member, iid, coord, image, systemPoint, validPoint⟩
    obtain ⟨source, sourceMember, output⟩ := List.mem_flatMap.mp member
    have live := List.mem_mergeSort.mp sourceMember
    obtain ⟨piece, inPieces, rfl⟩ := fromInput source live
    obtain ⟨rowIid, rowCoord, span, storedOp⟩ := from_rows_for output
    obtain ⟨operation, rfl⟩ := (put_before_projection piece row.value span).mp storedOp
    obtain ⟨covers, begins, ends⟩ := (rowsFor_covers storedOp (proper piece inPieces) _
      point.valid point.system).mp ⟨row, output, validPoint, systemPoint⟩
    have included := (candidates piece).mpr ⟨live, rowIid.symm.trans iid, begins,
      by simp [Event.covers, storedOp, Operation.valid, covers]⟩
    refine ⟨piece.event, rowCoord.symm.trans coord, image ▸ operation,
      (factor piece.event).mp ⟨piece, inPieces, rfl, included⟩, ?_⟩
    intro other candidate higher
    obtain ⟨newer, _, rfl, next⟩ := (factor other).mpr candidate
    obtain ⟨newerLive, newerIid, newerSystem, newerCovers⟩ := (candidates newer).mp next
    have after := (mem_later_events events basis (referenceEvent piece) (referenceEvent newer)).mpr
      ⟨newerLive, newerIid.trans ((candidates piece).mp included).2.1.symm, (reference_precedence _ _).mpr higher⟩
    have tooLate := ((fold_ceiling_after _ _ _ _).mp ends).2 _ after newerCovers
    exact Int.not_lt.mpr newerSystem tooLate
  · rintro ⟨event, coord, op, winning⟩
    obtain ⟨piece, inPieces, rfl, included⟩ := (factor event).mpr winning.1
    obtain ⟨live, iid, begins, covers⟩ := (candidates piece).mp included
    let span : RTDB.Core.Span := ⟨piece.span.lower, piece.span.upper⟩
    have operation : (referenceEvent piece).op = .put point.image span :=
      (put_before_projection piece point.image span).mpr ⟨op, rfl⟩
    have inside : span.mem point.valid := by
      simpa [Event.covers, operation, Operation.valid] using covers
    let later := laterEvents events basis (referenceEvent piece)
    have ends : point.system < sysTo later point.valid := by
      refine (fold_ceiling_after _ _ _ _).mpr ⟨addressable, ?_⟩
      intro next member hits
      obtain ⟨nextLive, same, earlier⟩ := (mem_later_events _ _ _ _).mp member
      apply Int.lt_of_not_ge
      intro tooEarly
      obtain ⟨newer, inInput, rfl⟩ := fromInput next nextLive
      have source := (candidates newer).mpr ⟨nextLive, same.trans iid, tooEarly, hits⟩
      exact winning.2 newer.event ((factor newer.event).mp ⟨newer, inInput, rfl, source⟩)
        ((reference_precedence _ _).mp earlier)
    obtain ⟨row, output, validPoint, systemPoint⟩ :=
      (rowsFor_covers operation (proper piece inPieces) later point.valid point.system).mpr ⟨inside, begins, ends⟩
    obtain ⟨rowIid, rowCoord, _, stored⟩ := from_rows_for output
    have value : row.value = point.image := by rw [operation] at stored; exact (Operation.put.inj stored).1.symm
    exact ⟨row, contributed _ _ live output, rowIid.trans iid, rowCoord.trans coord, value, systemPoint, validPoint⟩

theorem projection_keeps_coverage_inside_window (window : Window) (rows : List (Row Nat Image))
    (point : Probe Image) (validWindow : window.valid.mem point.valid)
    (systemWindow : window.system.mem point.system) :
    point.observed (rows.filterMap (project window)) ↔ point.observed rows := by
  have hit {row : Row Nat Image} (covered : point.covers row) :
      ((row.valid.inter window.valid).nonempty && (row.system.inter window.system).nonempty) = true := by
    have valid := RTDB.Core.Span.mem_inter.mpr ⟨covered.2.2.2.2, validWindow⟩
    have system := RTDB.Core.Span.mem_inter.mpr ⟨covered.2.2.2.1, systemWindow⟩
    rw [Bool.and_eq_true]
    exact ⟨decide_eq_true (Int.lt_of_le_of_lt valid.1 valid.2),
      decide_eq_true (Int.lt_of_le_of_lt system.1 system.2)⟩
  have clamp (row : Row Nat Image) :
      point.covers { row with valid := row.valid.inter window.valid } ↔ point.covers row := by
    simp only [Probe.covers, RTDB.Core.Span.mem_inter, validWindow, and_true]
  constructor
  · rintro ⟨output, member, covered⟩
    obtain ⟨row, input, projected⟩ := List.mem_filterMap.mp member
    by_cases keep : ((row.valid.inter window.valid).nonempty &&
        (row.system.inter window.system).nonempty) = true
    · simp only [project, keep, ite_true, Option.some.injEq] at projected
      by_cases clipped : window.clampValid
      · simp [clipped] at projected
        exact ⟨row, input, (clamp row).mp (projected.symm ▸ covered)⟩
      · simp [clipped] at projected
        exact ⟨row, input, projected.symm ▸ covered⟩
    · simp [project, keep] at projected
  · rintro ⟨row, input, covered⟩
    unfold Probe.observed
    by_cases clipped : window.clampValid
    · refine ⟨{ row with valid := row.valid.inter window.valid }, ?_, (clamp row).mpr covered⟩
      exact List.mem_filterMap.mpr ⟨row, input, by simp [project, hit covered, clipped]⟩
    · exact ⟨row, List.mem_filterMap.mpr
        ⟨row, input, by simp [project, hit covered, clipped]⟩, covered⟩

def answerPieces [DecidableEq Image] (pieces : List (Piece Image)) (basis : Basis)
    (meets : Nat → Bool) (window : Window) : Except Refusal (List (Row Nat Image)) :=
  let events := pieces.map referenceEvent
  if events.any (erasureTouches basis meets) then .error .erasedUnderView
  else .ok ((normalizeRows (rows events basis)).filterMap (project window))

private theorem fold_ceiling_bound (events : List (RTDB.Core.Temporal.Event Nat Image))
    (valid cap top : Int) (bounded : top ≤ RTDB.Core.tMax)
    (shape : top < cap ∨ top = RTDB.Core.tMax)
    (beforeCap : ∀ event ∈ events, event.time < cap) :
    let ceiling := events.foldl (fun stop event => if event.covers valid then min stop event.time else stop) top
    ceiling ≤ RTDB.Core.tMax ∧ (ceiling < cap ∨ ceiling = RTDB.Core.tMax) := by
  induction events generalizing top with
  | nil => exact ⟨bounded, shape⟩
  | cons event rest prior =>
    have later (next : RTDB.Core.Temporal.Event Nat Image) (member : next ∈ rest) :=
      beforeCap next (List.mem_cons_of_mem _ member)
    simp only [List.foldl_cons]
    by_cases covers : event.covers valid = true
    · simp only [covers, ↓reduceIte]
      exact prior _ (Int.le_trans (Int.min_le_left ..) bounded)
        (Or.inl (Int.lt_of_le_of_lt (Int.min_le_right ..) (beforeCap event (by simp)))) later
    · simp only [covers]
      exact prior top bounded shape later

private theorem answered_rows_keep_system_time [DecidableEq Image] (pieces : List (Piece Image)) (basis : Basis)
    (meets : Nat → Bool) (window : Window) (output : List (Row Nat Image))
    (proper : ∀ piece ∈ pieces, piece.span.lower ≤ piece.span.upper)
    (answered : answerPieces pieces basis meets window = .ok output) :
    ∀ row ∈ output, row.system.lo = row.coord.t ∧ row.system.lo < row.system.hi ∧
      row.system.hi ≤ RTDB.Core.tMax ∧ (row.system.hi < basis.cap ∨ row.system.hi = RTDB.Core.tMax) := by
  let events := pieces.map referenceEvent
  let holds (coord : RTDB.Core.Coord) (system : RTDB.Core.Span) :=
    system.lo = coord.t ∧ system.lo < system.hi ∧ system.hi ≤ RTDB.Core.tMax ∧
      (system.hi < basis.cap ∨ system.hi = RTDB.Core.tMax)
  have generated (row : Row Nat Image) (member : row ∈ rows events basis) : holds row.coord row.system := by
    obtain ⟨event, source, produced⟩ := List.mem_flatMap.mp member
    have live := List.mem_mergeSort.mp source
    obtain ⟨piece, inPieces, rfl⟩ := List.mem_map.mp (List.mem_filter.mp (List.mem_filter.mp live).1).1
    let later := laterEvents events basis (referenceEvent piece)
    change row ∈ rowsFor (referenceEvent piece) later at produced
    obtain ⟨_, _, span, operation⟩ := from_rows_for produced
    have spanProper : span.lo ≤ span.hi := by
      rw [((put_before_projection piece row.value span).mp operation).2]
      exact proper piece inPieces
    rw [rowsFor, operation] at produced
    obtain ⟨⟨cell, ceiling⟩, included, kept⟩ := List.mem_filterMap.mp produced
    simp only [Option.ite_none_right_eq_some, Option.some.injEq] at kept
    obtain ⟨nonempty, keptRow⟩ := kept
    have covers : cell.mem cell.lo :=
      ⟨Int.le_refl _, (canonicalCeiling_normal span later).2 _ included⟩
    have computed := ((canonicalCeiling_spec spanProper later cell.lo ceiling).mp
      ⟨cell, included, covers⟩).2
    have beforeCap (next : RTDB.Core.Temporal.Event Nat Image) (member : next ∈ later) :
        next.time < basis.cap := by
      have selected := ((mem_later_events events basis _ next).mp member).1
      have checks := (List.mem_filter.mp selected).2
      simp only [liveIn, Bool.and_eq_true, Bool.not_eq_true'] at checks
      simpa [gated, checks.1.2] using checks.1.1
    have ends := fold_ceiling_bound later cell.lo basis.cap RTDB.Core.tMax
      (Int.le_refl _) (Or.inr rfl) beforeCap
    change sysTo later cell.lo ≤ RTDB.Core.tMax ∧
      (sysTo later cell.lo < basis.cap ∨ sysTo later cell.lo = RTDB.Core.tMax) at ends
    rw [← keptRow]
    exact ⟨rfl, nonempty, computed ▸ ends⟩
  have normalized : ∀ row ∈ normalizeRows (rows events basis), holds row.coord row.system :=
    coalescing_preserves_system_time _ holds
      (fun row member => generated row (List.mem_mergeSort.mp member))
  intro row member
  change (if events.any (erasureTouches basis meets) then Except.error Refusal.erasedUnderView
    else Except.ok ((normalizeRows (rows events basis)).filterMap (project window))) =
      Except.ok output at answered
  by_cases erased : events.any (erasureTouches basis meets) = true
  · simp [erased] at answered
  · have equal : (normalizeRows (rows events basis)).filterMap (project window) = output := by
      simpa [erased] using answered
    obtain ⟨source, included, selected⟩ := List.mem_filterMap.mp (equal.symm ▸ member)
    have before := normalized source included
    simp only [project, Option.ite_none_right_eq_some, Option.some.injEq] at selected
    obtain ⟨_, rfl⟩ := selected
    cases window.clampValid <;> exact before

theorem range_answer_factors [DecidableEq Image] (pieces : List (Piece Image)) (time : Nat → Int)
    (cut seen : Nat) (cap : Int) (meets : Nat → Bool) (window : Window) (point : Probe Image)
    (aligned : Aligned pieces time) (proper : ∀ piece ∈ pieces, piece.span.lower ≤ piece.span.upper)
    (addressable : point.system < RTDB.Core.tMax)
    (validWindow : window.valid.mem point.valid) (systemWindow : window.system.mem point.system) :
    let result := answerPieces pieces ⟨time cut, time seen, cap⟩ meets window
    let refusal := ∃ iid, meets iid = true ∧ ErasedUnderView (den pieces) cut seen iid
    (result = .error .erasedUnderView ↔ refusal) ∧
      ((∃ output, result = .ok output ∧ point.observed output) ↔
        ¬ refusal ∧ point.winningPut (den pieces) cut cap) := by
  let basis : Basis := ⟨time cut, time seen, cap⟩
  let events := pieces.map referenceEvent
  have refusal : events.any (erasureTouches basis meets) = true ↔
      ∃ iid, meets iid = true ∧ ErasedUnderView (den pieces) cut seen iid := by
    rw [← erase_refusal_factors pieces time aligned cut seen cap meets]
    simp [RTDB.Core.Temporal.Erased, events, basis, List.any_eq_true, erasureTouches, and_assoc]
    exact ⟨fun ⟨piece, member, touches⟩ => ⟨referenceEvent piece, ⟨piece, member, rfl⟩, touches⟩,
      fun ⟨_, ⟨piece, member, rfl⟩, touches⟩ => ⟨piece, member, touches⟩⟩
  have factor : point.observed ((normalizeRows (rows events basis)).filterMap (project window)) ↔
      point.winningPut (den pieces) cut cap :=
    (projection_keeps_coverage_inside_window window _ point validWindow systemWindow).trans
      ((normalization_preserves_visible_points _ point).trans
        (range_row_coverage_factors pieces time cut (time seen) cap point aligned proper addressable))
  by_cases erased : events.any (erasureTouches basis meets) = true
  · simp [answerPieces, show (pieces.map referenceEvent).any (erasureTouches basis meets) = true from erased,
      show ∃ iid, meets iid = true ∧ ErasedUnderView (den pieces) cut seen iid from refusal.mp erased, basis]
  · have clear : ¬ ∃ iid, meets iid = true ∧ ErasedUnderView (den pieces) cut seen iid :=
      fun witness => erased (refusal.mpr witness)
    simp [answerPieces, show ¬ (pieces.map referenceEvent).any (erasureTouches basis meets) = true from erased,
      clear, factor, basis, events]

structure Version (Image : Type) where
  iid : Nat
  coord : RTDB.Core.Coord
  image : Image

def Version.matches (version : Version Image) (row : Row Nat Image) : Prop :=
  row.iid = version.iid ∧ row.coord = version.coord ∧ row.value = version.image

instance [DecidableEq Image] (version : Version Image) (row : Row Nat Image) :
    Decidable (version.matches row) := by
  unfold Version.matches
  infer_instance

def Version.segments [DecidableEq Image] (version : Version Image) (rows : List (Row Nat Image)) :
    List Segment :=
  rows.filterMap fun row => if version.matches row then some (row.valid, row.system.hi) else none

def Version.probe (version : Version Image) (valid system : Int) : Probe Image :=
  ⟨version.iid, version.coord, version.image, system, valid⟩

theorem answered_version_uses_system_time [DecidableEq Image] (pieces : List (Piece Image)) (basis : Basis)
    (meets : Nat → Bool) (window : Window) (output : List (Row Nat Image)) (version : Version Image)
    (proper : ∀ piece ∈ pieces, piece.span.lower ≤ piece.span.upper)
    (answered : answerPieces pieces basis meets window = .ok output) :
    (∀ row ∈ output, version.matches row → row.system.lo = version.coord.t) ∧
      CeilingsAtCut (version.segments output) version.coord.t basis.cap RTDB.Core.tMax := by
  have metadata := answered_rows_keep_system_time pieces basis meets window output proper answered
  have starts (row : Row Nat Image) (member : row ∈ output) (matching : version.matches row) :
      row.system.lo = version.coord.t :=
    (metadata row member).1.trans (congrArg RTDB.Core.Coord.t matching.2.1)
  refine ⟨starts, ?_⟩
  rintro valid ceiling ⟨span, segment, _⟩
  obtain ⟨row, member, selected⟩ := List.mem_filterMap.mp segment
  simp only [Option.ite_none_right_eq_some, Option.some.injEq, Prod.mk.injEq] at selected
  obtain ⟨matching, _, rfl⟩ := selected
  obtain ⟨_, nonempty, upper, shape⟩ := metadata row member
  exact ⟨starts row member matching ▸ nonempty, upper, shape⟩

#print axioms answered_version_uses_system_time

theorem version_segments_observe [DecidableEq Image] (version : Version Image)
    (rows : List (Row Nat Image)) (base valid system : Int) (afterBase : base ≤ system)
    (starts : ∀ row ∈ rows, version.matches row → row.system.lo = base) :
    presentAt (version.segments rows) valid system ↔ (version.probe valid system).observed rows := by
  unfold presentAt covered Probe.observed
  constructor
  · rintro ⟨ceiling, ⟨validity, segment, validAt⟩, beforeEnd⟩
    obtain ⟨row, member, selected⟩ := List.mem_filterMap.mp segment
    simp only [Option.ite_none_right_eq_some, Option.some.injEq, Prod.mk.injEq] at selected
    obtain ⟨matching, rfl, rfl⟩ := selected
    have atSystem : row.system.mem system := ⟨(starts row member matching).symm ▸ afterBase, beforeEnd⟩
    exact ⟨row, member, matching.1, matching.2.1, matching.2.2, atSystem, validAt⟩
  · rintro ⟨row, member, iid, coord, image, systemAt, validAt⟩
    refine ⟨row.system.hi, ⟨row.valid, ?_, validAt⟩, systemAt.2⟩
    exact List.mem_filterMap.mpr ⟨row, member, ite_eq_left (show version.matches row from ⟨iid, coord, image⟩)⟩

theorem canonical_answer_versions_are_determined_by_points [DecidableEq Image]
    (version : Version Image) (left right : List (Row Nat Image)) (base cap top : Int)
    (visible : base < cap)
    (leftStart : ∀ row ∈ left, version.matches row → row.system.lo = base)
    (rightStart : ∀ row ∈ right, version.matches row → row.system.lo = base)
    (leftNormal : Canonical (version.segments left)) (rightNormal : Canonical (version.segments right))
    (leftEnds : CeilingsAtCut (version.segments left) base cap top)
    (rightEnds : CeilingsAtCut (version.segments right) base cap top)
    (same : ∀ valid system, base ≤ system → system < cap →
      ((version.probe valid system).observed left ↔ (version.probe valid system).observed right)) :
    version.segments left = version.segments right := by
  apply canonical_segments_are_determined_by_admitted_points _ _ base cap top visible
    leftNormal rightNormal leftEnds rightEnds
  intro valid system lower upper
  rw [version_segments_observe version left base valid system lower leftStart,
    version_segments_observe version right base valid system lower rightStart]
  exact same valid system lower upper

private def historyEvent : RTDB.Repr.Event Nat := ⟨7, 1, ⟨10, 0⟩, ⟨0, 4⟩, .put 9⟩

private def whole : Piece Nat where
  event := historyEvent
  span := ⟨0, 4⟩
  withinEvent := by intro _; unfold Span.encloses; decide
  eraseAll := by decide

private def left : Piece Nat where
  event := historyEvent
  span := ⟨0, 2⟩
  withinEvent := by intro _; unfold Span.encloses; decide
  eraseAll := by decide

private def right : Piece Nat where
  event := historyEvent
  span := ⟨2, 4⟩
  withinEvent := by intro _; unfold Span.encloses; decide
  eraseAll := by decide

private theorem split_write_has_same_denotation : den [whole] = den [left, right] := by
  have covered (valid : Int) :
      whole.span.contains valid ↔ left.span.contains valid ∨ right.span.contains valid := by
    change (0 ≤ valid ∧ valid < 4) ↔ (0 ≤ valid ∧ valid < 2) ∨ (2 ≤ valid ∧ valid < 4)
    omega
  unfold den
  congr
  · funext event
    apply propext
    simp [whole, left, right]
  · funext valid event
    apply propext
    have same := covered valid
    simp only [List.mem_cons, List.not_mem_nil, or_false] at *
    constructor
    · rintro ⟨write, _, rfl, key, inside⟩
      rcases same.mp inside with inLeft | inRight
      · exact ⟨write, left, Or.inl rfl, key, inLeft⟩
      · exact ⟨write, right, Or.inr rfl, key, inRight⟩
    · rintro ⟨write, _, rfl | rfl, key, inside⟩
      · exact ⟨write, whole, rfl, key, same.mpr (Or.inl inside)⟩
      · exact ⟨write, whole, rfl, key, same.mpr (Or.inr inside)⟩

theorem range_rows_require_cross_piece_coalescence :
    den [whole] = den [left, right] ∧
      (rows ([whole].map referenceEvent) ⟨10, 10, 11⟩).length = 1 ∧
      (rows ([left, right].map referenceEvent) ⟨10, 10, 11⟩).length = 2 := by
  exact ⟨split_write_has_same_denotation, by cbv, by cbv⟩

theorem split_write_coalesces_to_the_original_range :
    normalizeRows (rows ([right, left].map referenceEvent) ⟨10, 10, 11⟩) =
      rows ([whole].map referenceEvent) ⟨10, 10, 11⟩ := by
  cbv

private def narrowUnclamped : Window := ⟨⟨0, 1⟩, ⟨10, 11⟩, false⟩

theorem split_write_preserves_the_unclamped_valid_period :
    answerPieces [right, left] ⟨10, 10, 11⟩ (fun _ => true) narrowUnclamped =
      answerPieces [whole] ⟨10, 10, 11⟩ (fun _ => true) narrowUnclamped := by
  cbv

theorem projecting_first_loses_the_unclamped_valid_end :
    normalizeRows ((rows ([right, left].map referenceEvent) ⟨10, 10, 11⟩).filterMap
        (project narrowUnclamped)) ≠
      (normalizeRows (rows ([right, left].map referenceEvent) ⟨10, 10, 11⟩)).filterMap
        (project narrowUnclamped) := by
  intro identical
  have endpoints := congrArg (List.map fun row : Row Nat Nat => row.valid.hi) identical
  cbv at endpoints <;> simp at endpoints

#print axioms combining_preserves_visible_points
#print axioms coalescing_preserves_visible_points
#print axioms normalization_preserves_visible_points
#print axioms range_row_coverage_factors
#print axioms projection_keeps_coverage_inside_window
#print axioms range_answer_factors
#print axioms version_segments_observe
#print axioms canonical_answer_versions_are_determined_by_points
#print axioms range_rows_require_cross_piece_coalescence
#print axioms split_write_coalesces_to_the_original_range
#print axioms split_write_preserves_the_unclamped_valid_period
#print axioms projecting_first_loses_the_unclamped_valid_end

end RTDB.Repr.Range
