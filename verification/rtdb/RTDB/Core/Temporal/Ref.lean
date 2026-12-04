import RTDB.Core.Temporal.Basis
import RTDB.Core.Temporal.Segments

namespace RTDB.Core.Temporal

open RTDB.Core (tMax)
open Segments

inductive Operation (Value : Type) where
  | put (value : Value) (valid : Span)
  | delete (valid : Span)
  | erase
  | eraseBefore (bound : Int)
  deriving DecidableEq, Repr

def Operation.valid : Operation Value → Option Span
  | .put _ valid | .delete valid => some valid
  | .erase | .eraseBefore _ => none

def Operation.isErase : Operation Value → Bool
  | .erase | .eraseBefore _ => true
  | _ => false

def Operation.erasesAt (op : Operation Value) (time : Int) : Bool :=
  match op with
  | .erase => true
  | .eraseBefore bound => time < bound
  | .put .. | .delete _ => false

theorem Operation.erasesAt_downward (op : Operation Value) (earlier : old ≤ recent)
    (erased : op.erasesAt recent = true) : op.erasesAt old = true := by
  cases op <;> simp [Operation.erasesAt] at * <;> omega

structure Event (Key Value : Type) where
  iid : Key
  coord : Coord
  op : Operation Value
  deriving DecidableEq, Repr

def Event.time (event : Event Key Value) : Int := event.coord.t

def Event.ordinal (event : Event Key Value) : Nat := event.coord.ord

def Event.earlier (old new : Event Key Value) : Bool :=
  old.time < new.time || (old.time == new.time && old.ordinal < new.ordinal)

def inCut (basis : Basis) (event : Event Key Value) : Bool :=
  event.time ≤ basis.cut

def gated (basis : Basis) (event : Event Key Value) : Bool :=
  event.op.isErase || event.time < basis.cap

def erases [DecidableEq Key] (eraser event : Event Key Value) : Bool :=
  eraser.iid == event.iid && event.earlier eraser && eraser.op.erasesAt event.time

def admittedMask [DecidableEq Key] (basis : Basis) (eraser event : Event Key Value) : Bool :=
  eraser.time ≤ basis.seen && erases eraser event

def capturedHistory [DecidableEq Key] (events : List (Event Key Value)) (basis : Basis) :
    List (Event Key Value) :=
  events.filter fun event => event.op.isErase || !(events.any (admittedMask basis · event))

theorem captured_non_erase_iff [DecidableEq Key] (events : List (Event Key Value)) (basis : Basis)
    (event : Event Key Value) (ordinary : event.op.isErase = false) :
    event ∈ capturedHistory events basis ↔ event ∈ events ∧
      ∀ erase ∈ events, admittedMask basis erase event = false := by
  simp [capturedHistory, ordinary, List.any_eq_false]

theorem captured_erase_preserves_a_same_time_later_ordinal [DecidableEq Key]
    (basis : Basis) (eraser event : Event Key Value) (time : event.time = eraser.time)
    (after : eraser.ordinal < event.ordinal) : admittedMask basis eraser event = false := by
  simp [admittedMask, erases, Event.earlier, time, Nat.not_lt_of_ge (Nat.le_of_lt after)]

def liveIn [DecidableEq Key] (throughCut : List (Event Key Value)) (basis : Basis)
    (event : Event Key Value) : Bool :=
  gated basis event && !event.op.isErase && !(throughCut.any (erases · event))

def liveEvents [DecidableEq Key] (events : List (Event Key Value)) (basis : Basis) :
    List (Event Key Value) :=
  let throughCut := events.filter (inCut basis)
  throughCut.filter (liveIn throughCut basis)

def atAdmission (basis : Basis) (event : Event Key Value) : Bool :=
  event.time ≤ basis.seen && (event.op.isErase || inCut basis event)

def liveAdmitted [DecidableEq Key] (events : List (Event Key Value)) (basis : Basis) :
    List (Event Key Value) :=
  let observed := events.filter (atAdmission basis)
  observed.filter (liveIn observed basis)

theorem live_admitted_ordinary_iff [DecidableEq Key] (events : List (Event Key Value))
    (basis : Basis) (event : Event Key Value) (ordinary : event.op.isErase = false) :
    event ∈ liveAdmitted events basis ↔ event ∈ capturedHistory events basis ∧
      event.time ≤ basis.seen ∧ event.time ≤ basis.cut ∧ event.time < basis.cap := by
  have sameErases : (events.filter (atAdmission basis)).any (erases · event) =
      events.any (admittedMask basis · event) := by
    rw [List.any_filter]
    congr 1
    funext marker
    cases operation : marker.op <;>
      simp [atAdmission, admittedMask, erases, operation, Operation.erasesAt, Operation.isErase,
        Bool.and_assoc, Bool.and_left_comm, Bool.and_comm]
  simp [liveAdmitted, sameErases, liveIn, atAdmission, gated, ordinary, inCut,
    captured_non_erase_iff events basis event ordinary, List.any_eq_false, and_assoc, and_left_comm, and_comm]

def newestFirst [Ord Key] (left right : Event Key Value) : Bool :=
  match compare left.iid right.iid with
  | .lt => true
  | .gt => false
  | .eq => !(left.earlier right)

def Event.covers (event : Event Key Value) (t : Int) : Bool :=
  event.op.valid.any fun span => decide (span.mem t)

def winner [DecidableEq Key] [Ord Key] (events : List (Event Key Value))
    (basis : Basis) (iid : Key) (system valid : Int) : Option (Event Key Value) :=
  let candidates := (liveEvents events basis).filter fun event =>
    event.iid == iid && event.time ≤ system && event.covers valid
  (candidates.mergeSort newestFirst).head?

def sysTo (later : List (Event Key Value)) (valid : Int) : Int :=
  later.foldl (fun ceiling event => if event.covers valid then min ceiling event.time else ceiling) tMax

private def cellBounds (valid : Span) (later : List (Event Key Value)) : List Int :=
  let bounds := later.filterMap fun event => event.op.valid.map (·.inter valid)
  let ends := bounds.flatMap fun span => [span.lo, span.hi]
  valid.lo :: valid.hi :: ends.filter (fun t => valid.lo < t && t < valid.hi)

private def cells (valid : Span) (later : List (Event Key Value)) : List Span :=
  adjacentCells (cellBounds valid later).mergeSort

private theorem cellsOrdered (valid : Span) (later : List (Event Key Value)) :
    (cells valid later).Pairwise (fun left right => left.hi ≤ right.lo) :=
  adjacentCellsOrdered _ (boundsOrdered _)

private theorem cellsProper {valid : Span} {later : List (Event Key Value)} {cell : Span}
    (member : cell ∈ cells valid later) : cell.lo < cell.hi :=
  (adjacentCellShape member).2.2

private theorem cellBoundsWithin {valid : Span} {later : List (Event Key Value)} {bound : Int}
    (proper : valid.lo ≤ valid.hi) (member : bound ∈ cellBounds valid later) :
    valid.lo ≤ bound ∧ bound ≤ valid.hi := by
  unfold cellBounds at member
  rcases List.mem_cons.mp member with rfl | remaining
  · exact ⟨Int.le_refl _, proper⟩
  · rcases List.mem_cons.mp remaining with rfl | middle
    · exact ⟨proper, Int.le_refl _⟩
    · have interior := (List.mem_filter.mp middle).2
      have sides : valid.lo < bound ∧ bound < valid.hi := by simpa using interior
      exact ⟨Int.le_of_lt sides.1, Int.le_of_lt sides.2⟩

private theorem cells_cover {valid : Span} {later : List (Event Key Value)} (point : Int)
    (proper : valid.lo ≤ valid.hi) :
    (∃ span ∈ cells valid later, span.mem point) ↔ valid.mem point := by
  constructor
  · rintro ⟨span, member, inside⟩
    obtain ⟨left, right, _⟩ := adjacentCellShape member
    exact ⟨Int.le_trans (cellBoundsWithin proper (List.mem_mergeSort.mp left)).1 inside.1,
      Int.lt_of_lt_of_le inside.2 (cellBoundsWithin proper (List.mem_mergeSort.mp right)).2⟩
  · intro inside
    apply adjacentCellCovers point _ (boundsOrdered _)
    · exact ⟨valid.lo, List.mem_mergeSort.mpr (by simp [cellBounds]), inside.1⟩
    · exact ⟨valid.hi, List.mem_mergeSort.mpr (by simp [cellBounds]), inside.2⟩

private theorem cellImpliesValid {valid : Span} {later : List (Event Key Value)} {cell : Span}
    {point : Int}
    (proper : valid.lo ≤ valid.hi) (member : cell ∈ cells valid later) (inside : cell.mem point) :
    valid.mem point :=
  (cells_cover point proper).mp ⟨cell, member, inside⟩

private theorem clippedBoundaryOutsideCell {valid other cell : Span}
    {later : List (Event Key Value)} {event : Event Key Value}
    (proper : valid.lo ≤ valid.hi) (member : cell ∈ cells valid later)
    (eventIn : event ∈ later) (eventSpan : event.op.valid = some other)
    (endpoint : Int) (isEnd : endpoint ∈ [(other.inter valid).lo, (other.inter valid).hi]) :
    endpoint ≤ cell.lo ∨ cell.hi ≤ endpoint := by
  obtain ⟨loIn, hiIn, _⟩ := adjacentCellShape member
  by_cases left : endpoint ≤ valid.lo
  · exact Or.inl (Int.le_trans left (cellBoundsWithin proper (List.mem_mergeSort.mp loIn)).1)
  by_cases right : valid.hi ≤ endpoint
  · exact Or.inr (Int.le_trans (cellBoundsWithin proper (List.mem_mergeSort.mp hiIn)).2 right)
  have inIntersection : other.inter valid ∈ later.filterMap
      (fun event => event.op.valid.map (·.inter valid)) :=
    List.mem_filterMap.mpr ⟨event, eventIn, by simp [eventSpan]⟩
  have inBounds : endpoint ∈ cellBounds valid later := by
    unfold cellBounds
    apply List.mem_cons_of_mem _ (List.mem_cons_of_mem _ _)
    apply List.mem_filter.mpr
    refine ⟨List.mem_flatMap.mpr ⟨other.inter valid, inIntersection, isEnd⟩, ?_⟩
    simp [Int.not_le.mp left, Int.not_le.mp right]
  exact adjacentCellExcludesInterior (boundsOrdered _) member (List.mem_mergeSort.mpr inBounds)

private theorem coversConstantInCell {valid cell : Span} {later : List (Event Key Value)}
    {event : Event Key Value} (proper : valid.lo ≤ valid.hi) (member : cell ∈ cells valid later)
    (eventIn : event ∈ later) (point : Int) (inside : cell.mem point) :
    event.covers cell.lo = event.covers point := by
  cases eventSpan : event.op.valid with
  | none => simp [Event.covers, eventSpan]
  | some other =>
    have cellStart : cell.mem cell.lo := ⟨Int.le_refl _, cellsProper member⟩
    have left := clippedBoundaryOutsideCell proper member eventIn eventSpan (other.inter valid).lo (by simp)
    have right := clippedBoundaryOutsideCell proper member eventIn eventSpan (other.inter valid).hi (by simp)
    have contained (position : Int) (inCell : cell.mem position) :
        other.mem position ↔ (other.inter valid).mem position := by
      rw [Span.mem_inter, and_iff_left (cellImpliesValid proper member inCell)]
    simp only [Event.covers, eventSpan, Option.any_some, decide_eq_decide]
    rw [contained cell.lo cellStart, contained point inside]
    constructor
    · intro atStart
      refine ⟨Int.le_trans atStart.1 inside.1, ?_⟩
      rcases right with endsBefore | endsAfter
      · exact False.elim (Int.not_lt.mpr endsBefore atStart.2)
      · exact Int.lt_of_lt_of_le inside.2 endsAfter
    · intro atPoint
      refine ⟨?_, Int.lt_of_le_of_lt inside.1 atPoint.2⟩
      rcases left with startsBefore | startsAfter
      · exact startsBefore
      · exact False.elim (Int.not_lt.mpr (Int.le_trans startsAfter atPoint.1) inside.2)

private theorem foldlCeilingConstant (later : List (Event Key Value)) (initial first second : Int)
    (same : ∀ event ∈ later, event.covers first = event.covers second) :
    later.foldl (fun ceiling event => if event.covers first then min ceiling event.time else ceiling) initial =
      later.foldl (fun ceiling event => if event.covers second then min ceiling event.time else ceiling) initial := by
  induction later generalizing initial with
  | nil => rfl
  | cons event remaining ih =>
    simp only [List.foldl_cons, same event (by simp)]
    apply ih
    intro next inTail
    exact same next (List.mem_cons_of_mem _ inTail)

private theorem sysToConstantInCell {valid cell : Span} {later : List (Event Key Value)}
    (proper : valid.lo ≤ valid.hi) (member : cell ∈ cells valid later)
    (point : Int) (inside : cell.mem point) :
    sysTo later cell.lo = sysTo later point :=
  foldlCeilingConstant later tMax cell.lo point (fun _ eventIn =>
    coversConstantInCell proper member eventIn point inside)

private def ceilingSegments (valid : Span) (later : List (Event Key Value)) : List (Span × Int) :=
  (cells valid later).map (fun cell => (cell, sysTo later cell.lo))

private theorem ceilingSegmentsOrdered (valid : Span) (later : List (Event Key Value)) :
    (ceilingSegments valid later).Pairwise (fun left right => left.1.hi ≤ right.1.lo) :=
  (cellsOrdered valid later).map _ (fun _ _ h => h)

private theorem ceilingSegmentsProper {valid : Span} {later : List (Event Key Value)}
    (cell : Span × Int) (member : cell ∈ ceilingSegments valid later) : cell.1.lo < cell.1.hi := by
  obtain ⟨span, included, rfl⟩ := List.mem_map.mp member
  exact cellsProper included

def canonicalCeiling (valid : Span) (later : List (Event Key Value)) : List (Span × Int) :=
  coalesce (ceilingSegments valid later)

theorem canonicalCeiling_normal (valid : Span) (later : List (Event Key Value)) :
    (canonicalCeiling valid later).Pairwise
      (fun left right => left.1.hi ≤ right.1.lo ∧
        (left.1.hi = right.1.lo → left.2 ≠ right.2)) ∧
      ∀ cell ∈ canonicalCeiling valid later, cell.1.lo < cell.1.hi :=
  coalesceNormal _ (ceilingSegmentsOrdered valid later) ceilingSegmentsProper

theorem canonicalCeiling_spec {valid : Span} (proper : valid.lo ≤ valid.hi)
    (later : List (Event Key Value)) (point limit : Int) :
    covered point limit (canonicalCeiling valid later) ↔
      valid.mem point ∧ sysTo later point = limit := by
  let segments := ceilingSegments valid later
  rw [canonicalCeiling, coalesceCovered segments (ceilingSegmentsOrdered valid later) ceilingSegmentsProper]
  constructor
  · rintro ⟨span, included, inside⟩
    obtain ⟨cell, cellIn, sameSegment⟩ := List.mem_map.mp included
    change (cell, sysTo later cell.lo) = (span, limit) at sameSegment
    obtain ⟨rfl, ceilingEq⟩ := Prod.mk.inj sameSegment
    exact ⟨cellImpliesValid proper cellIn inside,
      (sysToConstantInCell proper cellIn point inside).symm.trans ceilingEq⟩
  · rintro ⟨inside, ceilingEq⟩
    obtain ⟨cell, cellIn, cellPoint⟩ := (cells_cover point proper).mpr inside
    have same := sysToConstantInCell proper cellIn point cellPoint
    exact ⟨cell, List.mem_map.mpr ⟨cell, cellIn,
      Prod.ext rfl (same.trans ceilingEq)⟩, cellPoint⟩

def rowsFor (event : Event Key Value) (later : List (Event Key Value)) :
    List (Row Key Value) :=
  match event.op with
  | .put value valid =>
    let runs := canonicalCeiling valid later
    runs.filterMap fun (cell, ceiling) =>
      if event.time < ceiling then
        some ⟨event.iid, event.coord, value, cell, ⟨event.time, ceiling⟩⟩
      else
        none
  | .delete _ | .erase | .eraseBefore _ => []

theorem rowsFor_canonical (event : Event Key Value) (later : List (Event Key Value)) :
    (rowsFor event later).Pairwise (fun left right =>
      left.valid.hi ≤ right.valid.lo ∧
        (left.valid.hi = right.valid.lo → left.system.hi ≠ right.system.hi)) := by
  cases operation : event.op with
  | delete | erase | eraseBefore => simp [rowsFor, operation]
  | put value valid =>
    rw [rowsFor, operation]
    apply (canonicalCeiling_normal valid later).1.filterMap
    rintro ⟨left, leftCeiling⟩ ⟨right, rightCeiling⟩ normal leftRow leftKept rightRow rightKept
    simp only [Option.ite_none_right_eq_some, Option.some.injEq] at leftKept rightKept
    obtain ⟨_, rfl⟩ := leftKept
    obtain ⟨_, rfl⟩ := rightKept
    exact normal

theorem rowsFor_covers {event : Event Key Value} {value : Value} {valid : Span}
    (operation : event.op = .put value valid) (proper : valid.lo ≤ valid.hi)
    (later : List (Event Key Value)) (point system : Int) :
    (∃ row ∈ rowsFor event later, row.valid.mem point ∧ row.system.mem system) ↔
      valid.mem point ∧ event.time ≤ system ∧ system < sysTo later point := by
  rw [rowsFor, operation]
  constructor
  · rintro ⟨row, member, validPoint, systemPoint⟩
    obtain ⟨⟨span, ceiling⟩, included, selection⟩ := List.mem_filterMap.mp member
    simp only [Option.ite_none_right_eq_some, Option.some.injEq] at selection
    obtain ⟨_, rfl⟩ := selection
    obtain ⟨inside, sameCeiling⟩ :=
      (canonicalCeiling_spec proper later point ceiling).mp ⟨span, included, validPoint⟩
    exact ⟨inside, systemPoint.1, sameCeiling ▸ systemPoint.2⟩
  · rintro ⟨validPoint, systemStart, systemEnd⟩
    obtain ⟨span, spanIn, spanPoint⟩ :=
      (canonicalCeiling_spec proper later point (sysTo later point)).mpr ⟨validPoint, rfl⟩
    refine ⟨⟨event.iid, event.coord, value, span, ⟨event.time, sysTo later point⟩⟩,
      List.mem_filterMap.mpr ⟨(span, sysTo later point), spanIn, ?_⟩,
      spanPoint, systemStart, systemEnd⟩
    simp [Int.lt_of_le_of_lt systemStart systemEnd]

def rows [DecidableEq Key] [Ord Key] (events : List (Event Key Value)) (basis : Basis) :
    List (Row Key Value) :=
  let live := (liveEvents events basis).mergeSort newestFirst
  live.flatMap fun event =>
    rowsFor event (live.filter fun candidate => candidate.iid == event.iid && event.earlier candidate)

def admittedRows [DecidableEq Key] [Ord Key] (events : List (Event Key Value)) (basis : Basis) :
    List (Row Key Value) :=
  let live := (liveAdmitted events basis).mergeSort newestFirst
  live.flatMap fun event =>
    rowsFor event (live.filter fun candidate => candidate.iid == event.iid && event.earlier candidate)

def capturedAnswer [DecidableEq Key] [Ord Key] (events : List (Event Key Value)) (basis : Basis)
    (window : Window) : List (Row Key Value) :=
  (admittedRows events basis).filterMap (project window)

def Erased (events : List (Event Key Value)) (basis : Basis) (meets : Key → Bool) : Prop :=
  ∃ event ∈ events, event.op.isErase = true ∧ basis.cut < event.time ∧
    event.time ≤ basis.seen ∧ meets event.iid = true

def erasureTouches (basis : Basis) (meets : Key → Bool) (event : Event Key Value) : Bool :=
  event.op.isErase && basis.cut < event.time && event.time ≤ basis.seen && meets event.iid

inductive Refusal where
  | erasedUnderView
  | unsorted
  deriving DecidableEq, Repr

def answer [DecidableEq Key] [Ord Key] (events : List (Event Key Value)) (basis : Basis)
    (meets : Key → Bool) (window : Window) : Except Refusal (List (Row Key Value)) :=
  if events.any (erasureTouches basis meets) then .error .erasedUnderView
  else .ok ((rows events basis).filterMap (project window))

end RTDB.Core.Temporal
