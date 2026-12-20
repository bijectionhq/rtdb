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
        Bool.and_assoc, Bool.and_comm]
  simp only [liveAdmitted, List.mem_filter, liveIn]
  rw [sameErases]
  simp [atAdmission, gated, ordinary, inCut,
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

inductive Refusal where
  | erasedSinceBasis
  | unsorted
  deriving DecidableEq, Repr

def answer [DecidableEq Key] [Ord Key] (events : List (Event Key Value)) (basis : Basis)
    (window : Window) : Except Refusal (List (Row Key Value)) :=
  .ok (capturedAnswer events basis window)

theorem Operation.valid_sound (op : Operation Value) :
    op.valid = none ↔ op.isErase = true := by cases op <;> simp [valid, isErase]

theorem Operation.erasesAt_sound (op : Operation Value) (t : Int) :
    op.erasesAt t = true ↔ op = .erase ∨ ∃ bound, op = .eraseBefore bound ∧ t < bound := by
  cases op <;> simp [erasesAt]

theorem Operation.isErase_sound (op : Operation Value) :
    op.isErase = true ↔ ∃ t, op.erasesAt t = true := by
  cases op with
  | eraseBefore bound => exact ⟨fun _ => ⟨bound - 1, by simp [erasesAt]; omega⟩, fun _ => rfl⟩
  | erase => exact ⟨fun _ => ⟨0, rfl⟩, fun _ => rfl⟩
  | _ => simp [isErase, erasesAt]

theorem Event.covers_sound (e : Event Key Value) (t : Int) :
    e.covers t = true ↔ ∃ s, e.op.valid = some s ∧ s.mem t := by
  cases h : e.op.valid <;> simp [covers, h, Option.any]

theorem Event.earlier_sound {a b : Event Key Value} :
    a.earlier b = true ↔ a.time < b.time ∨ a.time = b.time ∧ a.ordinal < b.ordinal := by
  simp [earlier]

theorem Event.time_sound {a b : Event Key Value} (h : a.earlier b = true) :
    a.time ≤ b.time := by
  rcases earlier_sound.mp h with lt | ⟨eq, _⟩
  · exact Int.le_of_lt lt
  · exact Int.le_of_eq eq

theorem Event.ordinal_sound {a b : Event Key Value} (eq : a.time = b.time) :
    a.earlier b = true ↔ a.ordinal < b.ordinal := by
  rw [earlier_sound]
  simp [eq]

theorem inCut_sound {b b' : Basis} {e : Event Key Value} (advanced : b.cut ≤ b'.cut)
    (visible : inCut b e = true) : inCut b' e = true :=
  decide_eq_true (Int.le_trans (of_decide_eq_true visible) advanced)

theorem gated_sound (b : Basis) (e : Event Key Value) (late : b.cap ≤ e.time) :
    gated b e = true ↔ e.op.isErase = true := by
  simp [gated, Int.not_lt_of_ge late]

theorem erases_sound [DecidableEq Key] {a e : Event Key Value} (h : erases a e = true) :
    a.iid = e.iid ∧ e.earlier a = true ∧ a.op.isErase = true := by
  simp only [erases, Bool.and_eq_true, beq_iff_eq] at h
  exact ⟨h.1.1, h.1.2, (Operation.isErase_sound _).mpr ⟨_, h.2⟩⟩

theorem admittedMask_sound [DecidableEq Key] {b : Basis} {a e : Event Key Value}
    (h : admittedMask b a e = true) : e.time ≤ a.time ∧ a.time ≤ b.seen ∧ a.iid = e.iid := by
  simp only [admittedMask, Bool.and_eq_true, decide_eq_true_eq] at h
  obtain ⟨same, earlier, _⟩ := erases_sound h.2
  exact ⟨Event.time_sound earlier, h.1, same⟩

theorem capturedHistory_sound [DecidableEq Key] {es : List (Event Key Value)}
    {b : Basis} {e : Event Key Value} (mem : e ∈ es) (lost : e ∉ capturedHistory es b) :
    e.op.isErase = false ∧ ∃ a ∈ es, admittedMask b a e = true := by
  simp [capturedHistory, mem] at lost
  exact lost

theorem liveIn_sound [DecidableEq Key] {es : List (Event Key Value)} {b : Basis}
    {e : Event Key Value} (live : liveIn es b e = true) :
    e.op.isErase = false ∧ e.time < b.cap ∧ ∀ a ∈ es, erases a e = false := by
  simp [liveIn, gated, List.any_eq_false] at live
  exact ⟨live.1.2, live.1.1.resolve_left (by simp [live.1.2]), live.2⟩

theorem liveEvents_sound [DecidableEq Key] {es : List (Event Key Value)} {b : Basis}
    {e : Event Key Value} (live : e ∈ liveEvents es b) :
    e ∈ es ∧ e.time ≤ b.cut ∧ e.time < b.cap := by
  obtain ⟨cut, admitted⟩ := List.mem_filter.mp live
  exact ⟨(List.mem_filter.mp cut).1, of_decide_eq_true (List.mem_filter.mp cut).2,
    (liveIn_sound admitted).2.1⟩

theorem atAdmission_sound {b : Basis} {e : Event Key Value} (future : b.cut < e.time) :
    atAdmission b e = true ↔ e.time ≤ b.seen ∧ e.op.isErase = true := by
  simp [atAdmission, inCut, Int.not_le_of_gt future]

theorem liveAdmitted_sound [DecidableEq Key] {es : List (Event Key Value)} {b : Basis}
    {e : Event Key Value} (live : e ∈ liveAdmitted es b) :
    e ∈ capturedHistory es b ∧ e.time ≤ b.seen ∧ e.time ≤ b.cut ∧ e.time < b.cap := by
  have ordinary := (liveIn_sound (List.mem_filter.mp live).2).1
  exact (live_admitted_ordinary_iff es b e ordinary).mp live

theorem newestFirst_sound [Ord Key] {a b : Event Key Value}
    (same : compare a.iid b.iid = .eq) (h : newestFirst a b = true) : b.time ≤ a.time := by
  simp only [newestFirst, same, Bool.not_eq_true'] at h
  apply Int.le_of_not_gt
  intro later
  have earlier : a.earlier b = true := Event.earlier_sound.mpr (.inl later)
  simp [earlier] at h

theorem winner_sound [DecidableEq Key] [Ord Key] {es : List (Event Key Value)} {b : Basis}
    {key : Key} {system valid : Int} {e : Event Key Value}
    (h : winner es b key system valid = some e) :
    e ∈ liveEvents es b ∧ e.iid = key ∧ e.time ≤ system ∧ e.covers valid = true := by
  unfold winner at h
  have mem := List.mem_mergeSort.mp (List.mem_of_mem_head? h)
  simpa [and_assoc] using mem

theorem sysTo_sound (es : List (Event Key Value)) (e : Event Key Value) (p : Int) :
    sysTo (es ++ [e]) p ≤ sysTo es p := by
  simp only [sysTo, List.foldl_append, List.foldl_cons, List.foldl_nil]
  split
  · exact Int.min_le_left ..
  · exact Int.le_refl _

private theorem cellBounds_sound {s : Span} {later : List (Event Key Value)} (proper : s.lo ≤ s.hi) :
    ∀ x ∈ cellBounds s later, s.lo ≤ x ∧ x ≤ s.hi :=
  fun _ h => cellBoundsWithin proper h

private theorem cells_sound {s : Span} {later : List (Event Key Value)} (proper : s.lo ≤ s.hi)
    {c : Span} (mem : c ∈ cells s later) : s.mem c.lo ∧ c.lo < c.hi := by
  have pos := cellsProper mem
  exact ⟨(cells_cover c.lo proper).mp ⟨c, mem, Int.le_refl _, pos⟩, pos⟩

private theorem ceilingSegments_sound {s : Span} {later : List (Event Key Value)} (proper : s.lo ≤ s.hi)
    {c : Span} {limit p : Int} (mem : (c, limit) ∈ ceilingSegments s later) (inside : c.mem p) :
    sysTo later p = limit := by
  obtain ⟨cell, included, eq⟩ := List.mem_map.mp mem
  obtain ⟨rfl, rfl⟩ := Prod.mk.inj eq
  exact (sysToConstantInCell proper included p inside).symm

theorem canonicalCeiling_sound {valid : Span} (proper : valid.lo ≤ valid.hi)
    (later : List (Event Key Value)) {p a b : Int}
    (l : covered p a (canonicalCeiling valid later)) (r : covered p b (canonicalCeiling valid later)) :
    a = b :=
  ((canonicalCeiling_spec proper later p a).mp l).2.symm.trans
    ((canonicalCeiling_spec proper later p b).mp r).2

/-- Each materialized row comes from the same authorized put. Neither a
    tombstone nor an empty system interval can introduce a row. -/
theorem rowsFor_sound {e : Event Key Value} {later : List (Event Key Value)} {r : Row Key Value}
    (mem : r ∈ rowsFor e later) :
    e.iid = r.iid ∧ e.coord = r.coord ∧ (∃ valid, e.op = .put r.value valid) ∧
      r.system.lo = e.time ∧ r.system.lo < r.system.hi := by
  cases h : e.op with
  | put v s =>
    simp only [rowsFor, h, List.mem_filterMap] at mem
    obtain ⟨⟨cell, cap⟩, _, out⟩ := mem
    split at out
    · rename_i valid
      cases out
      exact ⟨rfl, rfl, ⟨s, rfl⟩, rfl, valid⟩
    · contradiction
  | _ => simp [rowsFor, h] at mem

theorem rows_sound [DecidableEq Key] [Ord Key] {es : List (Event Key Value)} {b : Basis}
    {r : Row Key Value} (h : r ∈ rows es b) :
    ∃ e ∈ liveEvents es b, e.iid = r.iid ∧ e.coord = r.coord ∧ ∃ valid, e.op = .put r.value valid := by
  obtain ⟨e, inLive, out⟩ := List.mem_flatMap.mp h
  obtain ⟨key, coord, op, _⟩ := rowsFor_sound out
  exact ⟨e, List.mem_mergeSort.mp inLive, key, coord, op⟩

theorem admittedRows_sound [DecidableEq Key] [Ord Key] {es : List (Event Key Value)} {b : Basis}
    {r : Row Key Value} (h : r ∈ admittedRows es b) :
    ∃ e ∈ capturedHistory es b, e.iid = r.iid ∧ e.coord = r.coord ∧
      e.time ≤ b.seen ∧ e.time ≤ b.cut ∧ e.time < b.cap ∧ ∃ valid, e.op = .put r.value valid := by
  obtain ⟨e, inLive, out⟩ := List.mem_flatMap.mp h
  obtain ⟨key, coord, op, _⟩ := rowsFor_sound out
  obtain ⟨mem, seen, cut, cap⟩ := liveAdmitted_sound (List.mem_mergeSort.mp inLive)
  exact ⟨e, mem, key, coord, seen, cut, cap, op⟩

/-- The selected domain is the input itself. Each output occurrence is projected
    from a canonical run of a surviving put, with all later live operations in scope. -/
theorem capturedAnswer_mem_iff [DecidableEq Key] [Ord Key]
    {es : List (Event Key Value)} {b : Basis} {w : Window} {r : Row Key Value} :
    r ∈ capturedAnswer es b w ↔
      ∃ e ∈ liveAdmitted es b, ∃ source ∈ rowsFor e
        (((liveAdmitted es b).mergeSort newestFirst).filter fun later =>
          later.iid == e.iid && e.earlier later), project w source = some r := by
  constructor
  · intro member
    unfold capturedAnswer admittedRows at member
    obtain ⟨source, raw, projected⟩ := List.mem_filterMap.mp member
    obtain ⟨e, live, generated⟩ := List.mem_flatMap.mp raw
    exact ⟨e, List.mem_mergeSort.mp live, source, generated, projected⟩
  · rintro ⟨e, live, source, generated, projected⟩
    exact List.mem_filterMap.mpr ⟨source,
      List.mem_flatMap.mpr ⟨e, List.mem_mergeSort.mpr live, generated⟩, projected⟩

/-- At a requested coordinate, either clamping policy preserves precisely the
    source rectangles containing that coordinate. -/
theorem project_at_iff {w : Window} {source : Row Key Value} {v s : Int}
    (valid : w.valid.mem v) (system : w.system.mem s) :
    (∃ r, project w source = some r ∧ r.valid.mem v ∧ r.system.mem s) ↔
      source.valid.mem v ∧ source.system.mem s := by
  constructor
  · rintro ⟨r, projected, hv, hs⟩
    dsimp only [project] at projected
    split at projected
    · split at projected
      · cases projected
        exact ⟨(Span.mem_inter.mp hv).1, hs⟩
      · cases projected
        exact ⟨hv, hs⟩
    · contradiction
  · rintro ⟨hv, hs⟩
    have hitV := (Span.inter_sound source.valid w.valid).mpr ⟨v, hv, valid⟩
    have hitS := (Span.inter_sound source.system w.system).mpr ⟨s, hs, system⟩
    cases clamp : w.clampValid <;> simp [project, hitV, hitS, clamp, Span.mem_inter, hv, valid, hs]

theorem capturedAnswer_sound [DecidableEq Key] [Ord Key] {es : List (Event Key Value)} {b : Basis}
    {w : Window} {r : Row Key Value} (h : r ∈ capturedAnswer es b w) :
    ∃ e ∈ capturedHistory es b, e.iid = r.iid ∧ e.time = r.time ∧ e.ordinal = r.ordinal ∧
      e.time ≤ b.seen ∧ e.time ≤ b.cut ∧ e.time < b.cap ∧ ∃ valid, e.op = .put r.value valid := by
  obtain ⟨source, mem, emitted⟩ := List.mem_filterMap.mp h
  obtain ⟨e, captured, key, coord, seen, cut, cap, op⟩ := admittedRows_sound mem
  obtain ⟨ord, iid, value⟩ := Row.ordinal_sound emitted
  refine ⟨e, captured, key.trans iid.symm, ?_, ?_, seen, cut, cap, ?_⟩
  · rw [(Row.time_sound emitted).1, Event.time, Row.time, coord]
  · rw [ord, Event.ordinal, Row.ordinal, coord]
  · rw [value]
    exact op

theorem answer_sound [DecidableEq Key] [Ord Key] {es : List (Event Key Value)} {b : Basis}
    {w : Window} {output : List (Row Key Value)} (ok : answer es b w = .ok output)
    {r : Row Key Value} (included : r ∈ output) :
    r.time ≤ b.seen ∧ r.time ≤ b.cut ∧ r.time < b.cap ∧
      ∃ e ∈ es, e.iid = r.iid ∧ e.time = r.time ∧ e.ordinal = r.ordinal ∧ ∃ s, e.op = .put r.value s := by
  cases ok
  obtain ⟨e, mem, key, time, ord, seen, cut, cap, op⟩ := capturedAnswer_sound included
  exact ⟨time ▸ seen, time ▸ cut, time ▸ cap, e, (List.mem_filter.mp mem).1, key, time, ord, op⟩

end RTDB.Core.Temporal
