import RTDB.Core.Temporal.PointAnswers
import RTDB.Core.Temporal.FoldRows

namespace RTDB.Repr.Temporal

open RTDB.Core.Temporal
open RTDB.Core (Span tMax)

def covered (spans : List Span) (point : Int) : Bool :=
  spans.any fun span => decide (span.mem point)

theorem covered_by_operations (events : List (Event Key Value)) (point : Int) :
    covered (events.filterMap (·.op.valid)) point = events.any (·.covers point) := by
  induction events with
  | nil => rfl
  | cons event remaining ih =>
    simp only [List.filterMap_cons, List.any_cons, Event.covers] at *
    cases span : event.op.valid with
    | none => simpa [span] using ih
    | some interval =>
      simp only [Option.any_some]
      change (decide (interval.mem point) || covered (remaining.filterMap (·.op.valid)) point) = _
      rw [ih]

private theorem accumulated_ceiling (events : List (Event Key Value)) (point start : Int)
    (addressable : ∀ event ∈ events, event.time < tMax) :
    events.foldl (fun ceiling event => if event.covers point then min ceiling event.time else ceiling)
        start < tMax ↔
      start < tMax ∨ events.any (·.covers point) = true := by
  induction events generalizing start with
  | nil => simp
  | cons event remaining ih =>
    have first := addressable event (by simp)
    have rest : ∀ e ∈ remaining, e.time < tMax :=
      fun e mem => addressable e (List.mem_cons_of_mem _ mem)
    simp only [List.foldl_cons, List.any_cons, Bool.or_eq_true]
    cases hit : event.covers point <;> simp [ih _ rest] <;> omega

theorem coverage_simulates_ceiling (events : List (Event Key Value)) (point : Int)
    (addressable : ∀ event ∈ events, event.time < tMax) :
    covered (events.filterMap (·.op.valid)) point = true ↔ sysTo events point < tMax := by
  rw [covered_by_operations, sysTo, accumulated_ceiling events point tMax addressable]
  simp

theorem uncovered_at_system (events : List (Event Key Value)) (point system : Int)
    (addressable : system < tMax) (throughSystem : ∀ event ∈ events, event.time ≤ system) :
    covered (events.filterMap (·.op.valid)) point = false ↔ system < sysTo events point := by
  rw [covered_by_operations, sysTo_after]
  constructor
  · intro uncovered
    refine ⟨addressable, ?_⟩
    intro event member hit
    have covered : events.any (·.covers point) = true := List.any_eq_true.mpr ⟨event, member, hit⟩
    rw [uncovered] at covered
    contradiction
  · rintro ⟨_, after⟩
    apply Bool.eq_false_iff.mpr
    intro hit
    obtain ⟨event, member, covers⟩ := List.any_eq_true.mp hit
    exact Int.not_lt.mpr (throughSystem event member) (after event member covers)

theorem coverage_projects_the_point_answer {event : Event Key Value} {value : Value} {span : Span}
    (operation : event.op = .put value span) (proper : span.lo ≤ span.hi)
    (later : List (Event Key Value)) (point system : Int)
    (addressable : system < tMax) (throughSystem : ∀ e ∈ later, e.time ≤ system) :
    (∃ row ∈ rowsFor event later, row.valid.mem point ∧ row.system.mem system) ↔
      span.mem point ∧ event.time ≤ system ∧ covered (later.filterMap (·.op.valid)) point = false := by
  rw [rowsFor_covers operation proper, uncovered_at_system later point system addressable throughSystem]

/-- Resolve at any coordinate inside a requested window. The origin includes
    the put's identity and value, even when projection clips its valid interval. -/
theorem completed_coordinate_iff [DecidableEq Key] [Ord Key] [Std.LawfulEqOrd Key] [Std.TransOrd Key]
    {events : List (Event Key Value)} {b : Basis} {w : Window}
    {ready : Except ReadFailure Unit} {out : List (Row Key Value)}
    (done : completeRead ready (fold events b w) = .ok out)
    (proper : ∀ e ∈ events, ∀ value span, e.op = .put value span → span.lo ≤ span.hi)
    {v s : Int} (valid : w.valid.mem v) (system : w.system.mem s)
    (iid : Key) (coord : RTDB.Core.Coord) (value : Value) :
    (∃ r ∈ out, r.iid = iid ∧ r.coord = coord ∧ r.value = value ∧
      r.valid.mem v ∧ r.system.mem s) ↔
    ∃ e ∈ liveAdmitted events b, e.iid = iid ∧ e.coord = coord ∧
      ∃ span, e.op = .put value span ∧ span.mem v ∧ e.time ≤ s ∧
        s < sysTo ((liveAdmitted events b).filter fun later =>
          later.iid == e.iid && e.earlier later) v := by
  obtain ⟨_, ordered, exactRows⟩ := completeRead_fold_iff.mp done
  rw [exactRows]
  have sourceIn (e : Event Key Value) (live : e ∈ liveAdmitted events b) : e ∈ events :=
    (List.mem_filter.mp (liveAdmitted_sound live).1).1
  have coordPreserved {source r : Row Key Value} (h : project w source = some r) :
      r.coord = source.coord := by
    dsimp only [project] at h
    split at h
    · split at h <;> cases h <;> rfl
    · contradiction
  constructor
  · rintro ⟨r, member, rKey, rCoord, rValue, hv, hs⟩
    obtain ⟨e, live, source, generated, projected⟩ := capturedAnswer_mem_iff.mp member
    rw [liveOrder b ordered] at generated
    obtain ⟨key, coordEq, spanOp, _⟩ := rowsFor_sound generated
    obtain ⟨span, op⟩ := spanOp
    have same := coordPreserved projected
    obtain ⟨_, keyEq, valueEq⟩ := Row.ordinal_sound projected
    have inside := (project_at_iff (source := source) valid system).mp ⟨r, projected, hv, hs⟩
    refine ⟨e, live, key.trans (keyEq.symm.trans rKey), coordEq.trans (same.symm.trans rCoord),
      span, ?_, ?_⟩
    · rw [← rValue, valueEq]
      exact op
    · exact (rowsFor_covers op (proper e (sourceIn e live) _ _ op) _ v s).mp
        ⟨source, generated, inside⟩
  · rintro ⟨e, live, key, coordEq, span, op, hv, start, stop⟩
    let later := (liveAdmitted events b).filter fun candidate =>
      candidate.iid == e.iid && e.earlier candidate
    obtain ⟨source, generated, inside⟩ :=
      (rowsFor_covers op (proper e (sourceIn e live) _ _ op) later v s).mpr ⟨hv, start, stop⟩
    obtain ⟨r, projected, rv, rs⟩ := (project_at_iff (source := source) valid system).mpr inside
    obtain ⟨sourceKey, sourceCoord, ⟨_, sourceOp⟩, _⟩ := rowsFor_sound generated
    have sourceValue := (Operation.put.inj (sourceOp.symm.trans op)).1
    have member : r ∈ capturedAnswer events b w := by
      apply capturedAnswer_mem_iff.mpr
      refine ⟨e, live, source, ?_, projected⟩
      rw [liveOrder b ordered]
      exact generated
    obtain ⟨_, keyEq, valueEq⟩ := Row.ordinal_sound projected
    exact ⟨r, member, keyEq.trans (sourceKey.symm.trans key),
      (coordPreserved projected).trans (sourceCoord.symm.trans coordEq),
      valueEq.trans sourceValue, rv, rs⟩

/-- At the exclusive point cap every possible superseder is already through
    the requested system chronon. Coverage therefore decides the same probe. -/
theorem completed_point_iff [DecidableEq Key] [Ord Key] [Std.LawfulEqOrd Key] [Std.TransOrd Key]
    {events : List (Event Key Value)} {b : Basis} {w : Window}
    {ready : Except ReadFailure Unit} {out : List (Row Key Value)}
    (done : completeRead ready (fold events b w) = .ok out)
    (proper : ∀ e ∈ events, ∀ value span, e.op = .put value span → span.lo ≤ span.hi)
    {v s : Int} (valid : w.valid.mem v) (system : w.system.mem s)
    (cap : b.cap = s + 1) (finite : s < tMax)
    (iid : Key) (coord : RTDB.Core.Coord) (value : Value) :
    (∃ r ∈ out, r.iid = iid ∧ r.coord = coord ∧ r.value = value ∧
      r.valid.mem v ∧ r.system.mem s) ↔
    ∃ e ∈ liveAdmitted events b, e.iid = iid ∧ e.coord = coord ∧
      ∃ span, e.op = .put value span ∧ span.mem v ∧ e.time ≤ s ∧
        covered (((liveAdmitted events b).filter fun later =>
          later.iid == e.iid && e.earlier later).filterMap (·.op.valid)) v = false := by
  rw [completed_coordinate_iff done proper valid system]
  have exactCoverage (e : Event Key Value) :=
    uncovered_at_system ((liveAdmitted events b).filter fun later =>
      later.iid == e.iid && e.earlier later) v s finite (by
        intro later member
        have bound := (liveAdmitted_sound (List.mem_filter.mp member).1).2.2.2
        omega)
  simp only [exactCoverage]

def joinConnected(left right : Span) : Span :=
  ⟨min left.lo right.lo, max left.hi right.hi⟩

theorem join_connected_covers_union {left right : Span} {point : Int}
    (leftTouches : left.lo ≤ right.hi) (rightTouches : right.lo ≤ left.hi) :
    (joinConnected left right).mem point ↔ left.mem point ∨ right.mem point := by
  change (min left.lo right.lo ≤ point ∧ point < max left.hi right.hi) ↔
    (left.lo ≤ point ∧ point < left.hi) ∨ (right.lo ≤ point ∧ point < right.hi)
  have lowerBound : min left.lo right.lo ≤ point ↔ left.lo ≤ point ∨ right.lo ≤ point := by
    by_cases ordered : left.lo ≤ right.lo
    · rw [Int.min_eq_left ordered]
      exact ⟨Or.inl, fun member => member.elim id (Int.le_trans ordered)⟩
    · have flipped := Int.le_of_lt (Int.not_le.mp ordered)
      rw [Int.min_eq_right flipped]
      exact ⟨Or.inr, fun member => member.elim (Int.le_trans flipped) id⟩
  have upperBound : point < max left.hi right.hi ↔ point < left.hi ∨ point < right.hi := by
    by_cases ordered : left.hi ≤ right.hi
    · rw [Int.max_eq_right ordered]
      exact ⟨Or.inr, fun member => member.elim (fun h => Int.lt_of_lt_of_le h ordered) id⟩
    · have flipped := Int.le_of_lt (Int.not_le.mp ordered)
      rw [Int.max_eq_left flipped]
      exact ⟨Or.inl, fun member => member.elim id (fun h => Int.lt_of_lt_of_le h flipped)⟩
  rw [lowerBound, upperBound]
  constructor
  · rintro ⟨lower | lower, upper | upper⟩
    · exact Or.inl ⟨lower, upper⟩
    · by_cases inLeft : point < left.hi
      · exact Or.inl ⟨lower, inLeft⟩
      · exact Or.inr ⟨Int.le_trans rightTouches (Int.not_lt.mp inLeft), upper⟩
    · by_cases inRight : point < right.hi
      · exact Or.inr ⟨lower, inRight⟩
      · exact Or.inl ⟨Int.le_trans leftTouches (Int.not_lt.mp inRight), upper⟩
    · exact Or.inr ⟨lower, upper⟩
  · rintro (⟨lower, upper⟩ | ⟨lower, upper⟩)
    · exact ⟨Or.inl lower, Or.inl upper⟩
    · exact ⟨Or.inr lower, Or.inr upper⟩

end RTDB.Repr.Temporal
