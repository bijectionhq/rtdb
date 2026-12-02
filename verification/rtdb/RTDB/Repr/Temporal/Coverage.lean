import RTDB.Core.Temporal.PointAnswers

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
