import RTDB.Core.Temporal.Ref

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

end RTDB.Repr.Temporal
