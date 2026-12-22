import RTDB.Core.Temporal.Span

set_option autoImplicit false

/-!
# SQL:2011 period relations

A period is a half-open span of instants (`RTDB.Core.Span`): it holds `t` when `lo ≤ t < hi` (`Span.mem`).
`PERIOD CONTAINS` of two periods compares their bounds (`covers`); for a nonempty inner period that is exactly
containment of instants (`covers_iff`), and for an empty one it is not (`empty_inner_breaks_covers`). `OVERLAPS` and
the intersection are `Span.inter` and `Span.nonempty` (`Span.mem_inter`, `Span.nonempty_sound`).

Rust refinement: `rtdb_value::period_relation` (`contains_point`, `contains`, `narrow`, `nonempty`; Verus area and
link area `period_relation`), called by `rtdb-lang` period functions and the `rtdb-query-operators` period join.
-/

namespace RTDB.Query.Periods

open RTDB.Core (Span)

/-- `outer` covers `inner`: `PERIOD CONTAINS` of two periods. -/
def covers (outer inner : Span) : Prop := outer.lo ≤ inner.lo ∧ inner.hi ≤ outer.hi

/-- For a nonempty inner period, covering is containment of instants. -/
theorem covers_iff (outer inner : Span) (nonempty : inner.lo < inner.hi) :
    covers outer inner ↔ ∀ t, inner.mem t → outer.mem t := by
  unfold covers Span.mem
  constructor
  · intro h t ht
    omega
  · intro h
    have first := h inner.lo (by omega)
    have last := h (inner.hi - 1) (by omega)
    omega

/-- Control: on an empty inner period, bounds and instants part. `[0, 1)` does not cover `[5, 5)`, yet every instant
of `[5, 5)` (there is none) lies in `[0, 1)`. -/
theorem empty_inner_breaks_covers :
    ¬ covers ⟨0, 1⟩ ⟨5, 5⟩ ∧ ∀ t, Span.mem ⟨5, 5⟩ t → Span.mem ⟨0, 1⟩ t := by
  unfold covers Span.mem
  constructor
  · omega
  · intro t ht
    omega

end RTDB.Query.Periods
