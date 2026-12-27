import RTDB.Link.Generated
import RTDB.Query.WholeAggregate

namespace RTDB.Link.live_minimum

open RTDB.Read RTDB.Query

theorem link_needs_count (comparison : Option Ordering) (isNull : Bool) :
    needs_count comparison isNull ↔ WholeAggregate.needsCount comparison isNull := by
  cases comparison with
  | none => cases isNull <;> simp [needs_count, WholeAggregate.needsCount, Aggregates.replaces]
  | some o => cases o <;> cases isNull <;> simp [needs_count, WholeAggregate.needsCount, Aggregates.replaces]

theorem skipped_prefix_cannot_tie {α : Type} (order : α → α → Ordering) (held candidate : α)
    (skip : ¬ needs_count (some (order candidate held)) false) :
    order candidate held ≠ .eq :=
  (WholeAggregate.a_skipped_present_value_keeps_the_minimum order held candidate
    (fun needed => skip ((link_needs_count _ _).mpr needed))).2

#print axioms link_needs_count
#print axioms skipped_prefix_cannot_tie

end RTDB.Link.live_minimum
