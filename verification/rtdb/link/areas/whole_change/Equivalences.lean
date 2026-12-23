import RTDB.Link.Generated
import RTDB.Transaction.WholeChange

/-! `tx/src/transact/adapter_resolve/whole_change.rs` `counts`, by which `whole_change` tells a change that a basis has not seen,
is Lean `RTDB.Transaction.WholeChange.counts`. -/

namespace RTDB.Link.whole_change

theorem link_counts (at_ since : Nat) :
    counts at_ since ↔ RTDB.Transaction.WholeChange.counts at_ since = true := by
  simp [counts, RTDB.Transaction.WholeChange.counts]

#print axioms link_counts

end RTDB.Link.whole_change
