import RTDB.Link.Generated
import RTDB.Read.EpochSlice

namespace RTDB.Link.memory_epoch

open RTDB.Read.EpochSlice

theorem link_epoch_arrival (expires : Option Int) (start : Int) :
    epoch_arrival expires start ↔ arrives expires start := by
  cases expires <;> simp [epoch_arrival, arrives]

theorem link_epoch_gates_erasure_spec (hold : Bool) (binding : Option Bool) :
    epoch_gates_erasure_spec hold binding ↔ gatesErasure hold binding = true := by
  cases binding with
  | none => simp [epoch_gates_erasure_spec, gatesErasure]
  | some live => cases live <;> simp [epoch_gates_erasure_spec, gatesErasure]

theorem link_purge_settled_event_excluded (owned touched closed : Bool) :
    purge_settled_event_excluded owned touched closed ↔ excludedFromPurge owned touched closed := by
  cases owned <;> cases touched <;> cases closed <;>
    simp [purge_settled_event_excluded, excludedFromPurge]

#print axioms link_epoch_arrival
#print axioms link_epoch_gates_erasure_spec
#print axioms link_purge_settled_event_excluded
#print axioms row_erasure_quiet
#print axioms purge_iff_new_local_mask

end RTDB.Link.memory_epoch
