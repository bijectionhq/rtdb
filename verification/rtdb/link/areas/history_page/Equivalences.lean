import RTDB.Link.Generated
import RTDB.Serve.RestoreChain

namespace RTDB.Link.history_page

open RTDB.Serve

/-- The caller answers for a database that left the pool before it asks this, so the step is the case of the own pool. -/
theorem link_local_history (ended : Option Nat) :
    local_history ended ↔ RestoreChain.localHistory true ended := by
  simp [local_history, RestoreChain.localHistory]

theorem link_head_matches (marker : Nat) (held : Option RestoreChain.Link) :
    head_matches marker (held.map fun entry => entry.marker) ↔ RestoreChain.headMatches marker held := by
  cases held <;> simp [head_matches, RestoreChain.headMatches, RestoreChain.accepts]

theorem link_history_retired (cursor floorLsn : Nat) :
    history_retired cursor floorLsn ↔ RestoreChain.historyRetired cursor floorLsn := by
  unfold history_retired RestoreChain.historyRetired
  omega

#print axioms link_history_retired
#print axioms link_local_history
#print axioms link_head_matches

end RTDB.Link.history_page
