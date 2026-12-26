import RTDB.Link.Generated
import RTDB.Serve.RestoreChain

namespace RTDB.Link.history_page

open RTDB.Serve

theorem link_local_history (samePool : Bool) (ended : Option Nat) :
    local_history samePool ended ↔ RestoreChain.localHistory samePool ended := by
  cases samePool <;> simp [local_history, RestoreChain.localHistory]

theorem link_head_matches (marker : Nat) (held : Option RestoreChain.Link) :
    head_matches marker (held.map fun entry => entry.marker) ↔ RestoreChain.headMatches marker held := by
  cases held <;> simp [head_matches, RestoreChain.headMatches, RestoreChain.accepts]

#print axioms link_local_history
#print axioms link_head_matches

end RTDB.Link.history_page
