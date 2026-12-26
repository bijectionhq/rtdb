import RTDB.Link.Generated
import RTDB.Query.KeyHash

namespace RTDB.Link.member_hash

theorem link_pair_at {T : Type} [Nonempty T] (position : Nat) (first second : T) :
    pair_at position first second = RTDB.Query.KeyHash.pairAt position first second := by
  rfl

theorem link_folded (hash member : Nat) :
    folded hash member = RTDB.Query.KeyHash.foldMember hash member := by
  rfl

theorem link_added (sum member : Nat) :
    added sum member = RTDB.Query.KeyHash.addMember sum member := by
  rfl

#print axioms link_pair_at
#print axioms link_folded
#print axioms link_added

end RTDB.Link.member_hash
