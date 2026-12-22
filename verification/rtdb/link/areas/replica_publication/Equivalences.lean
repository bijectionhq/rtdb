import RTDB.Link.Generated
import RTDB.Read.ReplicaPublication

/-! What a turn of a followed replica shows and asks. `database/src/replica/publication.rs` states `publication` over these
two functions, as Lean `ReplicaPublication.Replica.turn` does. -/

namespace RTDB.Link.replica_publication

open RTDB.Read

theorem link_shows (folded claimed : Nat) (stands follows : Bool) :
    shows folded claimed stands follows ↔ ReplicaPublication.shows folded claimed stands follows = true := by
  cases stands <;> cases follows <;> simp [shows, ReplicaPublication.shows]

theorem link_asks (folded claimed : Nat) (stands follows : Bool) :
    asks folded claimed stands follows ↔ ReplicaPublication.asks folded claimed stands follows = true := by
  cases stands <;> cases follows <;> simp [asks, shows, ReplicaPublication.asks, ReplicaPublication.shows]

#print axioms link_shows
#print axioms link_asks

end RTDB.Link.replica_publication
