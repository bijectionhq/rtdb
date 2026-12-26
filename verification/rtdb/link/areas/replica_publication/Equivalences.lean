import RTDB.Link.Generated
import RTDB.Read.ReplicaPublication
import RTDB.Read.ReadNode

/-! What a turn of a followed replica shows and asks. `database/src/replica/publication.rs` states `publication` over these
two functions, as Lean `ReplicaPublication.Replica.turn` does.
`database/src/replica/answer.rs` states `answer` over `answers`, as Lean `ReadNode.Node.serve` does. -/

namespace RTDB.Link.replica_publication

open RTDB.Read

def sourceOf : ReadNode.TimeSource → InstantHead
  | .applied => .Applied
  | .confirmed => .Confirmed
  | .ahead => .Ahead

theorem link_instant_head_spec (last : Option Int) (asked : Int) (seat : Bool) (now : Int) :
    instant_head_spec last asked seat now = sourceOf (ReadNode.headAtTime last asked seat now) := by
  cases last with
  | none =>
    by_cases timely : asked ≤ now <;> cases seat <;>
      simp [instant_head_spec, applied_settles, ReadNode.headAtTime, sourceOf, timely]
  | some time =>
    by_cases settled : asked ≤ time <;> by_cases timely : asked ≤ now <;> cases seat <;>
      simp [instant_head_spec, applied_settles, ReadNode.headAtTime, sourceOf, settled, timely]

theorem link_same_masks (current sealed : Vector UInt8 32) :
    same_masks current sealed ↔ ReadNode.sameMasks current.toList sealed.toList := by
  simp [same_masks, ReadNode.sameMasks]

#print axioms link_instant_head_spec
#print axioms link_same_masks

theorem link_shows (folded claimed : Nat) (stands follows : Bool) :
    shows folded claimed stands follows ↔ ReplicaPublication.shows folded claimed stands follows = true := by
  cases stands <;> cases follows <;> simp [shows, ReplicaPublication.shows]

theorem link_asks (folded claimed : Nat) (stands follows : Bool) :
    asks folded claimed stands follows ↔ ReplicaPublication.asks folded claimed stands follows = true := by
  cases stands <;> cases follows <;> simp [asks, shows, ReplicaPublication.asks, ReplicaPublication.shows]

theorem link_answers (loaded faulted lapsed : Bool) (applied required : Nat) :
    answers loaded faulted lapsed applied required ↔
      ReadNode.answers loaded faulted lapsed applied required = true := by
  cases loaded <;> cases faulted <;> cases lapsed <;> simp [answers, ReadNode.answers]

#print axioms link_shows
#print axioms link_asks
#print axioms link_answers

end RTDB.Link.replica_publication
