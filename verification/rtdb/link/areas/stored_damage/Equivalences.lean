import RTDB.Link.Generated
import RTDB.Read.PageBytes

namespace RTDB.Link.stored_damage

open RTDB.Read.PageBytes

def reason : FailedRead → ReadFailure
  | .Short => .damage
  | .Unseen => .unavailable

theorem link_failed_read_spec (endedEarly : Bool) :
    reason (failed_read_spec endedEarly) = unreadAs endedEarly := by
  cases endedEarly <;> rfl

theorem link_blames_caller (event arrow rtdbArrow : Bool) :
    blames_caller event arrow rtdbArrow ↔ sharedDecoder event arrow rtdbArrow := by
  cases event <;> cases arrow <;> cases rtdbArrow <;> simp [blames_caller, sharedDecoder]

theorem unwrapped_damage_iff (endedEarly : Bool) :
    reason (failed_read_spec endedEarly) = .damage ↔ endedEarly = true := by
  rw [link_failed_read_spec]
  cases endedEarly <;> simp [unreadAs]

#print axioms link_failed_read_spec
#print axioms link_blames_caller
#print axioms unwrapped_damage_iff
#print axioms RTDB.Read.PageBytes.reported_damage_iff
#print axioms RTDB.Read.PageBytes.blame_exhausted

end RTDB.Link.stored_damage
