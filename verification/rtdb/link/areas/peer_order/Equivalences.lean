import RTDB.Link.Generated
import RTDB.Cell.PeerOrder

namespace RTDB.Link.peer_order

open RTDB.Cell.PeerOrder

def checkOf : Coordinator → Check
  | .CheckMembership => .membership
  | .Deny => .deny
  | .NoShipper => .unavailable

def standingOf : Looked → Standing
  | .Stands => .confirmed
  | .Not => .absent
  | .Unread => .unread

def requirementOf : Needs → Requirement
  | .Certificate => .certificate
  | .Never => .forbidden
  | .Control _ | .Coordinator | .Reader | .AskingPool | .PoolNode => .record

theorem link_image_check (designated : Option Bool) (shipping : Bool) :
    checkOf (image_check designated shipping) = coordinator designated shipping := by
  cases designated with
  | none => cases shipping <;> rfl
  | some d => cases d <;> cases shipping <;> rfl

theorem link_observation (answer : Option Bool) :
    standingOf (observation answer) = RTDB.Cell.PeerOrder.observation answer := by
  cases answer with
  | none => rfl
  | some b => cases b <;> rfl

theorem link_permitted (needed : Needs) (looked : Looked) :
    permitted needed looked ↔ RTDB.Cell.PeerOrder.permitted (requirementOf needed) (standingOf looked) := by
  cases needed <;> cases looked <;>
    simp [permitted, RTDB.Cell.PeerOrder.permitted, requirementOf, standingOf]

#print axioms link_image_check
#print axioms link_observation
#print axioms link_permitted

end RTDB.Link.peer_order
