import RTDB.Link.Generated
import RTDB.System.Multi.DeskMove

/-! `cell/src/lifecycle/desk/move_order.rs`: the specifications that Verus area `move_order` holds the two plans of a pool move
to are the decisions of Lean `RTDB.System.Multi.DeskMove`. -/

namespace RTDB.Link.move_order

open RTDB.System.Multi

def judgeOf : Judge → DeskMove.Judge
  | .Never => .never
  | .Excluded => .excluded
  | .Always => .always

def settledOf : Settled → DeskMove.Settled
  | .Moved => .moved
  | .Refused => .refused
  | .Other => .other

def carryOf : Carry → DeskMove.Carry
  | .Fencing => .fencing
  | .Adopting => .adopting
  | .Refusing => .refusing

def heardOf : Heard → DeskMove.Heard
  | .Done => .done
  | .Over => .over
  | .Excluded => .excluded
  | .Failed => .failed
  | .Odd => .odd

def carryNextOf : CarryNext → DeskMove.CarryNext
  | .Adopt => .adopt
  | .Refuse => .refuse
  | .Moved => .moved
  | .Refused => .refused
  | .Stop => .stop

def legOf : Route → DeskMove.Leg
  | .Publishing => .publishing
  | .Marking => .marking
  | .Asking => .asking
  | .Releasing => .releasing
  | .Aborting => .aborting

def routeNextOf : RouteNext → DeskMove.RouteNext
  | .Mark => .mark
  | .Ask => .ask
  | .Release => .release
  | .Over => .over
  | .Stop => .stop

theorem link_carry_next (waits : Carry) (heard : Heard) (judge : Judge) :
    carryNextOf (carry_next waits heard judge) = DeskMove.carryNext (carryOf waits) (heardOf heard) (judgeOf judge) := by
  cases waits <;> cases heard <;> cases judge <;> rfl

theorem link_route_first (settled : Settled) :
    (route_first settled).map legOf = DeskMove.routeFirst (settledOf settled) := by
  cases settled <;> rfl

theorem link_route_next (waits : Route) (heard : Heard) :
    routeNextOf (route_next waits heard) = DeskMove.routeNext (legOf waits) (heardOf heard) := by
  cases waits <;> cases heard <;> rfl

#print axioms link_carry_next
#print axioms link_route_first
#print axioms link_route_next

end RTDB.Link.move_order
