import RTDB.Link.Generated
import RTDB.Cell.RouteFeed

namespace RTDB.Link.route_feed

open RTDB.Cell

def deliveryOf : Delivery → RouteFeed.Delivery
  | .Skip => .skip
  | .Gap => .gap
  | .Append => .append
  | .Last => .last

theorem link_expired_spec (cursor floor : Nat) :
    expired_spec cursor floor ↔ RouteFeed.expired cursor floor := by
  simp [expired_spec, RouteFeed.expired]

theorem link_delivery_spec (cursor expected position tip emitted limit : Nat) :
    deliveryOf (delivery_spec cursor expected position tip emitted limit) =
      RouteFeed.delivery cursor expected position tip emitted limit := by
  by_cases prior : position ≤ cursor
  · simp [delivery_spec, RouteFeed.delivery, prior, deliveryOf]
  · by_cases same : position = expected
    · subst expected
      by_cases last : position = tip ∨ emitted + 1 = limit <;>
        simp [delivery_spec, RouteFeed.delivery, prior, last, deliveryOf]
    · simp [delivery_spec, RouteFeed.delivery, prior, same, deliveryOf]

#print axioms link_expired_spec
#print axioms link_delivery_spec

end RTDB.Link.route_feed
