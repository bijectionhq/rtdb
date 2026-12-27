import RTDB.Link.Generated
import RTDB.Cell.RouteFeed

namespace RTDB.Link.route_feed

open RTDB.Cell

def deliveryOf : Delivery → RouteFeed.Delivery
  | .Skip => .skip
  | .Gap => .gap
  | .Append => .append
  | .Last => .last

theorem link_in_scope_spec (localMatch : Option Bool) :
    in_scope_spec localMatch ↔ RouteFeed.inScope localMatch := by
  cases localMatch with
  | none => simp [in_scope_spec, RouteFeed.inScope]
  | some same => cases same <;> simp [in_scope_spec, RouteFeed.inScope]

theorem link_expired_spec (cursor floor : Nat) :
    expired_spec cursor floor ↔ RouteFeed.expired cursor floor := by
  simp [expired_spec, RouteFeed.expired]

theorem link_starts_read_spec (cursor floor tip limit : Nat) :
    starts_read_spec cursor floor tip limit ↔ RouteFeed.canRead cursor floor tip limit := by
  unfold starts_read_spec expired_spec RouteFeed.canRead
  omega

theorem link_archived (last tip : Nat) :
    archived last tip ↔ RouteFeed.isArchived last tip := by
  unfold archived RouteFeed.isArchived
  omega

theorem link_covered (position start : Nat) :
    covered position start ↔ RouteFeed.coveredMark position start := by
  rfl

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

def progressOf : Progress → RouteFeed.Progress
  | .More => .more
  | .Gap => .gap
  | .Done => .done

theorem link_take_entry_spec (cursor expected position tip emitted limit : Nat) :
    progressOf (take_entry_spec cursor expected position tip emitted limit) =
      RouteFeed.progress cursor expected position tip emitted limit := by
  unfold take_entry_spec RouteFeed.progress
  rw [← link_delivery_spec]
  cases delivery_spec cursor expected position tip emitted limit <;> rfl

#print axioms link_take_entry_spec
#print axioms link_in_scope_spec
#print axioms link_expired_spec
#print axioms link_starts_read_spec
#print axioms link_archived
#print axioms link_delivery_spec

end RTDB.Link.route_feed
