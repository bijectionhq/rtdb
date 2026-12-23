import RTDB.Link.Generated
import RTDB.Reclaim.Interval
import RTDB.Repr.Catalog.Bounded

namespace RTDB.Link.catalog_publish

theorem link_erase_covers_input (admitted erase : Nat) (witness : Option Nat) :
    erase_covers_input admitted erase witness ↔ RTDB.Repr.Catalog.eraseCoversInput admitted erase witness := by
  rfl

theorem link_erase_position_matches (catalog applying erase : Nat) :
    erase_position_matches catalog applying erase ↔ RTDB.Repr.Catalog.Bounded.acceptsErasePosition catalog applying erase := by
  simp [erase_position_matches, RTDB.Repr.Catalog.Bounded.acceptsErasePosition, eq_comm (a := applying)]

theorem link_erase_position_matches_split (catalogFolded applying eraseLsn : Nat) :
    erase_position_matches_split catalogFolded applying eraseLsn ↔
      RTDB.Repr.Catalog.Bounded.acceptsErasePositionSplit catalogFolded applying eraseLsn := by
  simp [erase_position_matches_split, RTDB.Repr.Catalog.Bounded.acceptsErasePositionSplit, eq_comm (a := applying)]

theorem link_erase_is_between (base erase atCut : Nat) :
    erase_is_between base erase atCut ↔ RTDB.Repr.Catalog.eraseBetween base erase atCut := by
  rfl

theorem link_erase_follows_plan (base erase atCut : Nat) (witness : Option Nat) :
    erase_follows_plan base erase atCut witness ↔ RTDB.Repr.Catalog.eraseFollowsPlan base erase atCut witness := by
  cases witness <;> simp [erase_follows_plan, RTDB.Repr.Catalog.eraseFollowsPlan]

theorem link_held_input (live coversBase : Bool) :
    held_input live coversBase ↔ RTDB.Repr.Catalog.heldInput live coversBase := by
  rfl

theorem link_life_contains (born : Nat) (closed : Option Nat) (cut : Nat) :
    life_contains born closed cut ↔ (RTDB.Reclaim.Life.mk born closed).contains cut := by
  cases closed <;> simp [life_contains, RTDB.Reclaim.Life.contains]

theorem link_lower_set_can_close (bound floor flushed : Nat) :
    lower_set_can_close bound floor flushed ↔ RTDB.Repr.Catalog.canCloseBelow bound floor flushed := by
  rfl

theorem link_tail_is_adjacent (flushed lower upper atCut : Nat) :
    tail_is_adjacent flushed lower upper atCut ↔ RTDB.Repr.Catalog.tailAdjacent flushed lower upper atCut := by
  simp [tail_is_adjacent, RTDB.Repr.Catalog.tailAdjacent, and_assoc]

#print axioms link_erase_covers_input
#print axioms link_erase_position_matches
#print axioms link_erase_position_matches_split
#print axioms link_erase_is_between
#print axioms link_erase_follows_plan
#print axioms link_held_input
#print axioms link_life_contains
#print axioms link_lower_set_can_close
#print axioms link_tail_is_adjacent

end RTDB.Link.catalog_publish
