import RTDB.Link.Generated
import RTDB.Query.SearchVisibility

namespace RTDB.Link.search_visibility

theorem link_can_merge_rule (leftTo rightFrom leftSystemFrom rightSystemFrom leftSystemTo rightSystemTo : Int) :
    can_merge_rule leftTo rightFrom leftSystemFrom rightSystemFrom leftSystemTo rightSystemTo ↔
      RTDB.Query.SearchVisibility.canMerge leftTo rightFrom leftSystemFrom rightSystemFrom leftSystemTo rightSystemTo := by
  simp only [can_merge_rule, RTDB.Query.SearchVisibility.canMerge, and_assoc]

theorem link_can_shadow_rule (systemStart systemEnd eventTime : Int) (erase : Bool) :
    can_shadow_rule systemStart systemEnd eventTime erase ↔
      RTDB.Query.SearchVisibility.canShadow systemStart systemEnd eventTime erase := by
  rfl

end RTDB.Link.search_visibility
