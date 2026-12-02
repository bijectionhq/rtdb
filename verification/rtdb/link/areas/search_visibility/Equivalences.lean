import RTDB.Link.Generated
import RTDB.Query.SearchVisibility

namespace RTDB.Link.search_visibility

theorem link_merge_rule (leftFrom leftTo leftSystemFrom leftSystemTo
    rightFrom rightTo rightSystemFrom rightSystemTo : Int) :
    merge_rule leftFrom leftTo leftSystemFrom leftSystemTo rightFrom rightTo rightSystemFrom rightSystemTo =
      RTDB.Query.SearchVisibility.merge leftFrom leftTo leftSystemFrom leftSystemTo rightFrom rightTo rightSystemFrom rightSystemTo := by
  simp only [merge_rule, RTDB.Query.SearchVisibility.merge, and_assoc]

theorem link_can_shadow_rule (systemStart systemEnd eventTime : Int) (erase : Bool) :
    can_shadow_rule systemStart systemEnd eventTime erase ↔
      RTDB.Query.SearchVisibility.canShadow systemStart systemEnd eventTime erase := by
  rfl

end RTDB.Link.search_visibility
