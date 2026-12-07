import RTDB.Link.Generated
import RTDB.Query.SearchMemberBounds

namespace RTDB.Link.search_member

theorem link_begins_by (document memberStart : Nat) :
    begins_by document memberStart ↔
      RTDB.Query.SearchMemberBounds.beginsBy document memberStart := by
  rfl

end RTDB.Link.search_member
