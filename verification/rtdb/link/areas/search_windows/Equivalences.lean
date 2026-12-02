import RTDB.Link.Generated
import RTDB.Query.SearchWindows

namespace RTDB.Link.search_windows

theorem link_scans_document (start stop document : Nat) :
    scans_document start stop document ↔
      RTDB.Query.SearchWindows.scansDocument start stop document := by
  rfl

end RTDB.Link.search_windows
