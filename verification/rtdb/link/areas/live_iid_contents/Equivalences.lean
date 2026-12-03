import RTDB.Link.Generated
import RTDB.Repr.Layout.LiveRowAddress

namespace RTDB.Link.live_iid_contents

theorem link_addresses_cell (start count row : Nat) (offset : Int) :
    addresses_cell start count row offset ↔
      RTDB.Repr.Layout.LiveRowAddress.addressesCell start count row offset := by
  unfold addresses_cell RTDB.Repr.Layout.LiveRowAddress.addressesCell
  omega

#print axioms link_addresses_cell

end RTDB.Link.live_iid_contents
