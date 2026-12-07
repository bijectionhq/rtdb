import RTDB.Link.Generated
import RTDB.Repr.Layout.LiveRowAddress

namespace RTDB.Link.live_iid_contents

theorem link_addresses_cell (start count row : Nat) (offset : Int) :
    addresses_cell start count row offset ↔
      RTDB.Repr.Layout.LiveRowAddress.addressesCell start count row offset := by
  unfold addresses_cell RTDB.Repr.Layout.LiveRowAddress.addressesCell
  constructor
  · rintro ⟨⟨nonnegative, inside⟩, address⟩
    have toNat : (offset.toNat : Int) = offset := Int.toNat_of_nonneg nonnegative
    have within : (offset.toNat : Int) < (count : Int) := by
      rw [toNat]
      exact inside
    exact ⟨nonnegative, by omega, by omega⟩
  · rintro ⟨nonnegative, inside, address⟩
    exact ⟨⟨nonnegative, by omega⟩, by omega⟩

#print axioms link_addresses_cell

end RTDB.Link.live_iid_contents
