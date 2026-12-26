import RTDB.Link.Generated
import RTDB.Erase.StandingHolds

namespace RTDB.Link.standing_holds

open RTDB.Erase

theorem link_hold_scan_complete_spec (ledger : Bool) (wakes : Option Bool) :
    hold_scan_complete_spec ledger wakes ↔ StandingHolds.complete ledger wakes := by
  cases ledger <;> simp [hold_scan_complete_spec, StandingHolds.complete]

theorem link_more_holds_spec (whole : Bool) (found limit : Nat) :
    more_holds_spec whole found limit ↔ StandingHolds.more whole found limit := by
  cases whole <;> simp [more_holds_spec, StandingHolds.more] <;> omega

#print axioms link_hold_scan_complete_spec
#print axioms link_more_holds_spec

end RTDB.Link.standing_holds
