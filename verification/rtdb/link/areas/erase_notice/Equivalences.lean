import RTDB.Link.Generated
import RTDB.Read.EraseNotice

/-! What a feed owes a reader when an erase removes a row. `typed/src/changes/erase_notice.rs` states its decision over
`shows` and `may_hold`, as Lean `EraseNotice.notice` does. -/

namespace RTDB.Link.erase_notice

open RTDB.Read

theorem link_shows (reads named : Bool) : shows reads named ↔ EraseNotice.shows reads named = true := by
  cases reads <;> cases named <;> simp [shows, EraseNotice.shows]

theorem link_may_hold (reads mayRead startsEmpty : Bool) :
    may_hold reads mayRead startsEmpty ↔ EraseNotice.mayHold reads mayRead startsEmpty = true := by
  cases reads <;> cases mayRead <;> cases startsEmpty <;> simp [may_hold, EraseNotice.mayHold]

theorem link_may_reach (resolved names : Bool) : may_reach resolved names ↔ EraseNotice.mayReach resolved names = true := by
  cases resolved <;> cases names <;> simp [may_reach, EraseNotice.mayReach]

#print axioms link_shows
#print axioms link_may_hold
#print axioms link_may_reach

end RTDB.Link.erase_notice
