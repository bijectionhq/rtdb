import RTDB.Link.Generated
import RTDB.Query.RankCutoff

namespace RTDB.Link.bound_cutoff

open RTDB.Query.RankCutoff

theorem link_word_decides (variableBytes fixedBytes : Bool) :
    word_decides variableBytes fixedBytes ↔ wordDecides variableBytes fixedBytes := by
  cases variableBytes <;> cases fixedBytes <;> simp [word_decides, wordDecides]

theorem link_may_consult (directionsAgree comparable : Bool) (limit ordered : Nat) :
    may_consult directionsAgree comparable limit ordered ↔
      mayConsult directionsAgree comparable limit ordered := by
  rfl

theorem link_breaks_ties_by_iid (keyDescending tieDescending iidColumn : Bool) :
    breaks_ties_by_iid keyDescending tieDescending iidColumn ↔
      breaksTiesByIid keyDescending tieDescending iidColumn := by
  rfl

theorem link_iid_before (descending : Bool) (row bound : Nat) :
    iid_before descending row bound ↔ iidBefore descending row bound := by
  cases descending <;> rfl

-- The Rust `truth::Order` is carried as Lean's `Ordering` (`link/mappings.py`). The tie case
-- rewrites through `link_iid_before` rather than unfolding `iid_before`, so a mutation of the
-- `_iid` order breaks only `link_iid_before`.
theorem link_row_before (descending : Bool) (key : Ordering)
    (rowIid boundIid : Option Nat) :
    row_before descending key rowIid boundIid ↔
      rowBefore descending key rowIid boundIid := by
  cases key <;> cases rowIid <;> cases boundIid <;>
    simp [row_before, rowBefore, link_iid_before]

end RTDB.Link.bound_cutoff
