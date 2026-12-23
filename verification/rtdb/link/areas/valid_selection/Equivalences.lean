import RTDB.Link.Generated
import RTDB.Read.Visibility

/-! `filter/valid.rs` `admitted`, the contract of `ValidSelect::admits`, is `Visibility.Primary.Valid.admits`. The present from an
instant on is the overlap with an interval that has no end. -/

namespace RTDB.Link.valid_selection

open RTDB.Read.Visibility

def selectOf : ValidSelect → Primary.Valid
  | .All => .all
  | .At instant => .instant instant
  | .Overlaps ⟨lo, hi⟩ => .overlaps lo hi
  | .Present instant => .overlaps instant none

theorem link_admitted (select : ValidSelect) (start : Int) (stop : Option Int) :
    admitted select ⟨start, stop⟩ ↔ (selectOf select).admits start stop = true := by
  cases select with
  | All => simp [admitted, selectOf, Primary.Valid.admits]
  | At instant => cases stop <;> simp [admitted, holds, shown, selectOf, Primary.Valid.admits]
  | Overlaps interval =>
    obtain ⟨lo, hi⟩ := interval
    cases stop <;> cases hi <;> simp [admitted, meets, selectOf, Primary.Valid.admits, and_comm]
  | Present instant => cases stop <;> simp [admitted, meets, selectOf, Primary.Valid.admits]

#print axioms link_admitted

end RTDB.Link.valid_selection
