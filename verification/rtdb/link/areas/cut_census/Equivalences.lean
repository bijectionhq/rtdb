import RTDB.Link.Generated
import RTDB.Read.CutCensus

/-! Which events the census of a cut counts. `fold-persisted/src/census/counted.rs` states `census_counts` over these two
functions, as Lean `CutCensus.counts` does. -/

namespace RTDB.Link.cut_census

open RTDB.Read

theorem link_stale (generation : Nat) (written : Option Nat) :
    stale generation written ↔ CutCensus.stale generation written = true := by
  cases written <;> simp [stale, CutCensus.stale]

theorem link_counted (erase put afterCut old : Bool) :
    counted erase put afterCut old ↔ CutCensus.counted erase put afterCut old = true := by
  cases erase <;> cases put <;> cases afterCut <;> cases old <;> simp [counted, CutCensus.counted]

def imageOf : NewestImage → CutCensus.Image
  | .Held => .held
  | .Lost => .lost
  | .Ended => .ended

def returnOf : Returned → CutCensus.Return
  | .Out => .out
  | .Removal => .removal
  | .Whole => .whole

theorem link_newest_image_spec (emptied ended : Bool) :
    imageOf (newest_image_spec emptied ended) = CutCensus.latest emptied ended := by
  cases emptied <;> cases ended <;> simp [newest_image_spec, imageOf, CutCensus.latest]

theorem link_returned_spec (put afterCut prior rowEnded eventEnded : Bool) :
    returnOf (returned_spec put afterCut prior rowEnded eventEnded) =
      CutCensus.takeBack put afterCut prior rowEnded eventEnded := by
  cases put <;> cases afterCut <;> cases prior <;> cases rowEnded <;> cases eventEnded <;>
    simp [returned_spec, returnOf, CutCensus.takeBack]

#print axioms link_newest_image_spec
#print axioms link_returned_spec
#print axioms CutCensus.loss_requires_unsettled_content
#print axioms CutCensus.removal_iff
#print axioms CutCensus.settled_put_never_returns
#print axioms CutCensus.later_erase_changes_only_rebuild
#print axioms link_stale
#print axioms link_counted

end RTDB.Link.cut_census
