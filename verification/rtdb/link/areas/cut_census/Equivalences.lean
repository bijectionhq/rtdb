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

#print axioms link_stale
#print axioms link_counted

end RTDB.Link.cut_census
