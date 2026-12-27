import RTDB.Link.Generated
import RTDB.Read.SeriesWindow

namespace RTDB.Link.series_window

open RTDB.Read.SeriesWindow

theorem link_before_start (start : Option Int) (commit : Int) :
    before_start start commit ↔ tooEarly start commit := by
  cases start <;> simp [before_start, tooEarly]

#print axioms link_before_start

theorem link_holds_until_spec (ahead : Option Int) (commit : Int) :
    holds_until_spec ahead commit ↔ beforeNext ahead commit := by
  cases ahead <;> simp [holds_until_spec, beforeNext]

#print axioms link_holds_until_spec

end RTDB.Link.series_window
