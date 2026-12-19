import RTDB.Link.Generated
import RTDB.Read.CutView

namespace RTDB.Link.cut_view

open RTDB.Read.CutView

theorem link_cut_retired_spec (floor position : Nat) :
    cut_retired_spec floor position ↔ retired floor position = true := by
  simp [cut_retired_spec, retired]

theorem link_cut_ahead_spec (head position : Nat) :
    cut_ahead_spec head position ↔ ahead head position = true := by
  simp [cut_ahead_spec, ahead]

-- The selection rewrites through the two checks' links, so a mutation of either
-- check breaks its own link and this one.
theorem link_select_cut_spec (floor head position : Nat) :
    select_cut_spec floor head position = select floor head position := by
  unfold select_cut_spec select
  by_cases a : position < floor
  · simp [cut_retired_spec, retired, a]
  · by_cases b : head < position <;> simp [cut_retired_spec, cut_ahead_spec, retired, ahead, a, b]

end RTDB.Link.cut_view
