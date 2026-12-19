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

-- The selection reads each check through that check's link, so a mutated check
-- breaks its own link and no other.
theorem link_select_cut_spec (floor head position : Nat) :
    select_cut_spec floor head position = select floor head position := by
  unfold select_cut_spec select
  simp only [link_cut_retired_spec, link_cut_ahead_spec]

end RTDB.Link.cut_view
