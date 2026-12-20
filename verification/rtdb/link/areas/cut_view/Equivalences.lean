import RTDB.Link.Generated
import RTDB.Read.CutView

namespace RTDB.Link.cut_view

open RTDB.Read.CutView

theorem link_on_history_spec (same : Bool) (inherited : Option Nat) (position : Nat) :
    on_history_spec same inherited position ↔ onHistory same inherited position := by
  cases inherited <;> simp [on_history_spec, onHistory]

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

-- The epoch selection is the cut selection whose floor and head are the expected epoch, read through the
-- selection's own link.
theorem link_select_epoch_spec (expected observed : Nat) :
    select_epoch_spec expected observed = epochSelect expected observed := by
  unfold select_epoch_spec epochSelect
  exact link_select_cut_spec expected expected observed

end RTDB.Link.cut_view
