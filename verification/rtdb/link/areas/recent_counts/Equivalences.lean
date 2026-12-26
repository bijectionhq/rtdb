import RTDB.Link.Generated
import RTDB.System.RecentCounts

namespace RTDB.Link.recent_counts

open RTDB.System

theorem link_before_spec (left right : Nat) (earlier : Bool) :
    before_spec left right earlier ↔ RecentCounts.before left right earlier := by
  cases earlier <;> simp [before_spec, RecentCounts.before]

theorem link_slot_spec (second : Nat) :
    slot_spec second = RecentCounts.slot second := by
  rfl

theorem link_live_spec (stamp now : Int) :
    live_spec stamp now ↔ RecentCounts.live stamp now := by
  unfold live_spec RecentCounts.live
  omega

theorem link_add_spec (left right : Int) :
    add_spec left right = RecentCounts.total left right := by
  unfold add_spec RecentCounts.total
  split <;> omega

theorem link_advance_spec (stamp second : Nat) (previous count : Int) :
    advance_spec stamp second previous count = RecentCounts.advance stamp second previous count := by
  simp only [advance_spec, RecentCounts.advance, link_add_spec]

theorem link_needs_victim_spec (keys : Nat) :
    needs_victim_spec keys ↔ RecentCounts.full keys := by
  simp [needs_victim_spec, RecentCounts.full]

theorem link_contribute_spec (stamp now previous demand : Int) :
    contribute_spec stamp now previous demand = RecentCounts.contribute stamp now previous demand := by
  simp only [contribute_spec, link_live_spec, link_add_spec, RecentCounts.contribute, RecentCounts.live]

theorem link_retain_ranked_spec (size : Nat) :
    retain_ranked_spec size = RecentCounts.retained size := by
  unfold retain_ranked_spec RecentCounts.retained
  split <;> omega

#print axioms link_contribute_spec
#print axioms link_retain_ranked_spec
#print axioms RecentCounts.observe_exact
#print axioms link_before_spec
#print axioms link_slot_spec
#print axioms link_live_spec
#print axioms link_add_spec
#print axioms link_advance_spec
#print axioms link_needs_victim_spec

end RTDB.Link.recent_counts
