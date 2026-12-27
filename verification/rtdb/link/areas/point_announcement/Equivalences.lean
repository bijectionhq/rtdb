import RTDB.Link.Generated
import RTDB.Reclaim.PointAnnouncement

/-! Recovery point announcements and withdrawal decisions in `RTDB.Reclaim.PointAnnouncement`. -/

namespace RTDB.Link.point_announcement

open RTDB.Reclaim.PointAnnouncement hiding superseded

def withdrawalOf : Step → Withdrawal
  | .Hold => .hold
  | .Withdraw => .withdraw
  | .Collect => .collect

theorem link_step_spec (late waits released claimed : Bool) :
    withdrawalOf (step_spec late waits released claimed) = withdrawal late waits released claimed := by
  cases late <;> cases waits <;> cases released <;> cases claimed <;> simp [withdrawalOf, step_spec, withdrawal]

theorem link_superseded (reached root : Bool) :
    superseded reached root ↔ RTDB.Reclaim.PointAnnouncement.superseded reached root := by
  cases reached <;> cases root <;> simp [superseded, RTDB.Reclaim.PointAnnouncement.superseded]

#print axioms link_step_spec
#print axioms link_superseded
#print axioms a_late_erase_collects_only_after_release
#print axioms a_live_or_root_object_never_authorizes_withdrawal

theorem link_answer_covers (read_for : Int) (same : Bool) (newest : Int) :
    answer_covers read_for same newest ↔ RTDB.Reclaim.PointAnnouncement.answerCovers read_for same newest := by
  simp [answer_covers, RTDB.Reclaim.PointAnnouncement.answerCovers]

theorem link_claims_beside («at» : Int) (complete : Option Int) :
    claims_beside «at» complete ↔ RTDB.Reclaim.PointAnnouncement.claimsBeside «at» complete := by
  cases complete <;> simp [claims_beside, RTDB.Reclaim.PointAnnouncement.claimsBeside]

theorem link_point_holds (named : Option Bool) :
    point_holds named ↔ RTDB.Reclaim.PointAnnouncement.pointHolds named := by
  cases named with
  | none => simp [point_holds, RTDB.Reclaim.PointAnnouncement.pointHolds]
  | some found => cases found <;> simp [point_holds, RTDB.Reclaim.PointAnnouncement.pointHolds]

#print axioms link_point_holds
#print axioms link_answer_covers
#print axioms link_claims_beside

theorem link_needs_points (history exclusive : Bool) :
    needs_points history exclusive ↔ RTDB.Reclaim.PointAnnouncement.NeedsPoints history exclusive := by
  cases history <;> cases exclusive <;> simp [needs_points, RTDB.Reclaim.PointAnnouncement.NeedsPoints]

#print axioms link_needs_points

end RTDB.Link.point_announcement
