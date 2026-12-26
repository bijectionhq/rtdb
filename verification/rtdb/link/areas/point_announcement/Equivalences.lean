import RTDB.Link.Generated
import RTDB.Reclaim.PointAnnouncement

/-! The specifications of `rust/crates/erasure/src/passes/collection/announcement.rs` are the definitions of `RTDB.Reclaim.PointAnnouncement`. -/

namespace RTDB.Link.point_announcement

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

end RTDB.Link.point_announcement
