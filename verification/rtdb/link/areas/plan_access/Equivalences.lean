import RTDB.Link.Generated
import RTDB.Query.ReadAdmission

namespace RTDB.Link.plan_access

theorem link_reads_ended (d e : Bool) :
    reads_ended d e ↔ RTDB.Query.ReadAdmission.readsEnded d e = true := by
  cases d <;> cases e <;> simp [reads_ended, RTDB.Query.ReadAdmission.readsEnded]

theorem link_standing_claim (cut ended : Bool) :
    standing_claim cut ended ↔ RTDB.Query.ReadAdmission.standingClaim cut ended = true := by
  cases cut <;> cases ended <;> simp [standing_claim, RTDB.Query.ReadAdmission.standingClaim]

theorem link_declared_claim (own table kind name : Bool) (declared claimed : Nat) :
    declared_claim own table kind name declared claimed ↔
      RTDB.Query.ReadAdmission.declaredClaim own table kind name declared claimed = true := by
  simp [declared_claim, RTDB.Query.ReadAdmission.declaredClaim, and_assoc]

#print axioms link_declared_claim
#print axioms link_reads_ended
#print axioms link_standing_claim

end RTDB.Link.plan_access
