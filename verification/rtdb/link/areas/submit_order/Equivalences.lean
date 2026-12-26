import RTDB.Link.Generated
import RTDB.Transaction.Submission

namespace RTDB.Link.submit_order

open RTDB.Transaction

theorem link_is_alone (operations guards : Nat) (alternative timed : Bool) :
    is_alone operations guards alternative timed ↔ Submission.isolated operations guards alternative timed := by
  cases alternative <;> cases timed <;> simp [is_alone, Submission.isolated, and_assoc]

theorem link_is_filled (entries limit : Nat) :
    is_filled entries limit ↔ Submission.filled entries limit := by
  simp [is_filled, Submission.filled]

theorem link_tells_only_its_cut (guards : Nat) (alternative : Bool) (cancelled : Nat) (erases : Bool) :
    tells_only_its_cut guards alternative cancelled erases ↔
      Submission.cutOnly guards alternative cancelled erases := by
  cases alternative <;> cases erases <;> simp [tells_only_its_cut, Submission.cutOnly, and_assoc]

theorem link_binds_later (primary alternative conditional binds : Bool) :
    binds_later primary alternative conditional binds ↔
      Submission.defersBindings primary alternative conditional binds := by
  simp [binds_later, Submission.defersBindings, and_assoc]

#print axioms link_binds_later
#print axioms Submission.a_single_arm_never_defers
#print axioms link_is_alone
#print axioms link_is_filled
#print axioms link_tells_only_its_cut
#print axioms Submission.maintenance_page
#print axioms Submission.no_disclosed_rows

end RTDB.Link.submit_order
