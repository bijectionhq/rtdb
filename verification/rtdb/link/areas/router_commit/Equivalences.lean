import RTDB.Link.Generated
import RTDB.Writer.RouterCommit

namespace RTDB.Link.router_commit

open RTDB.Writer

theorem link_stage_pair_spec (staged commit : Nat) (model whole same binary : Bool) :
    stage_pair_spec staged commit model whole same binary ↔ RouterCommit.stage staged commit model whole same binary := by
  simp [stage_pair_spec, RouterCommit.stage, and_comm, and_left_comm, and_assoc]

theorem link_backfilled_spec (resident complete : Bool) :
    backfilled_spec resident complete ↔ RouterCommit.ready resident complete := by
  simp [backfilled_spec, RouterCommit.ready, and_comm]

theorem link_plan_current_spec (taint same : Bool) :
    plan_current_spec taint same ↔ RouterCommit.current taint same := by
  simp [plan_current_spec, RouterCommit.current, or_comm]

theorem link_measured (staged active written : Nat) :
    measured staged active written ↔ RouterCommit.measured staged active written := by
  simp [measured, RouterCommit.measured]

theorem link_retained (ordered : Bool) (active basis : Nat) :
    retained ordered active basis ↔ RouterCommit.retained ordered active basis := by
  simp [retained, RouterCommit.retained]

theorem link_admitted_spec (key fingerprint framed : Bool) (start commit : Int) (metadata applied : Bool) :
    admitted_spec key fingerprint framed start commit metadata applied ↔
      RouterCommit.admission key fingerprint framed start commit metadata applied := by
  cases framed <;> cases metadata <;> simp [admitted_spec, RouterCommit.admission, and_comm, and_left_comm, and_assoc]

theorem link_already_local_spec (owner : Option Bool) :
    already_local_spec owner ↔ RouterCommit.protectedCalibration owner := by
  cases owner with
  | none => simp [already_local_spec, RouterCommit.protectedCalibration]
  | some same => cases same <;> simp [already_local_spec, RouterCommit.protectedCalibration]

#print axioms link_stage_pair_spec
#print axioms link_backfilled_spec
#print axioms link_plan_current_spec
#print axioms link_measured
#print axioms link_retained
#print axioms link_admitted_spec
#print axioms link_already_local_spec

end RTDB.Link.router_commit
