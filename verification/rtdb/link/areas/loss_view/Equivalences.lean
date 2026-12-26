import RTDB.Link.Generated
import RTDB.System.RegionLoss

namespace RTDB.Link.loss_view

open RTDB.System.RegionLoss

private def observationOf : LossObservation → Recheck
  | .changed => .Changed
  | .regressed => .Regressed
  | .stable => .Stable

theorem link_recheck_spec (head manifest writer cell : Bool) (before now : Int) :
    recheck_spec head manifest writer cell before now =
      observationOf (recheck head manifest writer cell before now) := by
  cases head <;> cases manifest <;> cases writer <;> cases cell <;>
    by_cases h : before ≤ now <;> simp [recheck_spec, observationOf, recheck, h]

#print axioms link_recheck_spec

end RTDB.Link.loss_view
