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

theorem link_may_request (now requested : Int) :
    may_request now requested ↔ mayRequest now requested = true := by
  simp [may_request, mayRequest]

theorem link_covers_request (sameLoss : Bool) (requested recorded : Int) :
    covers_request sameLoss requested recorded ↔ coversRequest sameLoss requested recorded = true := by
  cases sameLoss <;> simp [covers_request, coversRequest]

theorem the_receipt_outlives_the_first_observation {now requested recorded : Int} {sameLoss : Bool}
    (live : may_request now requested) (covers : covers_request sameLoss requested recorded) :
    sameLoss = true ∧ now < recorded :=
  a_fence_covers_the_admitted_interval ((link_may_request _ _).mp live) ((link_covers_request _ _ _).mp covers)

#print axioms link_may_request
#print axioms link_covers_request
#print axioms the_receipt_outlives_the_first_observation

end RTDB.Link.loss_view
