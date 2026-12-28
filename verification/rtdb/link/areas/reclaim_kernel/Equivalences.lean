import RTDB.Link.Generated
import RTDB.Reclaim.Policy

namespace RTDB.Link.reclaim_kernel

open RTDB.Reclaim

theorem link_history_floor_refuses (cut floor : Position) (cap : Option Int) (floorTime : Int) :
    history_floor_refuses cut floor cap floorTime ↔ RTDB.Reclaim.belowHistoryFloor cut floor cap floorTime := by
  cases cap <;> simp [history_floor_refuses, RTDB.Reclaim.belowHistoryFloor]

private def checkOf : ReadFloorEvidence → FloorCheck
  | .unavailable selected => .Unavailable selected
  | .checked greatest => .Checked greatest

private def verdictOf : Option HistoryRefusal → Except RTDB.Link.reclaim_kernel.Refusal Unit
  | none => .ok ()
  | some .unknown => .error .UnknownHistoryFloor
  | some (.below floor) => .error (.BelowFloor floor)

theorem link_history_verdict_spec (evidence : ReadFloorEvidence) :
    history_verdict_spec (checkOf evidence) = verdictOf (RTDB.Reclaim.historyVerdict evidence) := by
  cases evidence with
  | unavailable selected => cases selected <;> simp [checkOf, history_verdict_spec, historyVerdict, verdictOf]
  | checked greatest => cases greatest <;> rfl

end RTDB.Link.reclaim_kernel
