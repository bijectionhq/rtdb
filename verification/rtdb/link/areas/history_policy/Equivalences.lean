import RTDB.Link.Generated
import RTDB.Core.KeyHorizon

/-! `cell-records/src/records/history_window.rs` `within` and `holds`, the contracts of the two bounds of `HistoryPolicy`, are the
definitions of Lean `RTDB.Core.KeyHorizon`. -/

namespace RTDB.Link.history_policy

open RTDB.Core

theorem link_within (shortest longest window : Nat) :
    within shortest longest window ↔ KeyHorizon.windowWithin shortest longest window := by
  simp [within, KeyHorizon.windowWithin]

theorem link_holds (shortest most default longest : Nat) :
    holds shortest most default longest ↔ KeyHorizon.policyHolds shortest most default longest := by
  simp [holds, within, KeyHorizon.policyHolds, KeyHorizon.windowWithin]

#print axioms link_within
#print axioms link_holds

end RTDB.Link.history_policy
