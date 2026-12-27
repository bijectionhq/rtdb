import RTDB.Link.Generated
import RTDB.System.Multi.CellLifecycle

namespace RTDB.Link.cell_lifecycle

open RTDB.System.Multi

theorem link_completion_matches (expected epoch version writer : Nat) :
    completion_matches expected epoch version writer ↔
      CellLifecycle.completionMatches expected epoch version writer := by
  simp [completion_matches, CellLifecycle.completionMatches]

theorem link_may_check (planned version : Nat) :
    may_check planned version ↔ CellLifecycle.mayCheck planned version := by
  simp [may_check, CellLifecycle.mayCheck]

theorem link_may_hold (quarantined retired resuming room : Bool) :
    may_hold quarantined retired resuming room ↔
      CellLifecycle.mayHold quarantined retired resuming room := by
  cases quarantined <;> cases retired <;> cases resuming <;> cases room <;>
    simp [may_hold, CellLifecycle.mayHold]

end RTDB.Link.cell_lifecycle
