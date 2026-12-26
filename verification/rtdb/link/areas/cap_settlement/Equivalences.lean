import RTDB.Link.Generated
import RTDB.System.Compose.CapSettlement

/-! Which runs a cap reaches and when the child starts beyond them.
The fold projects the log position, highest inherited version and version limit to natural numbers. -/

namespace RTDB.Link.cap_settlement

open RTDB.System.Compose

theorem link_reached (capped_at : Nat) (cap : Option Nat) :
    reached capped_at cap ↔ CapSettlement.reachedBy capped_at cap = true := by
  cases cap <;> simp [reached, CapSettlement.reachedBy]

theorem link_needs_spec (capped_at : Nat) (inherited : Bool) (cap : Option Nat) (edged : Bool) :
    needs_spec capped_at inherited cap edged ↔ CapSettlement.needsCap capped_at inherited cap edged = true := by
  cases cap <;> cases inherited <;> cases edged <;>
    simp [needs_spec, reached, CapSettlement.needsCap, CapSettlement.reachedBy]

theorem link_archive_waits_spec (through : Nat) (birth cap : Option Nat) (edged : Bool) :
    archive_waits_spec through birth cap edged ↔ CapSettlement.archiveWaits through birth cap edged = true := by
  cases birth <;> cases cap <;> cases edged <;>
    simp [archive_waits_spec, reached, CapSettlement.archiveWaits, CapSettlement.needsCap, CapSettlement.reachedBy]

theorem link_line_start_spec (first : Nat) (taken : Option Nat) (limit : Nat) :
    line_start_spec first taken limit = CapSettlement.lineStart first taken limit := by
  cases taken with
  | none => rfl
  | some marker =>
    by_cases room : marker < limit
    · by_cases before : marker < first
      · have le : marker + 1 ≤ first := before
        simp [line_start_spec, CapSettlement.lineStart, room, before, Nat.max_eq_left le]
      · have le : first ≤ marker + 1 := Nat.le_trans (Nat.le_of_not_gt before) (Nat.le_succ marker)
        simp [line_start_spec, CapSettlement.lineStart, room, before, Nat.max_eq_right le]
    · simp [line_start_spec, CapSettlement.lineStart, room]

#print axioms link_line_start_spec
#print axioms link_reached
#print axioms link_needs_spec
#print axioms link_archive_waits_spec

end RTDB.Link.cap_settlement
