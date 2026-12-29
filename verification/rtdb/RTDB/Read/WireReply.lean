import Std

namespace RTDB.Read.WireReply

variable {D T E : Type}

inductive Refusal (D : Type) where
  | unread (detail : D)
  | invalid (detail : D)

def fieldRefusal (missing : Bool) (detail : D) : Refusal D :=
  match missing with
  | true => .unread detail
  | false => .invalid detail

/-- A failed walk retains its error.
A successful walk with insufficient budget withholds the frame. -/
def admitFrame (frame : T) : Except E Bool → Except E (Option T)
  | .error reason => .error reason
  | .ok false => .ok none
  | .ok true => .ok (some frame)

theorem decode_iff (frame delivered : T) (checked : Except E Bool) :
    admitFrame frame checked = .ok (some delivered) ↔ checked = .ok true ∧ frame = delivered := by
  cases checked with
  | error reason => simp [admitFrame]
  | ok affordable => cases affordable <;> simp [admitFrame]

theorem over_budget_iff (frame : T) (checked : Except E Bool) :
    admitFrame frame checked = .ok none ↔ checked = .ok false := by
  cases checked with
  | error reason => simp [admitFrame]
  | ok affordable => cases affordable <;> simp [admitFrame]

theorem refused_iff (frame : T) (checked : Except E Bool) (reason : E) :
    admitFrame frame checked = .error reason ↔ checked = .error reason := by
  cases checked with
  | error fault => simp [admitFrame]
  | ok affordable => cases affordable <;> simp [admitFrame]

theorem unread_iff (frame : T) (missing : Bool) (detail reported : D) :
    admitFrame frame (.error (fieldRefusal missing detail)) = .error (.unread reported) ↔
      missing = true ∧ detail = reported := by
  rw [refused_iff]
  cases missing <;> simp [fieldRefusal]

end RTDB.Read.WireReply
