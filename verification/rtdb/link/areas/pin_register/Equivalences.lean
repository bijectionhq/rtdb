import RTDB.Link.Generated
import RTDB.Core.PinRegister

namespace RTDB.Link.pin_register

open RTDB.Core.PinRegister

theorem link_later_record (prior incoming : Option Nat) :
    later_record prior incoming ↔ later prior incoming := by
  cases prior <;> cases incoming <;> simp [later_record, later]

theorem link_original_record (prior incoming : Option Nat) :
    original_record prior incoming = original prior incoming := by
  cases prior <;> rfl

theorem link_fresh_release (armed request : Bool) :
    fresh_release armed request ↔ freshRelease armed request := by
  cases armed <;> cases request <;> simp [fresh_release, freshRelease]

theorem link_enrollment_shape (started armed read : Bool) (cursor position : Nat) :
    enrollment_shape started armed read cursor position ↔ enrollment started armed read cursor position := by
  cases started <;> cases armed <;> cases read <;> simp [enrollment_shape, enrollment]

theorem link_cursor_continues (follows : Bool) (held incoming : Int) :
    cursor_continues follows held incoming ↔ continuesAt follows held incoming := by
  simp [cursor_continues, continuesAt]

theorem link_initial_record (generation position : Nat) :
    initial_record generation position ↔ initial generation position := by
  simp [initial_record, initial]

def windowOf : Verdict → Window
  | .fits => .Fits
  | .early => .EndsEarly
  | .long => .TooLong

theorem link_window_result (fits early : Bool) :
    window_result fits early = windowOf (window fits early) := by
  cases fits <;> cases early <;> rfl

theorem link_notice_length (counted : Option Nat) (whole : Nat) :
    notice_length counted whole = notice counted whole := by
  cases counted <;> rfl

theorem link_live_tombstone (entry : Option Bool) :
    live_tombstone entry ↔ closed entry := by
  cases entry <;> simp [live_tombstone, closed]

theorem link_equal_tombstones (names deadlines : Bool) :
    equal_tombstones names deadlines ↔ sameEntry names deadlines := by
  simp [equal_tombstones, sameEntry]

theorem link_refusal_fenced (onRefusal refused : Bool) :
    refusal_fenced onRefusal refused ↔ fenced onRefusal refused := by
  simp [refusal_fenced, fenced]

theorem link_class_index (read durable : Bool) :
    class_index read durable = classIndex read durable := by
  cases read <;> cases durable <;> rfl

theorem link_needs_victim (room : Bool) :
    needs_victim room ↔ mustEvict room := by
  cases room <;> simp [needs_victim, mustEvict]

theorem link_evict_before (leftOpen : Bool) (a : Int) (rightOpen : Bool) (b : Int) (smaller : Bool) :
    evict_before leftOpen a rightOpen b smaller ↔ before leftOpen a rightOpen b smaller := by
  cases leftOpen <;> cases rightOpen <;> simp [evict_before, before]

theorem link_has_members (size : Nat) :
    has_members size ↔ hasMembers size := by
  unfold has_members hasMembers
  omega

end RTDB.Link.pin_register
