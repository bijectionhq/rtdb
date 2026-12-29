import RTDB.Link.Generated
import RTDB.Read.WireReply

namespace RTDB.Link.wire_reply

open RTDB.Read.WireReply

def refusalOf {D : Type} : FieldRefusal D → Refusal D
  | .UnreadAnswer detail => .unread detail
  | .InvalidArgument detail => .invalid detail

def admissionOf {T E : Type} : Admission T E → Except E (Option T)
  | .Decode frame => .ok (some frame)
  | .OverBudget => .ok none
  | .Refused reason => .error reason

theorem link_field_refusal {D : Type} [Nonempty D] (missing : Bool) (detail : D) :
    refusalOf (field_refusal missing detail) = fieldRefusal missing detail := by
  cases missing <;> rfl

theorem link_admit_frame {T E : Type} [Nonempty T] [Nonempty E]
    (frame : T) (checked : Except E Bool) :
    admissionOf (admit_frame frame checked) = admitFrame frame checked := by
  cases checked with
  | error reason => rfl
  | ok affordable => cases affordable <;> rfl

theorem decoded_frame_is_original {T E : Type} [Nonempty T] [Nonempty E]
    (frame delivered : T) (checked : Except E Bool) :
    admissionOf (admit_frame frame checked) = .ok (some delivered) ↔
      checked = .ok true ∧ frame = delivered := by
  rw [link_admit_frame, decode_iff]

#print axioms link_field_refusal
#print axioms link_admit_frame
#print axioms decoded_frame_is_original

end RTDB.Link.wire_reply
