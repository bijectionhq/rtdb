import RTDB.Link.Generated
import RTDB.Writer.ReadPin

namespace RTDB.Link.read_pin

open RTDB.Writer

theorem link_earlier_spec (left right : Int) :
    earlier_spec left right = ReadPin.earlier left right := by
  by_cases h : left < right
  · simp [earlier_spec, ReadPin.earlier, h, Int.min_eq_left (Int.le_of_lt h)]
  · simp [earlier_spec, ReadPin.earlier, h, Int.min_eq_right (by omega : right ≤ left)]

#print axioms link_earlier_spec

end RTDB.Link.read_pin
