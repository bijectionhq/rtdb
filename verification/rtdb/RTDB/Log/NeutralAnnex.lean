import Std

/-! The model accepts only 0 and 1 as presence tags. Logkeeper now owns the annex codec. -/

set_option autoImplicit false

namespace RTDB.Log.NeutralAnnex

def appendTag (hasAppend : Bool) : UInt8 := if hasAppend then 1 else 0

def readTag (byte : UInt8) : Option Bool :=
  if byte = 0 then some false else if byte = 1 then some true else none

/-- Every accepted byte is the unique encoding of the decoded presence bit. -/
theorem tag_iff (byte : UInt8) (hasAppend : Bool) :
    readTag byte = some hasAppend ↔ byte = appendTag hasAppend := by
  by_cases zero : byte = 0
  · subst byte
    cases hasAppend <;> decide
  by_cases one : byte = 1
  · subst byte
    cases hasAppend <;> decide
  cases hasAppend <;> simp [readTag, appendTag, zero, one]

end RTDB.Log.NeutralAnnex
