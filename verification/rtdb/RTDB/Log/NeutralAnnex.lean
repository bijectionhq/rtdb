import Std

/-! The annex of a head is one value, and one byte in it says whether a row-deadline append is pending
(`rust/crates/log/src/head_annex_step.rs`). No other byte is accepted there. -/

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
