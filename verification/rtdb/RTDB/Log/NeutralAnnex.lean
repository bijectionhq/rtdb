import Std

/-! The neutral record holds a pending row-deadline append, lineage namespaces, or both.
An inline head can already carry that append without a neutral digest. -/

set_option autoImplicit false

namespace RTDB.Log.NeutralAnnex

def appendTag (hasAppend : Bool) : UInt8 := if hasAppend then 1 else 0

def readTag (byte : UInt8) : Option Bool :=
  if byte = 0 then some false else if byte = 1 then some true else none

def pending (direct : Bool) (neutral : Option Bool) : Prop :=
  direct = true ∨ neutral = some true

def present (hasAppend : Bool) (namespaces : Nat) : Prop :=
  hasAppend = true ∨ 0 < namespaces

def namespaceChunk (remaining : Nat) : Option Bool :=
  if remaining = 0 then some false else if 32 ≤ remaining then some true else none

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

/-- Moving an append into a neutral record preserves whether an edit must wait. -/
theorem separates_append (hasAppend : Bool) :
    pending false (readTag (appendTag hasAppend)) ↔ pending hasAppend none := by
  rw [(tag_iff (appendTag hasAppend) hasAppend).mpr rfl]
  simp [pending]

/-- A named neutral record without an append must supply a namespace. -/
theorem stamps_required {byte : UInt8} {hasAppend : Bool} {namespaces : Nat}
    (decoded : readTag byte = some hasAppend) (named : present hasAppend namespaces)
    (idle : ¬ pending false (readTag byte)) : 0 < namespaces := by
  rcases named with appending | stamps
  · exact (idle (Or.inr (decoded.trans (congrArg some appending)))).elim
  · exact stamps

/-- A nonempty tail shorter than one namespace cannot terminate a valid record. -/
theorem partial_iff (remaining : Nat) :
    namespaceChunk remaining = none ↔ 0 < remaining ∧ remaining < 32 := by
  by_cases empty : remaining = 0
  · simp [namespaceChunk, empty]
  by_cases full : 32 ≤ remaining
  · simp [namespaceChunk, empty, full, Nat.not_lt.mpr full]
  · simp [namespaceChunk, empty, full, Nat.pos_of_ne_zero empty, Nat.lt_of_not_ge full]

/-- The suffix after the control bytes has a unique split.
A collection claim takes three words and retained slots take another four. -/
def collectionPrefix (total : Nat) : Option Nat :=
  if total = 0 ∨ total = 32 then some 0
  else if total = 8 ∨ total = 40 then some 8
  else if total = 24 ∨ total = 56 then some 24
  else none

theorem collection_prefix_iff (total width : Nat) :
    collectionPrefix total = some width ↔
      (width = 0 ∨ width = 8 ∨ width = 24) ∧ (total = width ∨ total = width + 32) := by
  unfold collectionPrefix
  split <;> (try split) <;> (try split) <;> simp <;> omega

theorem tail_round_trip (width : Nat) (retained : Bool)
    (legal : width = 0 ∨ width = 8 ∨ width = 24) :
    collectionPrefix (width + if retained then 32 else 0) = some width := by
  rw [collection_prefix_iff]
  exact ⟨legal, by cases retained <;> simp⟩

end RTDB.Log.NeutralAnnex
