import Std

/-! Exact costs of checking packet paths and the boundaries of the two readers.
The overlap includes the incoming packet before its continuation.
A roll instead retires the old path in full. -/

set_option autoImplicit false

namespace RTDB.Log.PacketPath

def overlapCount (held links : Nat) := min held (links + 1)

def pathBalance (scanned retired left supplied : Nat) : Prop :=
  supplied = scanned + retired + left

/-- After a successful comparison the longer unspent suffix remains. -/
theorem survivor_iff (held links left : Nat) :
    pathBalance (overlapCount held links) 0 left (held + links) ↔
      left = max (held - 1) links := by
  unfold pathBalance overlapCount
  omega

theorem roll_iff (held links left : Nat) :
    pathBalance 0 held left (held + links) ↔ left = links := by
  unfold pathBalance
  omega

/-- A prefix and its next step account for the whole stream without charging a link twice. -/
theorem extend_balance {scanned retired held supplied comparisons dropped left links : Nat}
    (prior : pathBalance scanned retired held supplied)
    (step : pathBalance comparisons dropped left (held + links)) :
    pathBalance (scanned + comparisons) (retired + dropped) left (supplied + links) := by
  unfold pathBalance at *
  omega

def rollVisits (between : Nat) := between.succ

theorem direct_roll_iff (between : Nat) : rollVisits between = 1 ↔ between = 0 := by
  unfold rollVisits
  omega

def rejectedAt (inspected total : Nat) : Prop :=
  ∃ index < total, inspected = index + 1

theorem rejection_index (inspected total : Nat) :
    rejectedAt inspected total ↔ 0 < inspected ∧ inspected ≤ total := by
  constructor
  · rintro ⟨index, less, eq⟩
    omega
  · intro bounds
    exact ⟨inspected - 1, by omega, by omega⟩

def hasGenesis (wire suffix : Nat) : Prop :=
  ∃ size > 0, wire = size + suffix

theorem genesis_iff (wire suffix : Nat) : hasGenesis wire suffix ↔ suffix < wire := by
  constructor
  · rintro ⟨size, pos, eq⟩
    omega
  · intro longer
    exact ⟨wire - suffix, by omega, by omega⟩

end RTDB.Log.PacketPath
