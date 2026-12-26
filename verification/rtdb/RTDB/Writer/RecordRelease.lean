import Std

set_option autoImplicit false

/-! A released record can still protect a restore marker.
Its signature alone cannot exempt it from puncture, and a failed read cannot establish that the marker is absent. -/

namespace RTDB.Writer.RecordRelease

def checkedOpening {T E : Type} (candidate : T) : Except E Bool → Except E (Option T)
  | .ok true => .ok (some candidate)
  | .ok false => .ok none
  | .error reason => .error reason

theorem opening_iff {T E : Type} (candidate shown : T) (check : Except E Bool) :
    checkedOpening candidate check = .ok (some shown) ↔ check = .ok true ∧ candidate = shown := by
  cases check with
  | error reason => simp [checkedOpening]
  | ok agrees => cases agrees <;> simp [checkedOpening]

theorem unresolved_is_not_disagreement {T E : Type} (candidate : T) (reason : E) :
    checkedOpening candidate (.error reason) = .error reason ∧
      checkedOpening candidate (.error reason) ≠ .ok none := by
  simp [checkedOpening]

def placed (position version slot stream addressed : Nat) : Prop :=
  position = slot ∧ version = addressed ∧ stream = 0

theorem one_location {position version a b s t x y : Nat}
    (first : placed position version a s x) (second : placed position version b t y) :
    a = b ∧ x = y ∧ s = 0 ∧ t = 0 :=
  ⟨first.1.symm.trans second.1, first.2.1.symm.trans second.2.1, first.2.2, second.2.2⟩

inductive Evidence (E : Type) where
  | noDigest
  | gone
  | restored
  | other
  | disagrees
  | unknown (reason : E)

variable {E : Type}

def release : Evidence E → Except E Bool
  | .unknown reason => .error reason
  | .restored | .gone => .ok false
  | .noDigest | .other | .disagrees => .ok true

theorem release_iff (evidence : Evidence E) :
    release evidence = .ok true ↔ evidence = .noDigest ∨ evidence = .other ∨ evidence = .disagrees := by
  cases evidence <;> simp [release]

theorem unreadable (reason : E) : release (.unknown reason) = .error reason := rfl

end RTDB.Writer.RecordRelease
