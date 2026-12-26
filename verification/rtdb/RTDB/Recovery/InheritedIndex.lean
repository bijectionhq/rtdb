import Std

/-! A filtered birth must report the coverage it took from its parent.
An unfiltered fork can omit the section exactly when the parent had every entry. -/

set_option autoImplicit false

namespace RTDB.Recovery.InheritedIndex

def complete (recorded : Option Bool) (filtered : Bool) : Bool :=
  recorded.getD (!filtered)

def record (whole filtered : Bool) : Option Bool :=
  if filtered || !whole then some whole else none

theorem restored (whole filtered : Bool) :
    complete (record whole filtered) filtered = whole := by
  cases whole <;> cases filtered <;> rfl

def fork (whole filtered : Bool) : Bool := complete (record whole filtered) filtered

/-- No sequence of filtered and unfiltered copies repairs a missing index. -/
theorem descendants (whole : Bool) (births : List Bool) :
    births.foldl fork whole = whole := by
  induction births with
  | nil => rfl
  | cons filtered rest ih =>
      rw [List.foldl_cons, fork, restored, ih]

theorem silent_filtered (births : List Bool) :
    births.foldl fork (complete none true) = false := by
  exact descendants (complete none true) births

#print axioms restored
#print axioms descendants
#print axioms silent_filtered

end RTDB.Recovery.InheritedIndex
