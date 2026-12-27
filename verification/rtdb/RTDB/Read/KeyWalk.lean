import Std

set_option autoImplicit false

namespace RTDB.Read.KeyWalk

/-- The order bits compare the first key with the second in either direction. -/
def ahead (reverse lt gt : Bool) : Bool :=
  (reverse && gt) || (!reverse && lt)

def inside (below unbounded beforeEnd : Bool) : Bool :=
  !(below || (!unbounded && !beforeEnd))

def disjoint (bounded overlaps : Bool) : Bool := bounded && !overlaps

def openRange (unbounded ordered : Bool) : Bool := unbounded || ordered

def remaining (later again same : Bool) : Bool :=
  if again then later || same else later

def settled (later : Bool) : Bool := !later

/-- Without replay, the settled prefix and the continuation partition the keys. -/
theorem partition (later same : Bool) :
    remaining later false same = !settled later := by
  simp [remaining, settled]

/-- Replay adds only the cursor itself to the continuation. -/
theorem replay (later same : Bool) :
    (settled later && remaining later true same) = (settled later && same) := by
  cases later <;> rfl

theorem reverse_order (reverse lt gt : Bool) :
    ahead (!reverse) gt lt = ahead reverse lt gt := by
  cases reverse <;> simp [ahead]

theorem span_exact (below unbounded beforeEnd : Bool) :
    inside below unbounded beforeEnd = true ↔
      below = false ∧ openRange unbounded beforeEnd = true := by
  simp [inside, openRange]

/-- No decision while another range and candidate budget remain.
A final range takes precedence even if the candidate limit was exceeded. -/
def stop (next ranges candidates limit : Nat) : Option Bool :=
  if ranges ≤ next then some false
  else if limit < candidates then some true else none

/-- No continuation, a marked continuation, or an unmarked gap. -/
def finish (left marked : Bool) : Option Bool :=
  if !left then none else if marked then some true else some false

theorem exhausted (next ranges candidates limit : Nat) :
    stop next ranges candidates limit = some false ↔ ranges ≤ next := by
  unfold stop
  split <;> simp_all

theorem must_mark (next ranges candidates limit : Nat) (left marked : Bool)
    (done : stop next ranges candidates limit = some left) :
    finish left marked = some false ↔
      next < ranges ∧ limit < candidates ∧ marked = false := by
  unfold stop at done
  split at done
  · simp_all [finish, Nat.not_lt_of_ge]
  · split at done <;> simp_all [finish]

end RTDB.Read.KeyWalk
