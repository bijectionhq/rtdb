import Std

set_option autoImplicit false

namespace RTDB.System.WeightedCache

def charge (requested : Nat) : Nat := max 1 requested

def fits (weight capacity : Nat) : Prop := weight ≤ capacity

def crowded (used weight capacity : Nat) : Prop := capacity < used + weight

def stores (used requested capacity : Nat) : Prop :=
  fits (charge requested) capacity ∧ ¬ crowded used (charge requested) capacity

theorem stores_exactly (used requested capacity : Nat) :
    stores used requested capacity ↔ used + charge requested ≤ capacity := by
  unfold stores fits crowded
  omega

/-- Rejecting a request larger than the entire cache cannot be avoided by eviction. -/
theorem too_heavy (used requested capacity : Nat) (refused : ¬ fits (charge requested) capacity) :
    crowded used (charge requested) capacity := by
  unfold fits at refused
  unfold crowded
  omega

/-- Removing an existing charge strictly reduces usage.
The next retry fits precisely when the released charge covered the deficit. -/
theorem retry {used requested capacity removed : Nat}
    (held : charge removed ≤ used) :
    used - charge removed < used ∧
      (¬ crowded (used - charge removed) (charge requested) capacity ↔
        used + charge requested ≤ capacity + charge removed) := by
  unfold charge at held ⊢
  unfold crowded
  omega

def lastAge : Nat := 340282366920938463463374607431768211455

/-- At exhaustion, assigning ages from one in recency order leaves the count as the new base. -/
def compact (last live : Nat) : Option Nat :=
  if last = lastAge then some live else none

theorem fresh_after_compaction {last live base : Nat} (bounded : live < 2 ^ 64)
    (packed : compact last live = some base) :
    base + 1 ≤ lastAge ∧ ∀ rank : Nat, rank < live → rank + 1 < base + 1 := by
  unfold compact at packed
  split at packed
  · have same := Option.some.inj packed
    unfold lastAge
    constructor
    · omega
    · intro rank held
      omega
  · contradiction

end RTDB.System.WeightedCache
