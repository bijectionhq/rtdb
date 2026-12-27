import RTDB.Link.Generated
import RTDB.System.WeightedCache

namespace RTDB.Link.weighted_cache

open RTDB.System

theorem link_charged (weight : Nat) :
    charged weight = WeightedCache.charge weight := by
  unfold charged WeightedCache.charge
  split <;> omega

theorem link_is_admissible (weight capacity : Nat) :
    is_admissible weight capacity ↔ WeightedCache.fits weight capacity := by
  rfl

theorem link_is_crowded (used weight capacity : Nat) :
    is_crowded used weight capacity ↔ WeightedCache.crowded used weight capacity := by
  unfold is_crowded WeightedCache.crowded
  omega

theorem link_stores_spec (used requested capacity : Nat) :
    stores_spec used requested capacity ↔ WeightedCache.stores used requested capacity := by
  rw [WeightedCache.stores_exactly]
  unfold stores_spec WeightedCache.charge
  split <;> omega

theorem link_compact_to (last live : Nat) (bounded : live < 2 ^ 64) :
    compact_to last live = WeightedCache.compact last live := by
  by_cases h : last = 340282366920938463463374607431768211455 <;>
    simp [compact_to, WeightedCache.compact, WeightedCache.lastAge,
      clipUnsigned_nat 128 live (by omega), h]

#print axioms link_charged
#print axioms link_is_admissible
#print axioms link_is_crowded
#print axioms link_stores_spec
#print axioms link_compact_to

end RTDB.Link.weighted_cache
