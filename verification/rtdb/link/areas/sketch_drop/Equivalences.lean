import RTDB.Link.Generated
import RTDB.Multi.RootSketches

/-! `catalog/src/registry/sketch_drop.rs` `stale` and `raised`, the contracts of `must_drop` and `covered_through` in Verus
area `sketch_drop`, are Lean `RTDB.Multi.RootSketches.stale` and `raised`. -/

namespace RTDB.Link.sketch_drop

theorem link_stale (dropped : Option Int) (erase : Int) :
    stale dropped erase ↔ RTDB.Multi.RootSketches.stale dropped erase = true := by
  cases dropped <;> simp [stale, RTDB.Multi.RootSketches.stale]

theorem link_raised (dropped : Option Int) (through : Int) :
    raised dropped through = RTDB.Multi.RootSketches.raised dropped through := by
  cases dropped with
  | none => simp [raised, RTDB.Multi.RootSketches.raised]
  | some last => by_cases below : last < through <;> simp [raised, RTDB.Multi.RootSketches.raised, below]

#print axioms link_stale
#print axioms link_raised

end RTDB.Link.sketch_drop
