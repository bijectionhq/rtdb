import RTDB.Link.Generated
import RTDB.System.Compose.LineageChain

/-! What a register says while a chain of ledgers is gathered. `lineage/src/lineage/chain.rs` states `is_missing`,
`is_born_here`, `is_born_above` and `loss` over these functions, which are the ones of Lean `LineageChain`. -/

namespace RTDB.Link.lineage_chain

open RTDB.System.Compose

theorem link_missing (needed present : Bool) :
    missing needed present ↔ LineageChain.isMissing needed present = true := by
  cases needed <;> cases present <;> simp [missing, LineageChain.isMissing]

theorem link_born_here (ancestors succeeds abroad : Bool) :
    born_here ancestors succeeds abroad ↔ LineageChain.bornHere ancestors succeeds abroad = true := by
  cases ancestors <;> cases succeeds <;> cases abroad <;> simp [born_here, LineageChain.bornHere]

theorem link_born_above (ancestors founded abroad : Bool) :
    born_above ancestors founded abroad ↔ LineageChain.bornAbove ancestors founded abroad = true := by
  cases ancestors <;> cases founded <;> cases abroad <;>
    simp [born_above, born_here, LineageChain.bornAbove, LineageChain.bornHere]

theorem link_joins (spent recorded : Bool) :
    joins spent recorded ↔ LineageChain.joinsBy spent recorded = true := by
  cases spent <;> cases recorded <;> simp [joins, LineageChain.joinsBy]

theorem link_broken (listed spent recorded : Bool) :
    broken listed spent recorded ↔ LineageChain.isBroken listed spent recorded = true := by
  cases listed <;> cases spent <;> cases recorded <;> simp [broken, LineageChain.isBroken]

#print axioms link_missing
#print axioms link_born_here
#print axioms link_born_above
#print axioms link_joins
#print axioms link_broken

end RTDB.Link.lineage_chain
