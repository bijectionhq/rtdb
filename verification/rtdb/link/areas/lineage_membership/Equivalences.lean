import RTDB.Link.Generated
import RTDB.System.Compose.Lifecycle

/-! What one lineage register says of its database. `lineage/src/lineage/membership.rs` states every decision over these
three functions, which are the ones of Lean `Lifecycle`. -/

namespace RTDB.Link.lineage_membership

open RTDB.System.Compose

theorem link_ended (born spent : Bool) : ended born spent ↔ Lifecycle.ended born spent = true := by
  cases born <;> cases spent <;> simp [ended, Lifecycle.ended]

theorem link_bears (born spent : Bool) : bears born spent ↔ Lifecycle.bears born spent = true := by
  cases born <;> cases spent <;> simp [bears, Lifecycle.bears]

theorem link_unheld (children : Nat) (editing edges : Bool) :
    unheld children editing edges ↔ Lifecycle.unheld children editing edges = true := by
  cases editing <;> cases edges <;> simp [unheld, Lifecycle.unheld]

#print axioms link_ended
#print axioms link_bears
#print axioms link_unheld

end RTDB.Link.lineage_membership
