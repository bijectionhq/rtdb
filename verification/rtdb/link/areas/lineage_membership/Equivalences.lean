import RTDB.Link.Generated
import RTDB.System.Compose.Lifecycle

/-! What one lineage register says of its database. `lineage/src/lineage/membership.rs` states every decision over these
functions, which are the ones of Lean `Lifecycle`. -/

namespace RTDB.Link.lineage_membership

open RTDB.System.Compose

theorem link_ended_spec (born spent : Bool) : ended_spec born spent ↔ Lifecycle.ended born spent = true := by
  cases born <;> cases spent <;> simp [ended_spec, Lifecycle.ended]

theorem link_bears_spec (born spent : Bool) : bears_spec born spent ↔ Lifecycle.bears born spent = true := by
  cases born <;> cases spent <;> simp [bears_spec, Lifecycle.bears]

theorem link_unheld (children : Nat) (editing edges : Bool) :
    unheld children editing edges ↔ Lifecycle.unheld children editing edges = true := by
  cases editing <;> cases edges <;> simp [unheld, Lifecycle.unheld]

theorem link_opens_spec (spent closed : Bool) : opens_spec spent closed ↔ Lifecycle.opens spent closed = true := by
  cases spent <;> cases closed <;> simp [opens_spec, Lifecycle.opens]

theorem link_admits_spec (spent closed edge : Bool) : admits_spec spent closed edge ↔ Lifecycle.admits spent closed edge = true := by
  cases spent <;> cases closed <;> cases edge <;> simp [admits_spec, Lifecycle.admits]

theorem link_starts (spent editing : Bool) : starts spent editing ↔ Lifecycle.starts spent editing = true := by
  cases spent <;> cases editing <;> simp [starts, Lifecycle.starts]

def finishOf : Lifecycle.Finish → Finish
  | .link => .Link
  | .withdraw => .Withdraw
  | .leave => .Leave
  | .keep => .Keep
  | .uncount => .Uncount

theorem link_leaves_spec (how : Lifecycle.Finish) : leaves_spec (finishOf how) ↔ Lifecycle.leaves how = true := by
  cases how <;> simp [leaves_spec, Lifecycle.leaves, finishOf]

#print axioms link_ended_spec
#print axioms link_bears_spec
#print axioms link_unheld
#print axioms link_opens_spec
#print axioms link_admits_spec
#print axioms link_starts
#print axioms link_leaves_spec

end RTDB.Link.lineage_membership
