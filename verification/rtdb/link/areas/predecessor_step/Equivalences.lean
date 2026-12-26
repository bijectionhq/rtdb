import RTDB.Link.Generated
import RTDB.Transaction.Predecessor

namespace RTDB.Link.predecessor_step

open RTDB.Transaction

theorem link_ends_in_spec (expiry basis : Int) (through : Option Int) :
    ends_in_spec expiry basis through ↔ Predecessor.expired expiry basis through := by
  cases through <;> simp [ends_in_spec, Predecessor.expired]

#print axioms link_ends_in_spec

end RTDB.Link.predecessor_step
