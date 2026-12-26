import RTDB.Link.Generated
import RTDB.Transaction.Predecessor

namespace RTDB.Link.predecessor_step

open RTDB.Transaction

theorem link_ends_in_spec (expiry basis : Int) (through : Option Int) :
    ends_in_spec expiry basis through ↔ Predecessor.expired expiry basis through := by
  cases through <;> simp [ends_in_spec, Predecessor.expired]

def editOf : Predecessor.Edit → EditAt
  | .before => .Before
  | .told pos => .Told pos
  | .ahead => .Ahead
  | .untold => .Untold

theorem link_edit_at_spec (atPos : Option Nat) (time : Int) (basis : Nat) (clock : Int) (latest : Nat) :
    edit_at_spec atPos time basis clock latest = editOf (Predecessor.locate atPos time basis clock latest) := by
  cases atPos with
  | none =>
    by_cases earlier : clock ≤ time <;> simp [edit_at_spec, Predecessor.locate, editOf, earlier]
  | some pos =>
    by_cases future : latest < pos <;> by_cases seen : pos ≤ basis <;>
      simp [edit_at_spec, Predecessor.locate, editOf, future, seen]

#print axioms link_edit_at_spec
#print axioms link_ends_in_spec

end RTDB.Link.predecessor_step
