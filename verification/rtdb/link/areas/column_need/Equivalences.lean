import RTDB.Link.Generated
import RTDB.Query.Columns

namespace RTDB.Link.column_need

open RTDB.Query.Columns

def useOf : Operator → InputUse
  | .Projection | .Group => .computed
  | .Passing | .Join => .carried
  | .Distinct | .Set | .Numbered | .Applied => .whole

def isJoin : Operator → Bool
  | .Join => true
  | _ => false

theorem link_asked_spec (op : Operator) (required read : Bool) :
    asked_spec op required read ↔ asks (useOf op) required read = true := by
  cases op <;> simp [asked_spec, asks, useOf]

theorem link_stays (required volatile : Bool) :
    stays required volatile ↔ keepsOutput required volatile = true := by
  simp [stays, keepsOutput]

theorem link_needs_witness (op : Operator) (requested : Nat) :
    needs_witness op requested ↔ needsWitness (isJoin op) requested = true := by
  cases op <;> simp [needs_witness, needsWitness, isJoin]

theorem link_order_source {T : Type} [Nonempty T] (requested declared : Nat) (source : T) :
    order_source requested declared source = orderSource requested declared source := by
  simp [order_source, orderSource]

#print axioms link_asked_spec
#print axioms link_stays
#print axioms link_needs_witness
#print axioms link_order_source

end RTDB.Link.column_need
