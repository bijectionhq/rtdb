import RTDB.Link.Generated
import RTDB.Read.EventEvidence

namespace RTDB.Link.event_evidence

open RTDB.Read

def operation : Leg → EventEvidence.Operation
  | .Delete => .delete
  | .Erase => .erase
  | .Put => .put
  | .Redacted => .redacted

theorem link_may_keep_admission (leg : Leg) (bytes : Nat) :
    may_keep_admission leg bytes ↔ EventEvidence.admission (operation leg) bytes := by
  cases leg <;> simp [may_keep_admission, operation, EventEvidence.admission]

theorem link_may_name_units (leg : Leg) :
    may_name_units leg ↔ EventEvidence.namesUnits (operation leg) := by
  cases leg <;> simp [may_name_units, operation, EventEvidence.namesUnits]

theorem link_is_identified (positioned originated : Bool) :
    is_identified positioned originated ↔ EventEvidence.identified positioned originated := by
  cases positioned <;> cases originated <;> simp [is_identified, EventEvidence.identified]

theorem link_may_stand (leg : Leg) (positioned originated empty : Bool) :
    may_stand leg positioned originated empty ↔ EventEvidence.stands (operation leg) positioned originated empty := by
  cases leg <;> cases empty <;> simp [may_stand, operation, EventEvidence.stands, EventEvidence.identified]

#print axioms link_may_keep_admission
#print axioms link_may_name_units
#print axioms link_is_identified
#print axioms link_may_stand

end RTDB.Link.event_evidence
