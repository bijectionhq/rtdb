import RTDB.Link.Generated
import RTDB.Read.EventEvidence

namespace RTDB.Link.event_evidence

open RTDB.Read

def summaryField : EventColumn → EventEvidence.SummaryField
  | .ValidFrom | .ValidTo => .validity
  | .SystemFrom => .systemTime
  | .Recency => .recency
  | _ => .other

theorem link_checks_time (column : EventColumn) :
    checks_time column ↔ EventEvidence.checkedTime (summaryField column) := by
  cases column <;> simp [checks_time, summaryField, EventEvidence.checkedTime]

theorem link_marks_redaction (column : EventColumn) (observed : Bool) :
    marks_redaction column observed ↔ EventEvidence.redactionMarker (summaryField column) observed := by
  cases column <;> cases observed <;> simp [marks_redaction, summaryField, EventEvidence.redactionMarker]

theorem link_optional_summary (column : EventColumn) :
    optional_summary column ↔ EventEvidence.optionalSummary (summaryField column) := by
  cases column <;> simp [optional_summary, summaryField, EventEvidence.optionalSummary]

theorem a_marked_summary_is_checked {column : EventColumn} {observed : Bool}
    (marked : marks_redaction column observed) : checks_time column ∧ ¬ optional_summary column := by
  have required := EventEvidence.marked_clock_is_required ((link_marks_redaction _ _).mp marked)
  exact ⟨(link_checks_time _).mpr required.1, fun absent => required.2.1 ((link_optional_summary _).mp absent)⟩

#print axioms link_checks_time
#print axioms link_marks_redaction
#print axioms link_optional_summary
#print axioms a_marked_summary_is_checked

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
