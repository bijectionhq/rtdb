import RTDB.Link.Generated
import RTDB.Query.Periods

namespace RTDB.Link.period_relation

open RTDB.Core (Span)

/-- `period_relation::holds`, the contract of `contains_point`, is `Span.mem`. -/
theorem link_holds (lower upper point : Int) :
    RTDB.Link.period_relation.holds lower upper point ↔ Span.mem ⟨lower, upper⟩ point := by
  unfold RTDB.Link.period_relation.holds Span.mem
  exact Iff.rfl

/-- `period_relation::covers`, the contract of `contains`, is `Periods.covers`. -/
theorem link_covers (outerLower outerUpper innerLower innerUpper : Int) :
    RTDB.Link.period_relation.covers outerLower outerUpper innerLower innerUpper ↔
      RTDB.Query.Periods.covers ⟨outerLower, outerUpper⟩ ⟨innerLower, innerUpper⟩ := by
  unfold RTDB.Link.period_relation.covers RTDB.Query.Periods.covers
  exact Iff.rfl

/-- `period_relation::spans`, the contract of `nonempty`, is `Span.nonempty`. -/
theorem link_spans (lower upper : Int) :
    RTDB.Link.period_relation.spans lower upper ↔ Span.nonempty ⟨lower, upper⟩ = true := by
  unfold RTDB.Link.period_relation.spans Span.nonempty
  simp

#print axioms link_holds
#print axioms link_covers
#print axioms link_spans

end RTDB.Link.period_relation
