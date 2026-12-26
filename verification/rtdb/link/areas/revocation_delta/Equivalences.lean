import RTDB.Link.Generated
import RTDB.Read.RevocationDelta

namespace RTDB.Link.revocation_delta

theorem link_preserves (observed : Option Bool) :
    preserves observed ↔ RTDB.Read.RevocationDelta.preserved observed := by
  cases observed with
  | none => simp [preserves, RTDB.Read.RevocationDelta.preserved]
  | some value => cases value <;> simp [preserves, RTDB.Read.RevocationDelta.preserved]

/-- At each row visited by the delta walk, only a vacant principal yields an addition.
An occupied principal must carry the same row or cause a refusal. -/
theorem link_news {Key Row : Type} [DecidableEq Row]
    (held view : Key → Option Row) (k : Key) (row : Row) (seen : view k = some row) :
    let answer := (held k).map fun prior => decide (prior = row)
    (news answer = .New ↔ RTDB.Read.RevocationDelta.addition held view k = some row) ∧
    (news answer = .Known ↔ held k = some row) ∧
    (news answer = .Conflicting ↔ held k ≠ none ∧ held k ≠ some row) := by
  cases h : held k with
  | none => simp [news, RTDB.Read.RevocationDelta.addition, h, seen]
  | some prior =>
    by_cases same : prior = row <;>
      simp [news, RTDB.Read.RevocationDelta.addition, h, same]

#print axioms link_preserves
#print axioms link_news

end RTDB.Link.revocation_delta
