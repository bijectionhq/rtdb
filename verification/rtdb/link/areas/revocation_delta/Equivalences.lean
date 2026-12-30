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
    news ((held k).map fun prior => decide (prior = row)) =
      if RTDB.Read.RevocationDelta.addition held view k = some row then .New
      else if held k = some row then .Known
      else .Conflicting := by
  cases h : held k with
  | none => simp [news, RTDB.Read.RevocationDelta.addition, h, seen]
  | some prior =>
    by_cases same : prior = row <;>
      simp [news, RTDB.Read.RevocationDelta.addition, h, same]

open RTDB.Read.RevocationDelta

/-- The coverage walk checks each accepted row against the new snapshot.
The delta walk checks each observed row against the predecessor. -/
theorem coverage_by_news {Key Row : Type} [DecidableEq Row] (held view : Key → Option Row) :
    (∀ k row, held k = some row →
      news ((view k).map fun current => decide (current = row)) = .Known) ↔ covers held view := by
  rw [covers_iff]
  constructor
  · intro known k row prior
    have h := link_news view held k row prior
    rw [known k row prior] at h
    cases hv : view k with
    | none => simp [addition, hv, prior] at h
    | some seen =>
      by_cases same : seen = row
      · subst same; rfl
      · simp [addition, hv, same] at h
  · intro complete k row prior
    have h := link_news view held k row prior
    have hv := complete k row prior
    rw [hv] at h ⊢
    simpa [addition, hv] using h

/-- An observation can race an ingestion and omit rows already in the predecessor.
For a successful walk, an empty delta means the predecessor covers the observation. -/
theorem empty_delta_iff_covered {Key Row : Type} [DecidableEq Row]
    (held view : Key → Option Row)
    (compatible : ∀ k row, view k = some row →
      news ((held k).map fun prior => decide (prior = row)) ≠ .Conflicting) :
    (∀ k, addition held view k = none) ↔ covers view held := by
  rw [covers_iff]
  constructor
  · intro empty k row seen
    have step := link_news held view k row seen
    have ok := compatible k row seen
    by_cases changed : held k = some row
    · exact changed
    · exfalso
      apply ok
      simpa [empty k, changed] using step
  · intro covered k
    cases seen : view k with
    | none => cases prior : held k <;> simp [addition, prior, seen]
    | some row => simp [addition, covered k row seen]

/-- Two complete scans compose without issuing a second receipt.
The union is by principal, even when a later principal sorts before an earlier one. -/
theorem successive_scans {Key Row : Type} [DecidableEq Row]
    (held middle latest : Key → Option Row)
    (first : ∀ k row, held k = some row →
      news ((middle k).map fun current => decide (current = row)) = .Known)
    (second : ∀ k row, middle k = some row →
      news ((latest k).map fun current => decide (current = row)) = .Known) :
    covers held latest ∧ ∀ k,
      (addition held middle k).or (addition middle latest k) = addition held latest k ∧
      (addition held middle k = none ∨ addition middle latest k = none) := by
  have earlier := (covers_iff held middle).mp ((coverage_by_news held middle).mp first)
  have later := (covers_iff middle latest).mp ((coverage_by_news middle latest).mp second)
  constructor
  · exact (covers_iff held latest).mpr fun k row prior => later k row (earlier k row prior)
  · intro k
    cases h : held k with
    | some row => simp [addition, h, earlier k row h, Option.or]
    | none =>
      cases m : middle k with
      | none => simp [addition, h, m, Option.or]
      | some row => simp [addition, h, m, later k row m, Option.or]

#print axioms coverage_by_news
#print axioms empty_delta_iff_covered
#print axioms successive_scans
#print axioms link_preserves
#print axioms link_news

end RTDB.Link.revocation_delta
