import RTDB.Link.Generated
import RTDB.Query.Morsels

namespace RTDB.Link.morsel_failure

open RTDB.Query

theorem link_primary (aborted cancelled : Bool) :
    primary aborted cancelled ↔ Morsels.primary aborted cancelled = true := by
  cases aborted <;> cases cancelled <;> simp [primary, Morsels.primary]

theorem link_winner_spec {E : Type} [Nonempty E] (aborted cancelled : Bool)
    (index : Option Nat) (error : E) (previous : Option (Nat × E)) :
    winner_spec aborted cancelled index error previous =
      Morsels.winner aborted cancelled index error previous := by
  cases aborted <;> cases cancelled <;> cases previous <;> cases index <;>
    simp [winner_spec, link_primary, Morsels.winner, Morsels.primary]

theorem link_use_fallback_spec {E : Type} [Nonempty E] (failure : Option (Nat × E)) (requested : Bool) :
    use_fallback_spec failure requested = Morsels.useFallback failure requested := by
  cases failure <;> rfl

/-- Compose the linked decision in the order reports acquire the error slot. -/
theorem least_reported_cause {E : Type} [Nonempty E] (first : Nat × E)
    (reports : List (Bool × Nat × E)) :
    ∃ best, reports.foldl (fun slot r => winner_spec true r.1 (some r.2.1) r.2.2 slot) (some first) =
        some best ∧
      (best = first ∨ (false, best) ∈ reports) ∧ best.1 ≤ first.1 ∧
      ∀ pair, (false, pair) ∈ reports → best.1 ≤ pair.1 := by
  simp only [link_winner_spec]
  exact Morsels.reported_minimum first reports

theorem returned_cause {E : Type} [Nonempty E] (first : Nat × E)
    (reports : List (Bool × Nat × E)) (requested : Bool) :
    ∃ best : Nat × E, use_fallback_spec
        (reports.foldl (fun slot r => winner_spec true r.1 (some r.2.1) r.2.2 slot) (some first))
        requested = .error best.2 ∧
      (best = first ∨ (false, best) ∈ reports) ∧ best.1 ≤ first.1 ∧
      ∀ pair, (false, pair) ∈ reports → best.1 ≤ pair.1 := by
  simp only [link_use_fallback_spec, link_winner_spec]
  exact Morsels.returns_reported_minimum first reports requested

#print axioms link_primary
#print axioms link_winner_spec
#print axioms link_use_fallback_spec
#print axioms least_reported_cause
#print axioms returned_cause

end RTDB.Link.morsel_failure
