import RTDB.Link.Generated
import RTDB.Read.SignedCount

namespace RTDB.Link.empty_range

open RTDB.Read.SignedCount

theorem link_scope_permits (absence unrestricted : Bool) :
    scope_permits absence unrestricted ↔ RTDB.Read.SignedCount.MayInspect absence unrestricted := by
  cases absence <;> cases unrestricted <;> simp [scope_permits, MayInspect]

theorem link_witness_after_spec (after : Nat) (occupied : Option Nat) :
    witness_after_spec after occupied = RTDB.Read.SignedCount.witnessAfter after occupied := by
  cases occupied <;> simp [witness_after_spec, witnessAfter]

theorem link_first_in_interval (after cut : Nat) (found : Option Nat) :
    first_in_interval after cut found ↔ RTDB.Read.SignedCount.intervalStart after cut found := by
  cases found with
  | none =>
      change cut ≤ after ↔ ¬ ∃ v, after < v ∧ v ≤ cut
      constructor
      · rintro bound ⟨v, lower, upper⟩
        omega
      · intro empty
        exact Nat.le_of_not_lt fun later => empty ⟨cut, later, Nat.le_refl cut⟩
  | some first =>
      change (first : Int) = (after : Int) + 1 ∧ first ≤ cut ↔
        after < first ∧ first ≤ cut ∧ ∀ v, after < v → v ≤ cut → first ≤ v
      constructor
      · rintro ⟨start, within⟩
        exact ⟨by omega, within, fun v above _ => by omega⟩
      · rintro ⟨above, within, earliest⟩
        have bound := earliest (after + 1) (by omega) (by omega)
        omega

theorem absence_from_initial_count {Version : Type} (entries : List (Entry Version)) (after cut first : Nat)
    (start : first_in_interval after cut (some first)) :
    (∀ v, after < v → v ≤ cut → total v entries = 0) ↔
      total first entries = 0 ∧ ∀ v, first < v → v ≤ cut → total v entries = 0 :=
  empty_through_cut_iff entries after cut first ((link_first_in_interval after cut _).mp start)

#print axioms link_scope_permits
#print axioms link_witness_after_spec
#print axioms held_absence
#print axioms link_first_in_interval
#print axioms absence_from_initial_count

end RTDB.Link.empty_range
