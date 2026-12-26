import RTDB.Link.Generated
import RTDB.Transaction.RowLifetime

namespace RTDB.Link.row_span

open RTDB.Transaction

theorem link_expires_at_spec (commit : Int) (ttl : Nat) :
    expires_at_spec commit ttl = RowLifetime.expiry commit ttl := by
  simp [expires_at_spec, RowLifetime.expiry, RowLifetime.lastTimestamp, and_assoc]

theorem link_lives_until_spec (lo hi : Int) (expires : Option Int) (ordered : lo ≤ hi) :
    lives_until_spec lo hi expires = RowLifetime.splitAt lo hi expires := by
  cases expires with
  | none => rfl
  | some expiry =>
    unfold lives_until_spec RowLifetime.splitAt
    dsimp only
    by_cases h1 : expiry ≤ lo
    · rw [ite_eq_left h1, Int.min_eq_right (by omega : expiry ≤ hi), Int.max_eq_left h1]
    · rw [ite_eq_right h1]
      by_cases h2 : expiry < hi
      · rw [ite_eq_left h2, Int.min_eq_right (Int.le_of_lt h2), Int.max_eq_right (by omega : lo ≤ expiry)]
      · rw [ite_eq_right h2, Int.min_eq_left (Int.not_lt.mp h2), Int.max_eq_right ordered]

#print axioms link_expires_at_spec
#print axioms link_lives_until_spec

end RTDB.Link.row_span
