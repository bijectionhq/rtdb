import RTDB.Link.Generated
import RTDB.Transaction.RowLifetime

namespace RTDB.Link.row_span

open RTDB.Transaction

theorem link_expires_at_spec (commit : Int) (ttl : Nat) :
    expires_at_spec commit ttl = RowLifetime.expiry commit ttl := by
  simp [expires_at_spec, RowLifetime.expiry, RowLifetime.lastTimestamp, and_assoc]

theorem link_lives_until_spec (lo hi : Int) (expires : Option Int) (ordered : lo ≤ hi) :
    lives_until_spec lo hi expires = RowLifetime.splitAt lo hi expires := by
  cases expires <;> simp [lives_until_spec, RowLifetime.splitAt, Int.min_def, Int.max_def] <;> grind

#print axioms link_expires_at_spec
#print axioms link_lives_until_spec

end RTDB.Link.row_span
