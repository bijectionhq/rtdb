import RTDB.Transaction.Predecessor

namespace RTDB.Transaction.RowLifetime

abbrev lastTimestamp : Int := 9223372036854775807

/-- Both the duration and the resulting timestamp must fit, even before the epoch. -/
def expiry (commit : Int) (ttl : Nat) : Option Int :=
  if 0 < ttl ∧ (ttl : Int) ≤ lastTimestamp ∧ commit + ttl ≤ lastTimestamp
  then some (commit + ttl) else none

def splitAt (lo hi : Int) (expires : Option Int) : Int :=
  match expires with
  | none => hi
  | some stop => max lo (min hi stop)

theorem admission {commit stop : Int} {ttl : Nat} (accepted : expiry commit ttl = some stop) :
    commit < stop ∧ stop ≤ lastTimestamp ∧ stop - commit = ttl ∧ (ttl : Int) ≤ lastTimestamp := by
  unfold expiry at accepted
  split at accepted <;> simp_all <;> omega

/-- Inside the original interval the put and its trailing deletion partition every instant.
The first instant of the deletion is precisely the first expired instant there. -/
theorem put_and_deletion {lo hi stop t : Int} (inside : lo ≤ t ∧ t < hi) :
    (t < splitAt lo hi (some stop) ↔ t < stop) ∧ (splitAt lo hi (some stop) ≤ t ↔ stop ≤ t) := by
  simp [splitAt, Int.min_def, Int.max_def] <;> grind

/-- A guard sees the transition exactly when the stored split moves it from put to deletion. -/
theorem guard_sees_expiry {lo hi stop basis through : Int}
    (first : lo ≤ basis ∧ basis < hi) (last : lo ≤ through ∧ through < hi) :
    Predecessor.expired stop basis (some through) ↔
      basis < splitAt lo hi (some stop) ∧ splitAt lo hi (some stop) ≤ through := by
  rw [(put_and_deletion (stop := stop) first).1, (put_and_deletion (stop := stop) last).2]
  simp [Predecessor.expired]

end RTDB.Transaction.RowLifetime
