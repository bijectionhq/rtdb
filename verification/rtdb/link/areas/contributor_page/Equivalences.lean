import RTDB.Link.Generated
import RTDB.Read.Contributors

namespace RTDB.Link.contributor_page

theorem link_initial (count : Nat) (prior : Option Nat) :
    initial count prior = RTDB.Read.Contributors.Cursor.initial count prior := by
  cases prior <;> simp [initial, RTDB.Read.Contributors.Cursor.initial]

theorem link_through (count delivered taken : Nat) (more : Bool)
    (bounded : count < 2 ^ 64) :
    through count delivered taken more =
      RTDB.Read.Contributors.Cursor.through count delivered taken more := by
  have cast : (delivered : Int) + (taken : Int) = ((delivered + taken : Nat) : Int) := by omega
  unfold through RTDB.Read.Contributors.Cursor.through
  cases more
  · by_cases eq : delivered + taken = count
    · have total : (delivered : Int) + (taken : Int) = (count : Int) := by omega
      simp [total, eq, clipUnsigned_nat 64 count bounded]
    · simp [eq]
      omega
  · by_cases progress : 0 < taken ∧ delivered + taken < count
    · have positive : taken ≠ 0 := by omega
      have small : ¬ count ≤ delivered + taken := by omega
      have fits : delivered + taken < 2 ^ 64 := by omega
      simp [progress.1, positive, small]
      exact ⟨by omega, by rw [cast, clipUnsigned_nat 64 _ fits]⟩
    · have invalid : taken = 0 ∨ count ≤ delivered + taken := by omega
      simp [invalid]
      omega

theorem link_spend (remaining cost : Nat) (bounded : remaining < 2 ^ 64) :
    spend remaining cost = RTDB.Read.Contributors.Cursor.spend remaining cost := by
  unfold spend RTDB.Read.Contributors.Cursor.spend
  by_cases fits : cost ≤ remaining
  · have cast : (remaining : Int) - (cost : Int) = ((remaining - cost : Nat) : Int) := by omega
    have small : remaining - cost < 2 ^ 64 := by omega
    simp [fits, cast, clipUnsigned_nat 64 _ small]
  · simp [fits]

theorem link_progress (after : Option Nat) (returned count : Nat) (next : Option Nat) :
    progress after returned count next ↔
      RTDB.Read.Contributors.Cursor.progress after returned count next := by
  delta progress RTDB.Read.Contributors.Cursor.progress
  cases after <;> cases next <;> simp [and_assoc] <;> omega

#print axioms link_progress
#print axioms RTDB.Read.Contributors.Cursor.progress_iff
#print axioms link_spend
#print axioms link_initial
#print axioms link_through
#print axioms RTDB.Read.Contributors.Cursor.greedy_iff
#print axioms RTDB.Read.Contributors.Cursor.greedy_minimum
#print axioms RTDB.Read.Contributors.Cursor.Schedule.capacity
#print axioms RTDB.Read.Contributors.Cursor.order_matters
#print axioms RTDB.Read.Contributors.Cursor.redeemed

end RTDB.Link.contributor_page
