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

#print axioms link_initial
#print axioms link_through
#print axioms RTDB.Read.Contributors.Cursor.redeemed

end RTDB.Link.contributor_page
