namespace RTDB.Read.FrozenReceipt

structure Root where
  publication : Nat
  incarnation : Nat
  cut : Nat
  witness : Option Nat
  deriving DecidableEq, Repr

inductive Token
  | applied (incarnation cut : Nat)
  | pending (attempt : Nat)

inductive Reply
  | confirmed (installedAt : Nat)
  | behind
  | wrongRoot
  deriving DecidableEq, Repr

def redeem (selected installed : Root) (token : Token) : Reply :=
  if selected ≠ installed then .wrongRoot
  else
    match token with
    | .applied incarnation cut =>
      if incarnation = installed.incarnation ∧ cut ≤ installed.cut then .confirmed installed.cut
      else .behind
    | .pending attempt =>
      if installed.witness = some attempt then .confirmed installed.cut else .behind

theorem confirmed_against_selected_root (selected installed : Root) (token : Token)
    (confirmed : redeem selected installed token = .confirmed position) :
    selected = installed ∧ position = installed.cut := by
  by_cases same : selected = installed
  · refine ⟨same, ?_⟩
    cases token with
    | applied incarnation cut =>
      by_cases supported : incarnation = installed.incarnation ∧ cut ≤ installed.cut
      · simpa [redeem, same, supported, eq_comm] using confirmed
      · simp [redeem, same, supported] at confirmed
    | pending attempt =>
      by_cases witnessed : installed.witness = some attempt
      · simpa [redeem, same, witnessed, eq_comm] using confirmed
      · simp [redeem, same, witnessed] at confirmed
  · simp [redeem, same] at confirmed

theorem confirmed_applied_within_cut (selected installed : Root) (incarnation cut position : Nat)
    (confirmed : redeem selected installed (.applied incarnation cut) = .confirmed position) :
    incarnation = installed.incarnation ∧ cut ≤ installed.cut := by
  obtain ⟨same, _⟩ := confirmed_against_selected_root selected installed (.applied incarnation cut) confirmed
  by_cases supported : incarnation = installed.incarnation ∧ cut ≤ installed.cut
  · exact supported
  · simp [redeem, same, supported] at confirmed

theorem frozen_absence_is_retryable (root : Root) (attempt : Nat)
    (absent : root.witness ≠ some attempt) :
    redeem root root (.pending attempt) = .behind := by
  simp [redeem, absent]

theorem confirmed_pending_iff (selected installed : Root) (attempt position : Nat) :
    redeem selected installed (.pending attempt) = .confirmed position ↔
      selected = installed ∧ installed.witness = some attempt ∧ position = installed.cut := by
  by_cases same : selected = installed
  · by_cases witnessed : installed.witness = some attempt
    · simp [redeem, same, witnessed, eq_comm]
    · simp [redeem, same, witnessed]
  · simp [redeem, same]

end RTDB.Read.FrozenReceipt
