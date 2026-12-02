namespace RTDB.Recovery.Readiness

inductive Verdict where
  | regressed
  | writable (cut : Nat)
  | fresh (cut : Nat)
  | replaying (cut target : Nat)
  | atCut (cut : Nat)
  deriving DecidableEq, Repr

def readiness (cut head : Nat) (linearizable : Bool) (sealedMine : Option Nat)
    (target : Nat) (writer : Bool) : Verdict :=
  if linearizable = true ∧ head < cut then .regressed
  else if writer = true ∧ sealedMine = some cut then .writable cut
  else if linearizable = true ∧ cut = head then .fresh cut
  else if cut < target then .replaying cut target
  else .atCut cut

theorem readiness_regressed_iff_linearizable_below
    (cut head target : Nat) (linearizable writer : Bool) (sealedMine : Option Nat) :
    readiness cut head linearizable sealedMine target writer = .regressed ↔
      linearizable = true ∧ head < cut := by
  unfold readiness
  split <;> (try split) <;> (try split) <;> (try split) <;> simp_all

theorem readiness_writable_iff
    (cut head target : Nat) (linearizable writer : Bool) (sealedMine : Option Nat) :
    readiness cut head linearizable sealedMine target writer = .writable cut ↔
      ¬ (linearizable = true ∧ head < cut) ∧ writer = true ∧ sealedMine = some cut := by
  unfold readiness
  split <;> (try split) <;> (try split) <;> (try split) <;> simp_all

theorem readiness_fresh_iff
    (cut head target : Nat) (linearizable writer : Bool) (sealedMine : Option Nat) :
    readiness cut head linearizable sealedMine target writer = .fresh cut ↔
      linearizable = true ∧ cut = head ∧ ¬ (writer = true ∧ sealedMine = some cut) := by
  unfold readiness
  split <;> (try split) <;> (try split) <;> (try split) <;> simp_all <;> omega

theorem readiness_honest
    (cut head target : Nat) (linearizable writer : Bool) (sealedMine : Option Nat) :
    (∀ c, readiness cut head linearizable sealedMine target writer = .writable c →
      c = cut ∧ writer = true ∧ sealedMine = some c) ∧
    (∀ c, readiness cut head linearizable sealedMine target writer = .fresh c →
      linearizable = true ∧ c = cut ∧ c = head) ∧
    (readiness cut head linearizable sealedMine target writer = .regressed ↔
      linearizable = true ∧ head < cut) := by
  refine ⟨?_, ?_, readiness_regressed_iff_linearizable_below ..⟩
  · intro c verdict
    unfold readiness at verdict
    split at verdict
    · contradiction
    · split at verdict
      · simp_all
      · split at verdict
        · contradiction
        · split at verdict <;> contradiction
  · intro c verdict
    unfold readiness at verdict
    split at verdict
    · contradiction
    · split at verdict
      · contradiction
      · split at verdict
        · simp_all
        · split at verdict <;> contradiction

end RTDB.Recovery.Readiness
