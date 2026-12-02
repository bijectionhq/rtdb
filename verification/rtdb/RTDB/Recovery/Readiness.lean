import RTDB.Recovery.Cursor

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

theorem activated_writer_uses_replayed_image
    (applyEntry : S → E → S) (init : S) (source : List E) (state : Cursor.Folded S)
    (head target served : Nat) (linearizable writer : Bool) (sealedMine : Option Nat)
    (installed : Cursor.Agrees applyEntry init source state)
    (ready : readiness state.cut head linearizable sealedMine target writer = .writable served) :
    writer = true ∧ sealedMine = some served ∧ served ≤ source.length ∧
      state.value = (source.take served).foldl applyEntry init := by
  obtain ⟨rfl, leading, sealed⟩ := (readiness_honest state.cut head target linearizable writer sealedMine).1 served ready
  exact ⟨leading, sealed, installed.1, installed.2⟩

end RTDB.Recovery.Readiness
