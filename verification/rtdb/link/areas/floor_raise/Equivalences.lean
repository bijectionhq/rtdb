import RTDB.Link.Generated
import RTDB.Serve.RestorableFloor

/-! The floor of a head only rises. `log/src/restorable_floor/raise.rs` `may_raise`, under which `judge` lets a raise go on,
is narrower than Lean `RestorableFloor.raiseAnnex`: production also refuses an ended head, another authority and a parked
image below the floor. So the link says that a raise which production sends is one that the model takes. -/

namespace RTDB.Link.floor_raise

open RTDB.Serve.RestorableFloor

theorem link_may_raise (found : Found) (head : Head) (candidate : Cut) (position : Nat)
    (same : found.floor = head.floor.position) :
    may_raise found candidate.position position ↔
      (may_raise found candidate.position position ∧
        raiseAnnex head head.version candidate =
          some { head with version := head.version + 1, floor := candidate }) := by
  constructor
  · intro raises
    have higher : head.floor.position < candidate.position := by
      simp only [may_raise, and_assoc] at raises
      rw [← same]
      exact raises.1
    exact ⟨raises, by rw [raiseAnnex, ite_eq_left ⟨rfl, higher⟩]⟩
  · exact And.left

#print axioms link_may_raise

/-- Once a permitted raise lands, a competing proposal cannot reuse its
observed version, and a fresh observation cannot lower or repeat the floor. -/
theorem raise_excludes_replay (found : Found) (head : Head) (candidate other : Cut)
    (position : Nat) (same : found.floor = head.floor.position)
    (allowed : may_raise found candidate.position position) :
    ∃ updated, raiseAnnex head head.version candidate = some updated ∧
      raiseAnnex updated head.version other = none ∧
      (other.position ≤ candidate.position → raiseAnnex updated updated.version other = none) := by
  have won := ((link_may_raise found head candidate position same).mp allowed).2
  refine ⟨_, won, ?_, ?_⟩
  · simp [raiseAnnex, Nat.ne_of_lt (Nat.lt_succ_self head.version)]
  · intro order
    simp [raiseAnnex, Nat.not_lt.mpr order]

#print axioms raise_excludes_replay

end RTDB.Link.floor_raise
