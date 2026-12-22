import RTDB.Link.Generated
import RTDB.System.SuccessorCut

/-! Quarantine recovery bound. `writer/src/pipeline/quarantine/bound.rs` `bounds` decides whether the withdrawn writer
reports the keeper's held seal (Lean `SuccessorCut.reportsHeld`), and `cell/src/lifecycle/quarantine_bound.rs`
`reaches_acknowledged` decides whether the cell admits it (Lean `SuccessorCut.reachesAcknowledged`). With the writer's
`Final` premise they give the `heldBound` clause of Logkeeper's successor-cut contract (`held_bound`). -/

namespace RTDB.Link.quarantine_bound

open RTDB.System.SuccessorCut

theorem link_reaches_acknowledged (held_last sent_previous_last : Nat) :
    reaches_acknowledged held_last sent_previous_last ↔
      reachesAcknowledged held_last sent_previous_last = true := by
  simp [reaches_acknowledged, reachesAcknowledged]

theorem link_bounds (acknowledged : Option Nat) (sent_previous_last : Nat) :
    bounds acknowledged sent_previous_last ↔ reportsHeld acknowledged sent_previous_last = true := by
  cases acknowledged <;> simp [bounds, reportsHeld]

/-- The production report and check bound the recovery cut: a held seal the writer reported and the cell admitted ends
at or after every end the writer acknowledged. -/
theorem held_bound {acked held_last sent_previous_last : Nat} {acknowledged : Option Nat}
    (final : Final acked acknowledged) (reported : bounds acknowledged sent_previous_last)
    (admitted : reaches_acknowledged held_last sent_previous_last) : acked ≤ held_last :=
  Nat.le_trans (writerBound final ((link_bounds _ _).mp reported))
    (of_decide_eq_true ((link_reaches_acknowledged _ _).mp admitted))

#print axioms link_reaches_acknowledged
#print axioms link_bounds
#print axioms held_bound

end RTDB.Link.quarantine_bound
