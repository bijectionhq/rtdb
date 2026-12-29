import RTDB.Link.Generated
import RTDB.System.SuccessorCut

/-! What a withdrawn writer reports. `writer/src/pipeline/quarantine/bound.rs` `bounds` decides whether it reports the keeper's
held seal (Lean `SuccessorCut.reportsHeld`). With the writer's `Final` premise a reported seal follows a batch that begins at or
after every end which the writer acknowledged (`writer_bound`). -/

namespace RTDB.Link.quarantine_bound

open RTDB.System.SuccessorCut

theorem link_bounds (acknowledged : Option Nat) (sent_previous_last : Nat) :
    bounds acknowledged sent_previous_last ↔ reportsHeld acknowledged sent_previous_last = true := by
  cases acknowledged <;> simp [bounds, reportsHeld]

theorem writer_bound {acked sent_previous_last : Nat} {acknowledged : Option Nat}
    (final : Final acked acknowledged) (reported : bounds acknowledged sent_previous_last) : acked ≤ sent_previous_last :=
  writerBound final ((link_bounds _ _).mp reported)

#print axioms link_bounds
#print axioms writer_bound

end RTDB.Link.quarantine_bound
