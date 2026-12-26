import RTDB.Link.Generated
import RTDB.System.SuccessorCut

/-! Quarantine recovery bound. `writer/src/pipeline/quarantine/bound.rs` `bounds` decides whether the withdrawn writer
reports the keeper's held seal (Lean `SuccessorCut.reportsHeld`), and `cell/src/lifecycle/quarantine_bound.rs`
`reaches_acknowledged` decides whether the cell admits it (Lean `SuccessorCut.reachesAcknowledged`). With the writer's
`Final` premise they give the `heldBound` clause of Logkeeper's successor-cut contract (`held_bound`).
`cell/src/lifecycle/dispute.rs` `excludes` decides which head a late report leaves unmarked (Lean
`SuccessorCut.Dispute.excludes`). -/

namespace RTDB.Link.quarantine_bound

open RTDB.System.SuccessorCut

private def installationOf : QuarantineAction → Installation
  | .moved => .Moved
  | .ended => .Ended
  | .recover => .Recover
  | .checkExisting => .CheckExisting

theorem link_installation_spec (observed expected : Nat) (ended onSegment : Bool) :
    installation_spec observed expected ended onSegment =
      installationOf (installation observed expected ended onSegment) := by
  by_cases same : observed = expected <;> cases ended <;> cases onSegment <;>
    simp [installation_spec, installationOf, installation, same]

#print axioms link_installation_spec

theorem link_certified_bound (held : Nat) (continues : Bool) :
    certified_bound held continues = certifiedBound held continues := by
  cases continues <;> simp [certified_bound, accepted, certifiedBound]

theorem link_recovered_bound (last : Nat) (sameBatch : Bool) :
    recovered_bound last sameBatch = recoveredBound last sameBatch := by
  cases sameBatch <;> simp [recovered_bound, accepted, recoveredBound]

#print axioms link_certified_bound
#print axioms link_recovered_bound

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

/-! `cell/src/lifecycle/dispute.rs`. The emitted records map to the Lean ones with the digest as `D`. -/

abbrev endOf (left : HistoryEnd) : System.SuccessorCut.HistoryEnd (Vector UInt8 32) := ⟨left.last, left.chain⟩

abbrev batchOf (batch : Batch) : System.SuccessorCut.Batch (Vector UInt8 32) := ⟨endOf batch.previous, endOf batch.«end»⟩

abbrev disputeOf (dispute : Dispute) : System.SuccessorCut.Dispute (Vector UInt8 32) :=
  ⟨dispute.held.map batchOf, batchOf dispute.sent⟩

theorem same_iff (a b : HistoryEnd) : same_spec a b ↔ endOf a = endOf b := by
  simp [same_spec, Vector.toList_inj]

theorem link_own_spec (left : HistoryEnd) (dispute : Dispute) :
    own_spec left dispute ↔ System.SuccessorCut.Dispute.own (endOf left) (disputeOf dispute) = true := by
  simp [own_spec, System.SuccessorCut.Dispute.own, same_iff]

theorem link_excluded_spec (left : HistoryEnd) (dispute : Dispute) :
    excluded_spec left dispute ↔ System.SuccessorCut.Dispute.excludes (endOf left) (disputeOf dispute) = true := by
  obtain ⟨held, sent⟩ := dispute
  cases held with
  | none => simpa [excluded_spec, System.SuccessorCut.Dispute.excludes] using link_own_spec left ⟨none, sent⟩
  | some held =>
    have own := link_own_spec left ⟨some held, sent⟩
    by_cases h : left.last = held.«end».last <;>
      simp [excluded_spec, System.SuccessorCut.Dispute.excludes, same_iff, own, h]

#print axioms link_reaches_acknowledged
#print axioms link_bounds
#print axioms held_bound
#print axioms link_own_spec
#print axioms link_excluded_spec

end RTDB.Link.quarantine_bound
