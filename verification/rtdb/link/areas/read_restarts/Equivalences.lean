import RTDB.Link.Generated
import RTDB.Query.ExplicitSession

namespace RTDB.Link.read_restarts

open RTDB.Query

private def lossOf : ExplicitSession.ReadLoss → Loss
  | .missing => .Missing
  | .staleMask => .Erased false
  | .keyLost => .Erased true
  | .damaged => .Damaged
  | .unrelated => .Other

private def snapshotOf : ExplicitSession.ReadSnapshot → Snapshot
  | .renewable => .Renewed
  | .pinned => .Kept

theorem link_coded_loss_spec (erased collected : Bool) :
    coded_loss_spec erased collected = lossOf (ExplicitSession.codedLoss erased collected) := by
  cases erased <;> cases collected <;> simp [coded_loss_spec, lossOf, ExplicitSession.codedLoss]

theorem link_examines_file_spec (loss : ExplicitSession.ReadLoss) :
    examines_file_spec (lossOf loss) ↔ ExplicitSession.examinesFile loss = true := by
  cases loss <;> simp [examines_file_spec, lossOf, ExplicitSession.examinesFile]

theorem link_snapshot_for_spec (held : Bool) :
    snapshot_for_spec held = snapshotOf (ExplicitSession.readSnapshot held) := by
  cases held <;> simp [snapshot_for_spec, snapshotOf, ExplicitSession.readSnapshot]

theorem link_needs_transaction_spec (snapshot : ExplicitSession.ReadSnapshot) (stopped : Bool)
    (loss : ExplicitSession.ReadLoss) :
    needs_transaction_spec (snapshotOf snapshot) stopped (lossOf loss) ↔
      ExplicitSession.needsTransaction snapshot stopped loss = true := by
  cases snapshot <;> cases stopped <;> cases loss <;>
    simp [needs_transaction_spec, snapshotOf, lossOf, ExplicitSession.needsTransaction]

#print axioms link_coded_loss_spec
#print axioms link_examines_file_spec
#print axioms link_snapshot_for_spec
#print axioms link_needs_transaction_spec

end RTDB.Link.read_restarts
