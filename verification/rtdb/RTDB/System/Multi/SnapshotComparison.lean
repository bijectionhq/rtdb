import RTDB.Core.EmbeddedSnapshot
import RTDB.System.Multi.SurvivingCheckpoint

set_option autoImplicit false

namespace RTDB.System.Multi.RecoveredImage.SnapshotComparison

open RTDB.Core.Resolve
open RTDB.Core.EmbeddedSnapshot

noncomputable section

variable {A : Type}

/-- The receipt projection at an already selected principal and key.
The two readers need only agree on comparison with this one original. -/
theorem observe_iff (d : Directory A) (request original : Retained.Request)
    (pos : Core.Pos) (time : Core.Time) (body : Body A) (presented : Core.Digest)
    (duration : Nat) (same : request.slot = original.slot)
    (row : d.lookup original.slot =
      some ⟨pos, time, some ⟨original, body.recorded.decision, body.units⟩⟩)
    (live : Retained.reached d.floor original.slot.horizon = false)
    (kept : Retained.lapsed d.floor original.slot time duration = false) :
    d.observe (.retry request) duration true true =
      retry [] presented (decodeReceipt (encodeReceipt [] (.comparable pos body))) ↔
      (presented = body.fingerprint ↔ request = original) := by
  rw [retry_clear]
  by_cases fp : presented = body.fingerprint <;> by_cases req : request = original <;>
    simp [Directory.observe, annotate, Retained.observe, Retained.Query.slot, same,
      live, row, kept, Retained.compareBody, fp, req]

/-- Passing the same occupied comparison to a ready turn consumes no grant.
A pending join or unready predecessor is outside this comparison. -/
theorem retry_iff (d : Directory A) (t : Retained.Turn A) (original : Retained.Request)
    (pos : Core.Pos) (time : Core.Time) (body : Body A) (presented : Core.Digest)
    (same : t.request.slot = original.slot)
    (row : d.lookup original.slot =
      some ⟨pos, time, some ⟨original, body.recorded.decision, body.units⟩⟩)
    (live : Retained.reached d.floor original.slot.horizon = false)
    (kept : Retained.lapsed d.floor original.slot time t.retention = false)
    (free : t.pending.any (Retained.joins t.request.slot) = false)
    (ready : t.ready d.resumeState = true) :
    Retained.judge d.resumeState t =
      .answer (retry [] presented (decodeReceipt (encodeReceipt [] (.comparable pos body)))) ↔
      (presented = body.fingerprint ↔ t.request = original) := by
  rw [← observe_iff d t.request original pos time body presented t.retention same row live kept]
  have prior : Retained.observe d.resumeState (.retry t.request) t.retention true true =
      d.observe (.retry t.request) t.retention true true := rfl
  have occupied : d.observe (.retry t.request) t.retention true true =
      if t.request = original then .original pos body.recorded.decision else .conflict := by
    simp [Directory.observe, Retained.observe, annotate, Retained.Query.slot, same,
      live, row, kept, Retained.compareBody]
  unfold Retained.judge
  rw [free, ready, prior, occupied]
  by_cases eq : t.request = original <;> simp [eq]

#print axioms observe_iff
#print axioms retry_iff

end
end RTDB.System.Multi.RecoveredImage.SnapshotComparison
