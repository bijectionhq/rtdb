import RTDB.Core.History

set_option autoImplicit false
set_option warningAsError true

namespace RTDB.Log

/-- Stored-frame evidence remains at an offset even when term admission discards its entry. -/
structure StoredSlot (V : Type) where
  digest : Core.Digest
  entry : Option (Core.Entry V)

def recordedBatches {V : Type} (slots : List (StoredSlot V)) : List (Core.Batch V) :=
  Core.batches (slots.filterMap StoredSlot.entry)

def OrderedTime {V : Type} (slots : List (StoredSlot V)) : Prop :=
  (recordedBatches slots).Pairwise (fun earlier later => earlier.t_c < later.t_c)

theorem recordedBatch_append {V : Type} (history : List (StoredSlot V)) (slot : StoredSlot V) :
    recordedBatches (history ++ [slot]) = recordedBatches history ++ recordedBatches [slot] := by
  simp [recordedBatches, Core.batches]

theorem inert_slot_preserves_time_order {V : Type} (history : List (StoredSlot V))
    (digest : Core.Digest) :
    OrderedTime (history ++ [⟨digest, none⟩]) ↔ OrderedTime history := by
  rw [OrderedTime, recordedBatch_append]
  simp [recordedBatches, Core.batches, OrderedTime]

theorem applied_batch_advances_recorded_time {V : Type} (history : List (StoredSlot V))
    (digest : Core.Digest) (batch : Core.Batch V) :
    OrderedTime (history ++ [⟨digest, some (.batch batch)⟩]) ↔
      OrderedTime history ∧ ∀ earlier ∈ recordedBatches history, earlier.t_c < batch.t_c := by
  unfold OrderedTime
  rw [recordedBatch_append]
  simp [recordedBatches, Core.batches, List.pairwise_append]

end RTDB.Log
