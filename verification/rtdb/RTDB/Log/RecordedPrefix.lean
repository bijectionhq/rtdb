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

theorem inert_slot_preserves_time_order {V : Type} (history : List (StoredSlot V))
    (digest : Core.Digest) :
    OrderedTime (history ++ [⟨digest, none⟩]) ↔ OrderedTime history := by
  simp [OrderedTime, recordedBatches, Core.batches, List.filterMap_append]

theorem applied_batch_advances_recorded_time {V : Type} (history : List (StoredSlot V))
    (digest : Core.Digest) (batch : Core.Batch V) :
    OrderedTime (history ++ [⟨digest, some (.batch batch)⟩]) ↔
      OrderedTime history ∧ ∀ earlier ∈ recordedBatches history, earlier.t_c < batch.t_c := by
  unfold OrderedTime
  simp [recordedBatches, Core.batches, List.filterMap_append, List.pairwise_append]

end RTDB.Log
