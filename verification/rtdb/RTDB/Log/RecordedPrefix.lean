import RTDB.Core.History
import RTDB.Log.Kafka

set_option autoImplicit false
set_option warningAsError true

namespace RTDB.Log

/-- Stored-frame evidence remains at an offset even when term admission discards its entry. -/
structure StoredSlot (V : Type) where
  digest : Core.Digest
  entry : Option (Core.Entry V)

def storedSlots {V : Type} (raw : List (Core.Digest × Kafka.Record (Core.Entry V))) :
    List (StoredSlot V) :=
  (raw.map Prod.fst).zipWith StoredSlot.mk (Kafka.committed (raw.map Prod.snd))

theorem storedSlots_length {V : Type} (raw : List (Core.Digest × Kafka.Record (Core.Entry V))) :
    (storedSlots raw).length = raw.length := by
  simp [storedSlots, Kafka.committed, Kafka.committedFrom_length]

theorem storedSlot_keeps_digest {V : Type} (raw : List (Core.Digest × Kafka.Record (Core.Entry V)))
    (index : Nat) :
    ((storedSlots raw)[index]?).map StoredSlot.digest = (raw[index]?).map Prod.fst := by
  by_cases within : index < raw.length
  · have storedWithin : index < (storedSlots raw).length := by simpa [storedSlots_length] using within
    simp only [List.getElem?_eq_getElem within, List.getElem?_eq_getElem storedWithin, Option.map_some]
    simp [storedSlots]
  · have outside := Nat.le_of_not_gt within
    rw [List.getElem?_eq_none (by simpa [storedSlots_length] using outside)]
    rw [List.getElem?_eq_none outside]
    rfl

theorem storedSlots_prefix_mono {V : Type}
    {first last : List (Core.Digest × Kafka.Record (Core.Entry V))} (extendsRaw : first <+: last) :
    storedSlots first <+: storedSlots last := by
  obtain ⟨suffix, rfl⟩ := extendsRaw
  simp only [storedSlots, List.map_append, Kafka.committed]
  rw [Kafka.committedFrom_append, List.zipWith_append]
  · exact List.prefix_append _ _
  · simp [Kafka.committedFrom_length]

def kafkaPort {V : Type} (raw : Port (Core.Digest × Kafka.Record (Core.Entry V))) :
    Port (StoredSlot V) where
  view event :=
    let observed := raw.view event
    ⟨storedSlots observed.history, observed.floor, by
      simpa only [storedSlots_length] using observed.floor_le_head⟩
  grows ordered :=
    let growth := raw.grows ordered
    ⟨storedSlots_prefix_mono growth.1, growth.2⟩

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
