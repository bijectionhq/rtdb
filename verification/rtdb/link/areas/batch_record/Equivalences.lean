import RTDB.Link.Generated
import RTDB.Recovery.StoredRecords

namespace RTDB.Link.batch_record

open RTDB.Recovery.StoredRecords

theorem link_batch_fields_spec {R T : Type} [Nonempty R] [Nonempty T]
    (record : Option R) (objects : List T) :
    batch_fields_spec record objects = batchFields record objects := by
  cases record <;> rfl

theorem batch_readback_iff {R T : Type} [Nonempty R] [Nonempty T]
    (record : Option R) (objects : List T) (payload : R) (refs : List T) :
    batch_fields_spec record objects = some (payload, refs) ↔ record = some payload ∧ objects = refs := by
  rw [link_batch_fields_spec, batch_fields_iff]

#print axioms link_batch_fields_spec
#print axioms batch_readback_iff

end RTDB.Link.batch_record
