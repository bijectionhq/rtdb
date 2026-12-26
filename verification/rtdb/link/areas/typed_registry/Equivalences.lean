import RTDB.Link.Generated
import RTDB.Recovery.StoredRecords

namespace RTDB.Link.typed_registry

open RTDB.Recovery.StoredRecords

theorem link_registry_key_spec (schema table : List UInt8) :
    registry_key_spec schema table = registryKey schema table := by
  simp [registry_key_spec, registryKey]

theorem link_payload_spec (front bytes body : List UInt8) :
    payload_spec front bytes body ↔ registryPayload front bytes body := by
  exact (registry_payload_iff front bytes body).symm

theorem lookup_preserves_name_and_payload (schema written lookup front body read : List UInt8) :
    registry_key_spec schema written = registry_key_spec schema lookup ∧
      payload_spec front (front ++ body) read ↔ written = lookup ∧ body = read := by
  rw [link_registry_key_spec, link_registry_key_spec, registry_key_binds_table, link_payload_spec,
    registry_reads_back]

#print axioms link_registry_key_spec
#print axioms link_payload_spec
#print axioms lookup_preserves_name_and_payload

end RTDB.Link.typed_registry
