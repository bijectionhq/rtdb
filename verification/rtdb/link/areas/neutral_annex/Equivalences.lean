import RTDB.Link.Generated
import RTDB.Log.NeutralAnnex

namespace RTDB.Link.neutral_annex

theorem link_pending_append (direct : Bool) (neutral : Option Bool) :
    pending_append direct neutral ↔ RTDB.Log.NeutralAnnex.pending direct neutral := by
  cases direct <;> cases neutral <;> simp [pending_append, RTDB.Log.NeutralAnnex.pending]

theorem link_append_tag (present : Bool) :
    append_tag present = RTDB.Log.NeutralAnnex.appendTag present := by
  cases present <;> rfl

theorem link_read_tag (byte : UInt8) :
    read_tag byte = RTDB.Log.NeutralAnnex.readTag byte := by
  rfl

theorem link_namespace_chunk (remaining : Nat) :
    namespace_chunk remaining = RTDB.Log.NeutralAnnex.namespaceChunk remaining := by
  rfl

theorem link_neutral_present (hasAppend : Bool) (namespaces : Nat) :
    neutral_present hasAppend namespaces ↔ RTDB.Log.NeutralAnnex.present hasAppend namespaces := by
  cases hasAppend <;> simp [neutral_present, RTDB.Log.NeutralAnnex.present]

theorem link_collection_prefix (total : Nat) :
    collection_prefix total = RTDB.Log.NeutralAnnex.collectionPrefix total := by
  rfl

#print axioms link_collection_prefix
#print axioms link_pending_append
#print axioms link_append_tag
#print axioms link_read_tag
#print axioms link_namespace_chunk
#print axioms link_neutral_present

end RTDB.Link.neutral_annex
