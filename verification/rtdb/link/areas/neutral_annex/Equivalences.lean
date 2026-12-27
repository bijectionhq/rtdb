import RTDB.Link.Generated
import RTDB.Log.NeutralAnnex

namespace RTDB.Link.neutral_annex

theorem link_append_tag (present : Bool) :
    append_tag present = RTDB.Log.NeutralAnnex.appendTag present := by
  cases present <;> rfl

theorem link_read_tag (byte : UInt8) :
    read_tag byte = RTDB.Log.NeutralAnnex.readTag byte := by
  rfl

#print axioms link_append_tag
#print axioms link_read_tag

end RTDB.Link.neutral_annex
