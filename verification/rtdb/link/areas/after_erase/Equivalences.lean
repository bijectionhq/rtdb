import RTDB.Link.Generated
import RTDB.Read.EraseRepair

/-! What an erase leaves of one version. `rtdb_typed_model::changes::surviving_slices` folds `after_erase` over a key's
history for both feeds, and `EraseRepair.follower_equals_fresh_read` is the law of that fold. -/

namespace RTDB.Link.after_erase

theorem link_after_erase : ∀ gone masked put : Bool,
    RTDB.Link.after_erase.after_erase gone masked put = RTDB.Read.EraseRepair.afterErase gone masked put := by
  decide

#print axioms link_after_erase

end RTDB.Link.after_erase
