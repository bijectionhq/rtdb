import RTDB.Link.Generated
import RTDB.System.Compose.TrimRelease

/-! The trim basis lets a record go only up to `TrimCut::limit` (`rust/crates/log-release/src/trim_cut.rs`, spec `trim_limit`),
which is `RTDB.System.Compose.TrimRelease.limit`: the floor it releases is covered by the checkpoint it names
(`TrimRelease.released_covered`). -/

namespace RTDB.Link.trim_release

theorem link_trim_limit (asked held : Nat) :
    trim_limit asked held = RTDB.System.Compose.TrimRelease.limit held asked := by
  unfold trim_limit RTDB.System.Compose.TrimRelease.limit
  rfl

#print axioms link_trim_limit

end RTDB.Link.trim_release
