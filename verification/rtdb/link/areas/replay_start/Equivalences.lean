import RTDB.Link.Generated
import RTDB.System.Multi.PartialDrop

/-! Where a recovery starts in a log whose drop stopped partway. `tx/src/replay/checkpoint.rs` `replayed_from`, which
`first_replayed` answers, is Lean `PartialDrop.firstReplayed`. By `PartialDrop.a_recovery_from_the_root_finds_all` it always
answers over the newest root. -/

namespace RTDB.Link.replay_start

open RTDB.System.Multi.PartialDrop

theorem link_replayed_from (floor image : Nat) (checked : Bool) :
    replayed_from floor image checked = firstReplayed floor image checked := by
  by_cases gap : image + 1 < floor <;> cases checked <;> simp [replayed_from, firstReplayed, gap]

#print axioms link_replayed_from

end RTDB.Link.replay_start
