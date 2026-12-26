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

theorem link_floor_at (floor through : Nat) :
    floor_at floor through = comparisonStart floor through := by
  simp only [floor_at, comparisonStart, Nat.min_def] <;> grind

theorem link_replay_failure_spec {E : Type} [Nonempty E] (collected : Bool) (failure : E) :
    replay_failure_spec collected failure = comparisonFailure collected failure := by
  cases collected <;> rfl

#print axioms link_floor_at
#print axioms link_replay_failure_spec
#print axioms earlier_comparison_cannot_advance
#print axioms only_a_collected_root_excuses_comparison
#print axioms link_replayed_from

end RTDB.Link.replay_start
