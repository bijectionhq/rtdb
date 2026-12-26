//! Composition of the decisions on family transitions and sealed append groups.

use vstd::prelude::*;

verus! {

/// The first observation past the end closes the hold for each later one, whatever clock it reads.
proof fn a_hold_expires_once(expired: bool, bounded: bool, held: bool, later: bool)
    requires transition::hold_of(true, expired, bounded, held) is JustExpired,
    ensures
        !expired && bounded,
        transition::hold_of(true, true, bounded, later) is Closed,
{
}

/// A freeze grants no right to fork, so no observation of it is an expiry.
proof fn a_freeze_never_expires(expired: bool, bounded: bool, held: bool)
    ensures transition::hold_of(false, expired, bounded, held) == HoldState::Frozen,
{
}

/// An order that holds a birth never finds a vacant slot, and a retired identity never answers as a live one.
proof fn a_birth_is_never_replayed_as_unused(retired: bool, live: bool, fresh: bool, born: bool)
    ensures
        !(transition::replay_of(retired, live, true, fresh) is Vacant),
        transition::replay_of(true, live, born, fresh) != ReplaySlot::Live,
{
}

/// A slot that a replay reports as vacant holds no member that a discard could end.
proof fn a_vacant_slot_has_no_reservation(id: u128, child: u128, root: Option<u128>, retired: bool, live: bool, born: bool, fresh: bool)
    requires transition::replay_of(retired, live, born, fresh) is Vacant,
    ensures
        !live && !retired,
        !(transition_step::born_discard_spec(id, child, root, None) is End),
        transition_step::born_discard_spec(id, child, root, None) != BornDiscard::KeepAttached,
{
}

/// A group that leaves the writer's own task gives at least four frames to each task.
proof fn an_offloaded_task_has_four_frames(parallel: bool, frames: usize, available: usize)
    requires append_step::can_offload(parallel, frames), available >= 1,
    ensures
        4 * append::tasks_of(frames as int, available as int) <= frames,
        append::tasks_of(frames as int, available as int) >= 1,
{
}

/// A larger group never gets fewer tasks.
proof fn tasks_grow_with_the_group(fewer: int, more: int, available: int)
    requires 0 <= fewer <= more, available >= 1,
    ensures append::tasks_of(fewer, available) <= append::tasks_of(more, available),
{
}

}
