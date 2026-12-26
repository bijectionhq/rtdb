//! Lifecycle decisions shared by ordered local family members.
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out is Some) == (epoch < u64::MAX),
    out matches Some(next) ==> next as int == epoch as int + 1,
))]
pub(super) fn successor(epoch: u64) -> Option<u64> {
    if epoch == u64::MAX { None } else { Some(epoch + 1) }
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum HeadEdit { Invalid, Keep, Append, Replace }

/// Repeated observations of one turn have a single intake position.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out is Invalid) == (head < previous || floor > head),
    (out is Keep) == (head == previous && floor <= head),
    (out is Append) == (previous < head && floor <= head && last != epoch),
    (out is Replace) == (previous < head && floor <= head && last == epoch),
))]
pub(super) fn head_edit(last: u64, previous: u64, epoch: u64, head: u64, floor: u64) -> HeadEdit {
    if head < previous || head < floor {
        HeadEdit::Invalid
    } else if head == previous {
        HeadEdit::Keep
    } else if last == epoch {
        HeadEdit::Replace
    } else {
        HeadEdit::Append
    }
}

/// Every snapshot edge must increase strictly in both coordinates.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (earlier < later && old_head < new_head),
))]
pub(super) fn increasing_heads(earlier: u64, old_head: u64, later: u64, new_head: u64) -> bool {
    earlier < later && old_head < new_head
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (position < floor),
))]
pub(super) fn retired_head(position: u64, floor: u64) -> bool {
    position < floor
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum RestoreTarget {
    Invalid,
    Retired,
    Unchanged,
    Exhausted,
    Rewind(u64),
}

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: restore_order = RTDB.System.OrderedRestore.restoreTarget
pub open spec fn restore_target_spec(
    own: bool, cap: u64, head: u64, floor: u64, undone: bool, same_time: bool,
) -> bool {
    own && floor <= cap && cap <= head && !undone && same_time
}

// lean-link: restore_order = RTDB.System.OrderedRestore.restoreMarker
pub open spec fn restore_marker_spec(cap: u64, head: u64, marker: u64) -> bool {
    cap < head && head < u64::MAX && (marker as int) == (head as int) + 1
}
}

/// A retired cut cannot be restored even if the Store retained its frame.
/// A restore to the head needs no successor, including at the last position.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out is Retired) <==> (own && cap <= head && (cap < floor || undone)),
    (out is Invalid) <==> (!own || cap > head || (cap >= floor && !undone && !same_time)),
    (out is Unchanged) <==> (restore_target_spec(own, cap, head, floor, undone, same_time) && cap == head),
    (out is Exhausted) <==> (restore_target_spec(own, cap, head, floor, undone, same_time)
        && cap < head && head == u64::MAX),
    (out is Rewind) <==> (restore_target_spec(own, cap, head, floor, undone, same_time)
        && cap < head && head < u64::MAX),
    out matches RestoreTarget::Rewind(marker) ==> restore_marker_spec(cap, head, marker),
))]
pub fn restore_target(
    own: bool, cap: u64, head: u64, floor: u64, undone: bool, same_time: bool,
) -> RestoreTarget {
    if !own || cap > head {
        RestoreTarget::Invalid
    } else if cap < floor || undone {
        RestoreTarget::Retired
    } else if !same_time {
        RestoreTarget::Invalid
    } else if cap == head {
        RestoreTarget::Unchanged
    } else if head == u64::MAX {
        RestoreTarget::Exhausted
    } else {
        RestoreTarget::Rewind(head + 1)
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn restoring_at_the_last_position_never_wraps_or_revives_history() {
    use RestoreTarget::*;
    let plan = |cap, undone, same| restore_target(true, cap, u64::MAX, 5, undone, same);
    assert!(matches!(plan(4, false, false), Retired));
    assert!(matches!(plan(5, true, true), Retired));
    assert!(matches!(plan(5, false, false), Invalid));
    assert!(matches!(plan(5, false, true), Exhausted));
    assert!(matches!(plan(u64::MAX, false, true), Unchanged));
    assert!(matches!(restore_target(true, 5, u64::MAX - 1, 5, false, true), Rewind(u64::MAX)));
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum ForkCut {
    Open,
    HoldEnded,
    Retired,
    PastSeal,
    Future,
}

/// A seal is a ceiling while its hold lasts. Expiry takes priority over history evidence.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out is Open) <==> (floor <= cap && cap <= head &&
        (terminal is None || (held && cap <= terminal->0))),
    (out is HoldEnded) <==> (terminal is Some && !held),
))]
pub fn fork_cut(cap: u64, head: u64, floor: u64, terminal: Option<u64>, held: bool) -> ForkCut {
    if terminal.is_some() && !held { return ForkCut::HoldEnded; }
    if cap < floor { return ForkCut::Retired; }
    if let Some(position) = terminal {
        if cap > position { return ForkCut::PastSeal; }
    }
    if cap > head { ForkCut::Future } else { ForkCut::Open }
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Seal {
    HeadMoved,
    WrongParent,
    Admit,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out is HeadMoved) <==> !same_head,
    (out is WrongParent) <==> (same_head && !direct_child),
    (out is Admit) <==> (same_head && direct_child),
))]
pub fn seal(same_head: bool, direct_child: bool) -> Seal {
    if !same_head { Seal::HeadMoved }
    else if !direct_child { Seal::WrongParent }
    else { Seal::Admit }
}
