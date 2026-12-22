// The retraction cut rule (Lean `RTDB.Read.Changes.seenAt`): what `VersionedRetractions` in
// `format/src/timeseries.rs` relies on for its mask, point and range checks, count, delta recording, compaction,
// fork truncation and rewind.
use crate::coord::Version;
use crate::retraction_cut::{ascending, seen_at};
use vstd::prelude::*;

verus! {

/// A delta committed at or before the cut is seen, and one committed after it is not.
pub fn a_delta_is_seen_iff_committed_by_the_cut(deltas: &[(Version, u8)], cut: Version, i: usize)
    requires ascending(deltas@), i < deltas@.len(),
{
    let seen = seen_at(deltas, cut);
    assert((i < seen) == (deltas@[i as int].0.0 <= cut.0));
}

/// A later cut sees at least as many deltas.
pub fn a_later_cut_sees_more(deltas: &[(Version, u8)], early: Version, late: Version)
    requires ascending(deltas@), early.0 <= late.0,
{
    let before = seen_at(deltas, early);
    let after = seen_at(deltas, late);
    if before > after {
        assert(deltas@[after as int].0.0 <= early.0);
        assert(late.0 < deltas@[after as int].0.0);
    }
    assert(before <= after);
}

/// A delta at the cut is the last one seen: recording a delta at an existing version merges into it.
pub fn a_delta_at_the_cut_is_the_last_seen(deltas: &[(Version, u8)], cut: Version, i: usize)
    requires ascending(deltas@), i < deltas@.len(), deltas@[i as int].0.0 == cut.0,
{
    let seen = seen_at(deltas, cut);
    assert(i < seen);
    if i + 1 < seen {
        assert(deltas@[i as int].0.0 < deltas@[i + 1].0.0);
    }
    assert(i + 1 == seen);
}

/// A delta for a version not yet recorded goes right after the seen prefix: every seen delta is older and every
/// other one newer, so inserting it there keeps the deltas ascending.
pub fn a_new_delta_goes_after_the_seen_prefix(deltas: &[(Version, u8)], cut: Version)
    requires
        ascending(deltas@),
        forall |i: int| 0 <= i < deltas@.len() ==> (#[trigger] deltas@[i]).0.0 != cut.0,
{
    let seen = seen_at(deltas, cut);
    assert(forall |i: int| 0 <= i < seen ==> (#[trigger] deltas@[i]).0.0 < cut.0);
    assert(forall |i: int| seen <= i < deltas@.len() ==> cut.0 < (#[trigger] deltas@[i]).0.0);
}

}
