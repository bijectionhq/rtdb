//! Which cuts a head or a restore reply may state, over the facts that `historical_cut` opens.
//!
//! `verification/verus/w29_c07_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The position of the frame with this index in the batch that follows `previous_end`.
pub(crate) open spec fn placed(previous_end: u64, index: u64) -> int { previous_end + 1 + index }

/// An empty cut has no time, and only an empty cut stands at the genesis.
pub(crate) open spec fn formed(version: u64, timed: bool, genesis: bool) -> bool {
    if version == 0 { !timed } else { !genesis }
}

/// The time that a fork point states. The least one stands for a point without a time.
pub(crate) open spec fn stated_time(time: i64) -> Option<i64> { if time == i64::MIN { None } else { Some(time) } }

}

/// Whether a frame is opened in the segment and the batch of the scope that is asked about.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> (!same_cell || !same_database)))]
pub(crate) fn frame_in_scope(same_cell: bool, same_database: bool) -> bool {
    same_cell && same_database
}

/// Whether an opened frame stands where its index in the batch says, and no later than the batch ends.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (at == placed(previous_end, index) && at <= end)))]
pub(crate) fn stands_in_batch(previous_end: u64, index: u64, at: u64, end: u64) -> bool {
    // The difference is at least one wherever it is taken, so nothing here leaves its range.
    previous_end < at && at - previous_end - 1 == index && at <= end
}

/// Whether a scope names a whole place, and the cut is of its database.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> (!same_database || unnamed || no_cell || no_pool)))]
pub(crate) fn scope_binds(same_database: bool, unnamed: bool, no_cell: bool, no_pool: bool) -> bool {
    same_database && !unnamed && !no_cell && !no_pool
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == formed(version, timed, genesis)))]
pub(crate) fn cut_is_formed(version: u64, timed: bool, genesis: bool) -> bool {
    if version == 0 { !timed } else { !genesis }
}

/// Whether a segment begins the log of its database: it has an id, and its chain is the one that this id seeds.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (!unnamed && own_chain)))]
pub(crate) fn genesis_stands(unnamed: bool, own_chain: bool) -> bool {
    !unnamed && own_chain
}

/// Whether the record at `at` is the one that a restore through `through` names. No record has an empty digest.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (at <= through && same_digest && !empty_digest)))]
pub(crate) fn record_restores(at: u64, through: u64, same_digest: bool, empty_digest: bool) -> bool {
    at <= through && same_digest && !empty_digest
}

/// Whether a segment that follows `before_first` begins past everything that is restored.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> before_first <= through))]
pub(crate) fn begins_past(before_first: u64, through: u64) -> bool {
    before_first > through
}

/// Whether a declared loss gives the cut that is asked for: it names the same place and cut, its cut holds something, and its
/// birth is a real position within what is restored.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (same_place && same_cut && version != 0 && 1 <= birth_position <= through),
))]
pub(crate) fn loss_restores(same_place: bool, same_cut: bool, version: u64, birth_position: u64, through: u64) -> bool {
    same_place && same_cut && version != 0 && birth_position != 0 && birth_position <= through
}

/// Whether a frame is the committed reading of the cut: the first Home frame of its version. A frame without a time leaves the
/// time to the head that asserts it. One with a time must agree.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (version != 0 && version == cut && first_home
        && (time matches Some(time) ==> asserted == Some(time))),
))]
pub(crate) fn reads_cut(version: u64, cut: u64, first_home: bool, time: Option<i64>, asserted: Option<i64>) -> bool {
    let agrees = match (time, asserted) {
        (None, _) => true,
        (Some(time), Some(asserted)) => time == asserted,
        (Some(_), None) => false,
    };
    version != 0 && version == cut && first_home && agrees
}

/// Whether a batch is the birth batch of its segment: the first one, with nothing but the first record.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (begins && end == first)))]
pub(crate) fn is_birth_batch(begins: bool, end: u64, first: u64) -> bool {
    begins && end == first
}

/// Whether a birth record stands at the coordinates that its kind takes. An import is placed by its own root in the
/// first segment of its log. Every other birth is the first record of its log, on a line above what the child inherits.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        imported ==> out == (created && placed_import),
        !imported ==> out == on_own_line,
))]
pub(crate) fn birth_is_placed(imported: bool, created: bool, placed_import: bool, on_own_line: bool) -> bool {
    if imported { created && placed_import } else { on_own_line }
}

/// Whether a birth leads from another database to the one of the cut.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> (!child_is_own || unnamed_parent || parent_is_own || source_is_own),
))]
pub(crate) fn names_other_parent(child_is_own: bool, unnamed_parent: bool, parent_is_own: bool, source_is_own: bool) -> bool {
    child_is_own && !unnamed_parent && !parent_is_own && !source_is_own
}

/// Whether the point of a birth is the cut that is asked for.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (position == version && stated_time(time) == asserted)))]
pub(crate) fn point_is_cut(position: u64, version: u64, time: i64, asserted: Option<i64>) -> bool {
    let agrees = match asserted {
        Some(asserted) => time == asserted && time != i64::MIN,
        None => time == i64::MIN,
    };
    agrees && position == version
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (parent && position == version && stated_time(time) == asserted),
))]
pub(crate) fn inherits_point(parent: bool, position: u64, version: u64, time: i64, asserted: Option<i64>) -> bool {
    parent && point_is_cut(position, version, time, asserted)
}
