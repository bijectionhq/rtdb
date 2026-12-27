//! What makes a writerless boundary: the seat it is derived on, the cut it covers and the published
//! checkpoint that already is it.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub(crate) open spec fn low(one: i64, other: i64) -> i64 { if other < one { other } else { one } }

/// A segment that starts at `base` continues, with no gap, one that was sealed at `end`.
pub(crate) open spec fn continues(end: u64, base: u64) -> bool { end + 1 == base }

/// A checkpoint of this log at exactly `end`.
pub(crate) open spec fn is_boundary(same_log: bool, through: u64, end: u64) -> bool {
    same_log && through == end
}

}

/// Whether the reader is seated on the segment observed at the head, and that one starts right after the sealed `end`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (same_segment && continues(end, base))))]
pub(crate) fn is_seated(same_segment: bool, end: u64, base: u64) -> bool {
    same_segment && end < base && base - end == 1
}

/// The floor for readers: that of the catalog, or a lower one that the newest root published.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match published { Some(floor) => low(held, floor), None => held },
))]
pub(crate) fn reader_floor(held: i64, published: Option<i64>) -> i64 {
    match published {
        Some(floor) => if floor < held { floor } else { held },
        None => held,
    }
}

/// Whether the published checkpoint is the boundary at `end`. `evident` says that its evidence verifies.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (is_boundary(same_log, through, end) && evident),
))]
pub(crate) fn checkpoint_agrees(same_log: bool, through: u64, end: u64, evident: bool) -> bool {
    same_log && through == end && evident
}

/// Whether the cut names the version of the sealed end, and nothing was decided above that version.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (cut == version && decided <= version)))]
pub(crate) fn cut_covers(cut: u64, version: u64, decided: u64) -> bool {
    cut == version && decided <= version
}
