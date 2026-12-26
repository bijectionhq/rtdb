//! Whether a writer may still park the head that it was asked for, and what its seal states.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Who certifies the recovery of a park.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Certifier {
    /// The one that the attempt before had, or none if it had none.
    AsBefore,
    /// The one of this node, if a route of the database is on record.
    IfRouted,
    Nobody,
}

/// Why a stopped writer cut no root.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Uncut {
    /// The recovery image was refused, and the writer goes on.
    Uncertified,
    /// The writer was released, and the park appended nothing of the refused batch. Logkeeper refuses the appends of a segment
    /// that is `D_SEG` old, before the writer tick rolls it.
    Expired,
    Refused,
}

/// Whether the head is still the one selected for a park. It may have moved past `selected` by edits of its annex, and no
/// writer sealed it since.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> same_pool && here && last_seal <= selected && selected <= version,
))]
pub(super) fn is_selected(same_pool: bool, here: bool, last_seal: u64, selected: u64, version: u64) -> bool {
    same_pool && here && last_seal <= selected && version >= selected
}

/// Whether an idle park is one of a writer that woke for an erase alone, whose database stays suspended.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> (!idle || !transient)))]
pub(super) fn ends_erase(idle: bool, transient: bool) -> bool {
    idle && transient
}

/// Who certifies a park. `again`: the segment expired under an attempt before. `offered`: this node has a certifier.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is AsBefore <==> again, out is IfRouted <==> !again && offered,
))]
pub(super) fn certifier(again: bool, offered: bool) -> Certifier {
    if again {
        Certifier::AsBefore
    } else if offered {
        Certifier::IfRouted
    } else {
        Certifier::Nobody
    }
}

/// Whether a batch ends at `position`, so that a cut there has a time and a digest. Position zero has none.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> position == 0))]
pub(super) fn has_batch(position: u64) -> bool {
    position != 0
}

/// Whether the head is still the one that the writer cut. `same_segment` says whether it names the segment that the park read,
/// and is none where the park read no segment.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> active && same_segment != Some(false)))]
pub(super) fn is_still_cut(active: bool, same_segment: Option<bool>) -> bool {
    active && match same_segment {
        Some(same) => same,
        None => true,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is Uncertified <==> uncertified, out is Expired <==> !uncertified && expired,
))]
pub(super) fn uncut(uncertified: bool, expired: bool) -> Uncut {
    if uncertified {
        Uncut::Uncertified
    } else if expired {
        Uncut::Expired
    } else {
        Uncut::Refused
    }
}

/// Whether the seal that a writer settled is that of the end it parked at: it is of the `same_segment`, and its batch ends
/// `through` there. A seal without a batch shows no end.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> same_segment && last == Some(through)))]
pub(super) fn is_own_end(same_segment: bool, last: Option<u64>, through: u64) -> bool {
    same_segment && match last {
        Some(last) => last == through,
        None => false,
    }
}
