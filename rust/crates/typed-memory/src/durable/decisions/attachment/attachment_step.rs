//! Which root an attachment opens on, what it still replays and which publication it may answer.
//!
//! `verification/verus/w32_c06_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// A root of a real generation that names the position at which the journal holds it.
pub(super) open spec fn admissible(generation: u64, through: u64, stated: u64, end: u64) -> bool {
    generation > 0 && through == stated && through <= end
}

/// Decisions past the root wait to be replayed.
pub(super) open spec fn has_suffix(through: u64, end: u64) -> bool { through < end }

}

/// The bytes of a root: its header and its image. `None` where no buffer can hold them.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> header + image <= usize::MAX,
    out matches Some(bytes) ==> bytes == header + image,
))]
pub(super) fn root_bytes(header: usize, image: usize) -> Option<usize> {
    if image <= usize::MAX - header { Some(header + image) } else { None }
}

/// Whether an attachment opens on a root. The root states its own position, so one moved to another is refused.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> admissible(generation, through, stated, end)))]
pub(super) fn admits_root(generation: u64, through: u64, stated: u64, end: u64) -> bool {
    generation != 0 && stated == through && end >= through
}

/// Whether the root alone is behind the journal, so the attachment takes no turn before it has replayed the rest.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> has_suffix(through, end)))]
pub(super) fn owes_replay(through: u64, end: u64) -> bool {
    through < end
}

/// How many decisions the journal holds past its root.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires through <= end,
    ensures out + through == end,
))]
pub(super) fn suffix(through: u64, end: u64) -> u64 {
    end - through
}

/// Whether a replay that stopped at `at` consumed every decision.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> at == end))]
pub(super) fn is_whole(at: u64, end: u64) -> bool {
    at == end
}

/// Whether the keeper takes a turn: its body, and the checkpoint that the host could owe after it. A `successor` of `None` is
/// longer than any buffer.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> body <= limit && (successor matches Some(root) && root <= limit),
))]
pub(super) fn fits(body: usize, successor: Option<usize>, limit: usize) -> bool {
    match successor {
        Some(root) => body <= limit && root <= limit,
        None => false,
    }
}

/// Whether the keeper published what was asked: the journal ends at the position of the write, holds its image, and the receipt
/// names the same position. Anything else is unknown until the attachment opens again.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> at == end && image_held && same_position))]
pub(super) fn is_published(at: u64, end: u64, image_held: bool, same_position: bool) -> bool {
    end == at && image_held && same_position
}

/// Whether `ordinal` is the immediate successor of `at` without overflow.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> at < u64::MAX && ordinal == at + 1))]
pub(super) fn continues(at: u64, ordinal: u64) -> bool {
    at < u64::MAX && ordinal == at + 1
}

/// The immediate successor of `position`, or `None` at `u64::MAX`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> position < u64::MAX,
    out matches Some(next) ==> next == position + 1,
))]
pub(super) fn next_position(position: u64) -> Option<u64> {
    if position < u64::MAX { Some(position + 1) } else { None }
}
