//! What the adapter decides before it asks the backend, and about what the backend answers.
//!
//! `verification/verus/log_adapter_steps` mounts this file and `rust/crates/log` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What happens to an append whose meaning depends on the generation that decided it.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Admission {
    /// The batch is not of this writer's log and epoch.
    Refused,
    /// The writer holds another generation, so the caller has to decide again.
    Rolled,
    Sent,
}

/// A client serves a scope only under the cluster and the owner that the scope names.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> same_cluster && same_owner))]
pub(crate) fn serves_scope(same_cluster: bool, same_owner: bool) -> bool {
    same_cluster && same_owner
}

/// Positions start at one, and a read names at least one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> 0 < first <= through))]
pub(crate) fn readable(first: u64, through: u64) -> bool {
    first != 0 && first <= through
}

/// A loss proof is no commit proof, and an empty proof shows nothing.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> expected_kind && !empty))]
pub(crate) fn usable_proof(expected_kind: bool, empty: bool) -> bool {
    expected_kind && !empty
}

/// The bytes hold a whole header and start with the tag of the format.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> length >= header && tagged))]
pub(crate) fn frame_held(length: usize, header: usize, tagged: bool) -> bool {
    length >= header && tagged
}

/// A frame counts only in the log and at the position that it names.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> same_database && named == at))]
pub(crate) fn frame_stands(same_database: bool, named: u64, at: u64) -> bool {
    same_database && named == at
}

/// One batch belongs to one database and one writer epoch.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> same_database && same_epoch))]
pub(crate) fn joins_batch(same_database: bool, same_epoch: bool) -> bool {
    same_database && same_epoch
}

/// The position of the frame `index` of a batch that starts at `first`. There is none before the first position of a log or
/// past the last.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if first != 0 && first + index <= u64::MAX { Some((first + index) as u64) } else { None },
))]
pub(crate) fn batch_position(first: u64, index: u64) -> Option<u64> {
    if first == 0 { None } else { first.checked_add(index) }
}

/// A log is parked only under an image, and only where a next position remains.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> !without_image && through < u64::MAX))]
pub(crate) fn parkable(without_image: bool, through: u64) -> bool {
    !without_image && through != u64::MAX
}

/// The seal that the backend shows is the one asked for.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> sealed == through && same_root))]
pub(crate) fn parked_as_asked(sealed: u64, through: u64, same_root: bool) -> bool {
    sealed == through && same_root
}

/// A foreign batch is refused whatever generation stands, since no roll makes it this writer's.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Refused <==> !(same_database && same_epoch),
    out is Sent <==> same_database && same_epoch && same_generation,
))]
pub(crate) fn admission(same_database: bool, same_epoch: bool, same_generation: bool) -> Admission {
    if !(same_database && same_epoch) {
        Admission::Refused
    } else if same_generation {
        Admission::Sent
    } else {
        Admission::Rolled
    }
}
