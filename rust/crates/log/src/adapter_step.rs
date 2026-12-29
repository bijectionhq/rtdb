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

/// Only a nonempty packet from one database can name a final log position.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if one_database && first > 0 && count > 0 && first + count - 1 <= u64::MAX {
        Some((first + count - 1) as u64)
    } else { None },
))]
pub(crate) fn packet_last(first: u64, count: u64, one_database: bool) -> Option<u64> {
    if !one_database || count == 0 { None } else { batch_position(first, count - 1) }
}

/// Both the acknowledgement and the verified proof must end at this packet's database and position.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> same_database && through == last))]
pub(crate) fn packet_cursor(last: u64, through: u64, same_database: bool) -> bool {
    last == through && same_database
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if first <= at <= last { Some((at - first) as u64) } else { None },
))]
pub(crate) fn packet_offset(first: u64, last: u64, at: u64) -> Option<u64> {
    if at < first || at > last { None } else { Some(at - first) }
}

/// The opening names the same slot as the payload, even on targets with narrower indices.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> offset < payloads@.len(),
    out matches Some((payload, index)) ==> (index == offset && *payload == payloads@[offset as int]),
))]
pub(crate) fn opening_payload<T>(payloads: &[T], offset: u64) -> Option<(&T, u64)> {
    if offset as u128 >= payloads.len() as u128 { return None; }
    Some((&payloads[offset as usize], offset))
}

/// Counts and payload lengths occupy exactly four bytes on the wire.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if size <= u32::MAX { Some(size as u32) } else { None },
))]
pub(crate) fn packet_size(size: usize) -> Option<u32> {
    if size > u32::MAX as usize { None } else { Some(size as u32) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> length <= remaining))]
pub(crate) fn payload_fits(length: usize, remaining: usize) -> bool {
    length <= remaining
}

/// The first eight bytes name the version, leaving the segment in network byte order.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ =~= id@.subrange(8, 24)))]
pub(crate) fn segment_bytes(id: &[u8; 24]) -> [u8; 16] {
    [
        id[8], id[9], id[10], id[11], id[12], id[13], id[14], id[15],
        id[16], id[17], id[18], id[19], id[20], id[21], id[22], id[23],
    ]
}
