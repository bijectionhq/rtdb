//! What the adapter decides before it asks the backend, and about what the backend answers.
//!
//! `verification/verus/log_adapter_steps` mounts this file and `rust/crates/log` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What happens to an append whose meaning depends on the generation that decided it.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
// lean-link: log_adapter
pub(crate) enum Admission {
    /// The batch is not of this writer's log and epoch.
    Refused,
    /// The writer holds another generation, so the caller has to decide again.
    Rolled,
    Sent,
}

/// What the holder of a log port is to the keepers behind it (X-23).
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
// lean-link: log_adapter
pub(crate) enum Standing {
    /// The log runs in this process, which alone holds it. No keeper reads a certificate.
    InProcess,
    /// The certificate states the writer's access, which only a pool's member is issued.
    Member,
    /// A certificate of any other role.
    Reader,
}

#[cfg(verus_keep_ghost)]
verus! {

// lean-link: log_adapter = RTDB.Log.Adapter.standingOf
pub(crate) open spec fn certificate_standing(states_writer: bool) -> Standing {
    if states_writer { Standing::Member } else { Standing::Reader }
}

// lean-link: log_adapter = RTDB.Log.Adapter.mayChange
pub(crate) open spec fn change_allowed(standing: Standing) -> bool {
    match standing {
        Standing::InProcess => true,
        Standing::Member => true,
        Standing::Reader => false,
    }
}

// lean-link: log_adapter = RTDB.Log.Adapter.servesScope
pub open spec fn scope_allowed(cluster: bool, owner: bool) -> bool {
    cluster && owner
}

// lean-link: log_adapter = RTDB.Log.Adapter.readable
pub open spec fn read_allowed(start: u64, stop: u64) -> bool {
    start > 0 && start <= stop
}

// lean-link: log_adapter = RTDB.Log.Adapter.usableProof
pub open spec fn proof_allowed(kind: bool, empty: bool) -> bool {
    kind && !empty
}

// lean-link: log_adapter = RTDB.Log.Adapter.frameHeld
pub open spec fn header_present(bytes: usize, header: usize, tagged: bool) -> bool {
    tagged && header <= bytes
}

// lean-link: log_adapter = RTDB.Log.Adapter.frameStands
pub open spec fn frame_named(database: bool, named: u64, position: u64) -> bool {
    database && position == named
}

// lean-link: log_adapter = RTDB.Log.Adapter.joinsBatch
pub open spec fn batch_member(database: bool, epoch: bool) -> bool {
    database && epoch
}

// lean-link: log_adapter = RTDB.Log.Adapter.batchPosition
pub open spec fn batch_slot(start: u64, index: u64, result: Option<u64>) -> bool {
    match result {
        Some(n) => start > 0 && start + index <= u64::MAX && n == start + index,
        None => start == 0 || start + index > u64::MAX,
    }
}

// lean-link: log_adapter = RTDB.Log.Adapter.parkable
pub open spec fn park_allowed(missing: bool, cut: u64) -> bool {
    !missing && cut < u64::MAX
}

// lean-link: log_adapter = RTDB.Log.Adapter.admission
pub(crate) open spec fn append_decision(database: bool, epoch: bool, generation: bool) -> Admission {
    if !database || !epoch { Admission::Refused }
    else if generation { Admission::Sent }
    else { Admission::Rolled }
}

// lean-link: log_adapter = RTDB.Log.Adapter.packetLast
pub open spec fn packet_end(start: u64, count: u64, single: bool, result: Option<u64>) -> bool {
    match result {
        Some(n) => single && start > 0 && count > 0 && start + count - 1 <= u64::MAX
            && n + 1 == start + count,
        None => !single || start == 0 || count == 0 || start + count - 1 > u64::MAX,
    }
}

// lean-link: log_adapter = RTDB.Log.Adapter.packetCursor
pub open spec fn packet_confirmed(last: u64, through: u64, database: bool) -> bool {
    database && through == last
}

// lean-link: log_adapter = RTDB.Log.Adapter.packetOffset
pub open spec fn packet_slot(start: u64, last: u64, position: u64, result: Option<u64>) -> bool {
    match result {
        Some(i) => start + i == position && position <= last,
        None => position < start || last < position,
    }
}

// lean-link: log_adapter = RTDB.Log.Adapter.packetSize
pub open spec fn wire_size(bytes: usize, result: Option<u32>) -> bool {
    match result {
        Some(n) => bytes <= u32::MAX && n == bytes,
        None => bytes > u32::MAX,
    }
}

// lean-link: log_adapter = RTDB.Log.Adapter.payloadFits
pub open spec fn payload_held(bytes: usize, remaining: usize) -> bool {
    bytes <= remaining
}

}

/// A client serves a scope only under the cluster and the owner that the scope names.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> scope_allowed(same_cluster, same_owner)))]
pub(crate) fn serves_scope(same_cluster: bool, same_owner: bool) -> bool {
    same_cluster && same_owner
}

/// What a certificate makes of its holder, by whether it states the writer's access.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == certificate_standing(states_writer)))]
pub(crate) fn certified(states_writer: bool) -> Standing {
    if states_writer { Standing::Member } else { Standing::Reader }
}

/// Whether a request that changes a log may leave the port.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> change_allowed(standing)))]
pub(crate) fn may_change(standing: Standing) -> bool {
    match standing {
        Standing::InProcess | Standing::Member => true,
        Standing::Reader => false,
    }
}

/// Positions start at one, and a read names at least one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> read_allowed(first, through)))]
pub(crate) fn readable(first: u64, through: u64) -> bool {
    first != 0 && first <= through
}

/// A loss proof is no commit proof, and an empty proof shows nothing.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> proof_allowed(expected_kind, empty)))]
pub(crate) fn usable_proof(expected_kind: bool, empty: bool) -> bool {
    expected_kind && !empty
}

/// The bytes hold a whole header and start with the tag of the format.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> header_present(length, header, tagged)))]
pub(crate) fn frame_held(length: usize, header: usize, tagged: bool) -> bool {
    length >= header && tagged
}

/// A frame counts only in the log and at the position that it names.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> frame_named(same_database, named, at)))]
pub(crate) fn frame_stands(same_database: bool, named: u64, at: u64) -> bool {
    same_database && named == at
}

/// One batch belongs to one database and one writer epoch.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> batch_member(same_database, same_epoch)))]
pub(crate) fn joins_batch(same_database: bool, same_epoch: bool) -> bool {
    same_database && same_epoch
}

/// The position of the frame `index` of a batch that starts at `first`. There is none before the first position of a log or
/// past the last.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if first != 0 && first + index <= u64::MAX { Some((first + index) as u64) } else { None },
    batch_slot(first, index, out),
))]
pub(crate) fn batch_position(first: u64, index: u64) -> Option<u64> {
    if first == 0 { None } else { first.checked_add(index) }
}

/// A log is parked only under an image, and only where a next position remains.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> park_allowed(without_image, through)))]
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
    out == append_decision(same_database, same_epoch, same_generation),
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
    packet_end(first, count, one_database, out),
))]
pub(crate) fn packet_last(first: u64, count: u64, one_database: bool) -> Option<u64> {
    if !one_database || count == 0 { None } else { batch_position(first, count - 1) }
}

/// Both the acknowledgement and the verified proof must end at this packet's database and position.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> packet_confirmed(last, through, same_database)))]
pub(crate) fn packet_cursor(last: u64, through: u64, same_database: bool) -> bool {
    last == through && same_database
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if first <= at <= last { Some((at - first) as u64) } else { None },
    packet_slot(first, last, at, out),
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
    wire_size(size, out),
))]
pub(crate) fn packet_size(size: usize) -> Option<u32> {
    if size > u32::MAX as usize { None } else { Some(size as u32) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> payload_held(length, remaining)))]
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

/// Only a member of this batch gets a position, and the index must fit the log.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> same_database && same_epoch && first > 0 && first + index <= u64::MAX,
    out matches Some(at) ==> at == first + index,
))]
pub(crate) fn member_position(first: u64, index: usize, same_database: bool, same_epoch: bool) -> Option<u64> {
    if !joins_batch(same_database, same_epoch) || index as u128 > u64::MAX as u128 {
        return None;
    }
    batch_position(first, index as u64)
}

/// Consume a payload only when both its log position and its entire byte range exist.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> first > 0 && first + index <= u64::MAX && size <= remaining,
    out matches Some((at, length)) ==> at == first + index && length == size,
))]
pub(crate) fn payload_extent(first: u64, index: u64, size: u32, remaining: usize) -> Option<(u64, usize)> {
    if size as u64 > usize::MAX as u64 || !payload_fits(size as usize, remaining) {
        return None;
    }
    match batch_position(first, index) {
        Some(at) => Some((at, size as usize)),
        None => None,
    }
}

/// A state from another owner is indistinguishable from an absent log.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if same_owner { Some(phase) } else { None },
))]
pub(crate) fn owned_phase<T>(same_owner: bool, phase: T) -> Option<T> {
    if same_owner { Some(phase) } else { None }
}
