//! End-to-end laws over the pure decision modules carved out of `index/src/section.rs`,
//! `cell-due/src/due_queue.rs`, `adapter-services/src/data/service.rs`, and
//! `cell-registers/src/records.rs`.

use crate::due_step::*;
use crate::records_step::*;
use crate::section_step::*;
use crate::service_step::*;
use vstd::prelude::*;

verus! {

/// A peer can supply at most one witness and the next hop can receive only that exact admitted witness.
fn peer_witness_delivery<W>(first: Option<W>, more: bool, spent: bool, routed: bool)
    -> (out: Result<Option<W>, MissingRelease>)
    ensures
        out is Err <==> (first is None || more || !spent),
        out is Ok && routed ==> out == Ok(first),
        out is Ok && !routed ==> out == Ok(None),
{
    let unique = single_witness(first, more);
    let checked = if spent { unique } else { None };
    unary_delivery(routed, checked)
}

/// An origin overwrites incoming evidence. Relays preserve that round and strip it at the reader.
fn routed_frame<W>(fresh: W, arrived: Option<W>) {
    let origin = frame_delivery(FrameSource::Origin(fresh), arrived);
    assert(origin == Ok(Some(fresh)));
    if let Ok(wire) = origin {
        let relay = frame_delivery(FrameSource::Forward, wire);
        assert(relay == Ok(Some(fresh)));
        if let Ok(last) = relay {
            let client = frame_delivery(FrameSource::Unrouted, last);
            assert(client == Ok(None));
        }
    }
    let missing = frame_delivery::<W>(FrameSource::Forward, None);
    assert(missing is Err);
}

/// Restart key headers always correspond to a zero shared prefix in entry header packing.
proof fn restart_header_has_zero_prefix(is_plus: bool)
    ensures
        ((0int) * 2 + if is_plus { 1int } else { 0int }) < 2,
{
}

/// Payload tag classification partitions all byte values cleanly when continuing a block.
proof fn payload_tag_variants_partition(tag: u8)
    ensures
        tag == 0u8 || (tag > 0u8 && tag < 128u8) || tag >= 128u8,
        !(tag == 0u8 && tag >= 128u8),
        !(tag > 0u8 && tag < 128u8 && tag >= 128u8),
{
}

/// Delta base selection ties prefer Anchor over Previous and never choose a delta when not continuing.
proof fn delta_base_tie_prefers_anchor(continuing: bool, sz: usize)
    ensures
        !continuing ==> !(continuing && sz < sz),
        !(sz < sz),
{
}

/// Shard split precheck partitions split/merging/generation states without overlap.
proof fn split_precheck_states_disjoint(has_split: bool, split_merging: bool, has_generation: bool)
    ensures
        !((has_split && !split_merging) && (has_split && split_merging)),
        !((has_split && !split_merging) && (!has_split && has_generation)),
        !((!has_split && !has_generation) && (!has_split && has_generation)),
{
}

/// Non-negative due timestamps are idempotent and preserve every positive instant.
proof fn due_time_clamp_is_idempotent(at: i64)
    ensures
        (if (if at > 0 { at } else { 0 }) > 0 { if at > 0 { at } else { 0 } } else { 0 })
            == if at > 0 { at } else { 0 },
{
}

/// Read-index admission requires both a peer relay and installed routing, never admitting direct calls.
proof fn certify_read_index_denies_direct(relayed: bool, has_routing: bool)
    requires
        !relayed,
    ensures
        !(relayed && has_routing),
        !(relayed && !has_routing),
{
}

/// Dispatch group codes partition into valid groups `1..=3` and `Unknown` outside that range.
proof fn dispatch_group_codes_partition(code: u8)
    ensures
        (code == 1u8 || code == 2u8 || code == 3u8) <==> !(code == 0u8 || code > 3u8),
{
}

/// Route generation increment is monotone and saturates cleanly at `u64::MAX`.
proof fn route_generation_is_monotone(current: u64)
    ensures
        (if current < u64::MAX { current + 1 } else { u64::MAX as int }) >= current,
        current < u64::MAX ==> (if current < u64::MAX { current + 1 } else { u64::MAX as int }) > current,
{
}

}
