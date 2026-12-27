//! Consequences of public identity selection, checksum extension and snapshot reuse.

use crate::{
    class::caller_action, public,
    durable_w46_step::{appended, bits, ieee, prefix},
    error_w46_step::{Identity, KindName, identifies, selected, wire_name},
    kind::{BusyKind, Kind, Overload},
    public::Detail,
    retention_w46_step::same_origin,
};
use vstd::prelude::*;

verus! {

/// Both public projections select the detail exactly when that detail is reported.
proof fn selected_detail_is_reported(detail: Option<Detail>, asked: Detail, kind: &Kind)
    ensures (selected(detail, kind) == Identity::Detail(asked)) == identifies(detail, asked),
{
    match detail { Some(_) => {}, None => {} }
}

/// The details that name a caller action fix that action even across different kinds.
proof fn the_public_detail_is_independent_of_kind(detail: Detail, left: &Kind, right: &Kind)
    requires
        detail == public::ASSERT_FAILED || detail == public::INVALID_READ_WITNESS
        || detail == public::DUPLICATE || detail == public::CAPACITY_EXCEEDED
        || detail == public::NAME_TAKEN || detail == public::ID_TAKEN
        || detail == public::WRITER_EPOCH_STALE || detail == public::CUT_RETIRED
        || detail == public::INCOMPLETE_HISTORY || detail == public::GENERATION_BELOW_FLOOR
        || detail == public::UNIT_ERASED_SINCE_DECISION || detail == public::OUTCOME_UNKNOWN,
    ensures caller_action(Some(detail), left) == caller_action(Some(detail), right),
{
}

/// An overload without a declared detail still names the particular resource that ran out.
proof fn overload_keeps_its_dimension(kind: &Kind, dimension: Overload)
    requires *kind == Kind::Busy(BusyKind::Overloaded(dimension)),
    ensures
        selected(None, kind) == Identity::Kind(kind),
        wire_name(kind) == KindName::Overload(dimension),
{
}

/// Extending a prefix by one byte uses the entry at the reflected low byte.
proof fn extend_from_table(table: Seq<u32>, bytes: Seq<u8>, start: u32, n: nat)
    requires ieee(table), n < bytes.len(),
    ensures ({
        let sum = prefix(start, bytes, n);
        let index = ((sum & 255u32) as u8) ^ bytes[n as int];
        prefix(start, bytes, n + 1) == ((sum >> 8u32) ^ table[index as int])
    }),
{
    let sum = prefix(start, bytes, n);
    let index = ((sum & 255u32) as u8) ^ bytes[n as int];
    assert(table[index as int] == bits(index, 8));
    reveal_with_fuel(prefix, 2);
    assert(prefix(start, bytes, n + 1) == appended(sum, bytes[n as int]));
}

/// Two successive reuses keep the original birth, even for an inherited log.
proof fn reuse_preserves_birth(first: Option<u64>, next: Option<u64>, last: Option<u64>, stream: bool, placement: bool)
    requires same_origin(stream, placement, next, first), same_origin(stream, placement, last, next),
    ensures same_origin(stream, placement, last, first),
{
}

}
