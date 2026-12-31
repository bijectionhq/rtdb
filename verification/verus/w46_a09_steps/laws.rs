//! Public error identity and the log origin of retention snapshots.

use crate::{class::caller_action, public, error_w46_step::{Identity, KindName, identifies, selected, wire_name}, kind::{BusyKind, Kind, Overload}, public::Detail, retention_w46_step::same_origin};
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
        detail == Detail::of_wire(24) || detail == Detail::of_wire(126)
        || detail == Detail::of_wire(136) || detail == Detail::of_wire(129)
        || detail == Detail::of_wire(63) || detail == Detail::of_wire(198)
        || detail == Detail::of_wire(61) || detail == Detail::of_wire(55)
        || detail == Detail::of_wire(57) || detail == Detail::of_wire(142)
        || detail == Detail::of_wire(137) || detail == Detail::of_wire(72),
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

/// Two successive reuses keep the original birth, even for an inherited log.
proof fn reuse_preserves_birth(first: Option<u64>, next: Option<u64>, last: Option<u64>, stream: bool, placement: bool)
    requires same_origin(stream, placement, next, first), same_origin(stream, placement, last, next),
    ensures same_origin(stream, placement, last, first),
{
}

}
