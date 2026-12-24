//! Fields of one type that stand beside each other in the fence, settlement and held-copy records, taken under their own
//! names.
//!
//! Each function takes the whole generated struct apart, without `..`, and builds the form in the same expression, as
//! `rtdb_adapter_api::carried` does for the wire. `verification/verus/told` proves each form against the declarations of
//! these records.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use crate::proto::{
    erasure_snapshot::{HeldCopies, SettledEvent},
    fence_floors::Issuer,
    instant_series_edit::{span, Span},
};

#[derive(Clone, Copy)]
pub(super) struct IssuerNumbers {
    pub(super) generation: Option<u64>,
    pub(super) store_epoch: Option<u64>,
}

/// The first record of held copies and the one that ended them.
#[derive(Clone, Copy)]
pub(super) struct CopiesSpan {
    pub(super) first: Option<u64>,
    pub(super) ended: Option<u64>,
}

/// The samples that a stored edit removes from a series, from `from` on and until `to`.
#[derive(Clone, Copy)]
pub(crate) struct SpanFields {
    pub(crate) from: Option<i64>,
    /// `Some(None)` is an end that the record says is not there, and `None` one that it lost.
    pub(crate) to: Option<Option<i64>>,
}

/// An event that settled at a place, every field as it was stored.
pub(super) struct SettledFields {
    pub(super) schema: Option<String>,
    pub(super) table: Option<String>,
    pub(super) generation: Option<u64>,
    pub(super) projection: Option<Vec<u8>>,
    pub(super) place: Option<Vec<u8>>,
    pub(super) event: Option<Vec<u8>>,
    pub(super) time: Option<i64>,
    pub(super) admitted_version: Option<u64>,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.generation == wire.generation, out.store_epoch == wire.store_epoch,
))]
pub(super) fn issuer_numbers(wire: &Issuer) -> IssuerNumbers {
    let Issuer { generation, lineage: _, store_epoch } = wire;
    IssuerNumbers { generation: *generation, store_epoch: *store_epoch }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.first == wire.first, out.ended == wire.ended))]
pub(super) fn copies_span(wire: &HeldCopies) -> CopiesSpan {
    let HeldCopies { unit: _, first, ended, state: _ } = wire;
    CopiesSpan { first: *first, ended: *ended }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.schema == wire.schema, out.table == wire.table, out.generation == wire.generation,
    out.projection == wire.projection, out.place == wire.place, out.event == wire.event,
    out.time == wire.time, out.admitted_version == wire.admitted_version,
))]
pub(super) fn settled(wire: SettledEvent) -> SettledFields {
    let SettledEvent { schema, table, generation, projection, place, event, time, admitted_version } = wire;
    SettledFields { schema, table, generation, projection, place, event, time, admitted_version }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.from == wire.from_micros,
    out.to == (match wire.end {
        Some(span::End::Unbounded(_)) => Some(None),
        Some(span::End::ToMicros(to)) => Some(Some(to)),
        None => None::<Option<i64>>,
    }),
))]
pub(crate) fn series_span(wire: &Span) -> SpanFields {
    let Span { from_micros, end } = wire;
    SpanFields {
        from: *from_micros,
        to: match end {
            Some(span::End::Unbounded(_)) => Some(None),
            Some(span::End::ToMicros(to)) => Some(Some(*to)),
            None => None,
        },
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.from_micros == Some(from),
    to matches Some(to) ==> out.end == Some(span::End::ToMicros(to)),
    to is None ==> (out.end matches Some(span::End::Unbounded(_))),
))]
pub(crate) fn span_message(from: i64, to: Option<i64>) -> Span {
    Span {
        from_micros: Some(from),
        end: Some(match to { None => span::End::Unbounded(span::Unbounded {}), Some(to) => span::End::ToMicros(to) }),
    }
}
