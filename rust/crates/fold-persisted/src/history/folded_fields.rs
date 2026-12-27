//! Fields of one type that stand beside each other in the fence, settlement and held-copy records, taken under their own
//! names.
//!
//! Each function takes the whole generated struct apart, without `..`, and builds the form in the same expression, as
//! `rtdb_adapter_api::carried` does for the wire. `verification/verus/told` proves each form against the declarations of
//! these records.

#![allow(unexpected_cfgs)]

#[cfg(all(verus_keep_ghost, told_messages))]
use vstd::prelude::*;

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use crate::contract as rtdb_tx_contract;
use rtdb_tx_contract::fold::{fence_floors::Issuer, instant_series_edit::{span, Span}};
use crate::proto::{
    erasure_snapshot::{HeldCopies, SettledEvent},
    grouped_expiry_carries::Admission,
    BasisEntry, CountRangeEntry, ForkCapEntry, ForkEdgeEntry, HistoryPin, PublicationAddressEntry, RestoreEntry, RestoreMarkEntry, ScopedHoldEntry,
};
use crate::said_limits::{key_bound, key_bound_message, valid_at, valid_at_message, Ends, EndsTold};
#[cfg(all(verus_keep_ghost, told_messages))]
use crate::said_limits::{bound_says, time_says};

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

#[cfg(all(verus_keep_ghost, told_messages))]
verus! {

// lean-link: fold_presence = RTDB.Repr.FoldPresence.spanKnown
pub(super) open spec fn span_known(start: bool, end_tag: bool) -> bool {
    start && end_tag
}

// lean-link: fold_presence = RTDB.Repr.FoldPresence.rangeKnown
pub(super) open spec fn range_known(lower: bool, upper: bool, time: bool) -> bool {
    lower && upper && time
}

}

#[cfg_attr(all(verus_keep_ghost, told_messages), verus_spec(out => ensures
    out.generation == wire.generation, out.store_epoch == wire.store_epoch,
))]
pub(super) fn issuer_numbers(wire: &Issuer) -> IssuerNumbers {
    let Issuer { generation, lineage: _, store_epoch } = wire;
    IssuerNumbers { generation: *generation, store_epoch: *store_epoch }
}

#[cfg_attr(all(verus_keep_ghost, told_messages), verus_spec(out => ensures out.first == wire.first, out.ended == wire.ended))]
pub(super) fn copies_span(wire: &HeldCopies) -> CopiesSpan {
    let HeldCopies { unit: _, first, ended, state: _ } = wire;
    CopiesSpan { first: *first, ended: *ended }
}

#[cfg_attr(all(verus_keep_ghost, told_messages), verus_spec(out => ensures
    out.schema == wire.schema, out.table == wire.table, out.generation == wire.generation,
    out.projection == wire.projection, out.place == wire.place, out.event == wire.event,
    out.time == wire.time, out.admitted_version == wire.admitted_version,
))]
pub(super) fn settled(wire: SettledEvent) -> SettledFields {
    let SettledEvent { schema, table, generation, projection, place, event, time, admitted_version } = wire;
    SettledFields { schema, table, generation, projection, place, event, time, admitted_version }
}

#[cfg_attr(all(verus_keep_ghost, told_messages), verus_spec(out => ensures
    out.from == wire.from_micros,
    (out.from is Some && out.to is Some) == span_known(wire.from_micros is Some, wire.end is Some),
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

#[cfg_attr(all(verus_keep_ghost, told_messages), verus_spec(out => ensures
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

/// A cut that a fork or a restore made in the lineage, every field as it was stored.
pub(super) struct CapFields {
    pub(super) at: Option<u64>,
    pub(super) position: Option<u64>,
    pub(super) system_time: Option<i64>,
}

#[cfg_attr(all(verus_keep_ghost, told_messages), verus_spec(out => ensures
    out.at == wire.at, out.position == wire.position, out.system_time == wire.system_time,
))]
pub(super) fn cap(wire: ForkCapEntry) -> CapFields {
    let ForkCapEntry {
        at, position, system_time,
    } = wire;
    CapFields {
        at, position, system_time,
    }
}

/// The edge from a fork to its parent.
pub(super) struct EdgeFields {
    pub(super) predecessor: Option<Vec<u8>>,
    pub(super) through: Option<u64>,
    pub(super) evidence: Option<Vec<u8>>,
    pub(super) frontier: Option<u64>,
}

#[cfg_attr(all(verus_keep_ghost, told_messages), verus_spec(out => ensures
    out.predecessor == wire.predecessor, out.through == wire.through, out.evidence == wire.evidence,
    out.frontier == wire.frontier,
))]
pub(super) fn edge(wire: ForkEdgeEntry) -> EdgeFields {
    let ForkEdgeEntry {
        predecessor, through, evidence, frontier,
    } = wire;
    EdgeFields {
        predecessor, through, evidence, frontier,
    }
}

/// A restore that stands. `position` is the cut that it went back to, `at` is its marker, and `through` is how far its
/// root covers.
pub(super) struct RestoreFields {
    pub(super) position: Option<u64>,
    pub(super) cap: Option<i64>,
    pub(super) at: Option<u64>,
    pub(super) through: Option<u64>,
    pub(super) root: Option<Vec<u8>>,
    pub(super) kept: Option<Vec<u8>>,
    pub(super) scope_change: Option<Vec<u8>>,
    pub(super) previous_marker: Option<u64>,
    pub(super) marker_commit_micros: Option<i64>,
}

#[cfg_attr(all(verus_keep_ghost, told_messages), verus_spec(out => ensures
    out.position == wire.position, out.cap == wire.cap, out.at == wire.at, out.through == wire.through,
    out.root == wire.root, out.kept == wire.kept, out.scope_change == wire.scope_change,
    out.previous_marker == wire.previous_marker, out.marker_commit_micros == wire.marker_commit_micros,
))]
pub(super) fn restore(wire: RestoreEntry) -> RestoreFields {
    let RestoreEntry {
        position, cap, at, through, root, kept, scope_change, previous_marker, marker_commit_micros,
    } = wire;
    RestoreFields {
        position, cap, at, through, root, kept, scope_change, previous_marker, marker_commit_micros,
    }
}

/// The mark of a restore that left the list.
pub(super) struct MarkFields {
    pub(super) position: Option<u64>,
    pub(super) cap: Option<i64>,
    pub(super) at: Option<u64>,
    pub(super) marker_commit_micros: Option<i64>,
    pub(super) previous_marker: Option<u64>,
}

#[cfg_attr(all(verus_keep_ghost, told_messages), verus_spec(out => ensures
    out.position == wire.position, out.cap == wire.cap, out.at == wire.at,
    out.marker_commit_micros == wire.marker_commit_micros, out.previous_marker == wire.previous_marker,
))]
pub(super) fn restore_mark(wire: RestoreMarkEntry) -> MarkFields {
    let RestoreMarkEntry {
        position, cap, at, marker_commit_micros, previous_marker,
    } = wire;
    MarkFields {
        position, cap, at, marker_commit_micros, previous_marker,
    }
}

/// The rows of one group that settled at one version, every field as it was stored.
pub(super) struct CarryFields {
    pub(super) schema: Option<String>,
    pub(super) table: Option<String>,
    pub(super) projection: Option<Vec<u8>>,
    /// The generation of the section that counts the group.
    pub(super) generation: Option<u64>,
    pub(super) ordered_group: Option<Vec<u8>>,
    pub(super) admitted_micros: Option<i64>,
    pub(super) admitted_version: Option<u64>,
    pub(super) rows: Option<u64>,
    pub(super) sums: Vec<Vec<u8>>,
    pub(super) live_erase: Option<bool>,
    /// The owner and the version of its place that the partial was taken from. Both are `None` for this owner's own.
    pub(super) absorbed_shard: Option<u32>,
    pub(super) absorbed_place: Option<u64>,
}

/// The same as its writer has it.
pub(super) struct CarryRow {
    pub(super) schema: String,
    pub(super) table: String,
    pub(super) projection: Vec<u8>,
    pub(super) generation: u64,
    pub(super) ordered_group: Vec<u8>,
    pub(super) admitted_micros: i64,
    pub(super) admitted_version: u64,
    pub(super) rows: u64,
    pub(super) sums: Vec<Vec<u8>>,
    pub(super) live_erase: bool,
    pub(super) absorbed_shard: Option<u32>,
    pub(super) absorbed_place: Option<u64>,
}

#[cfg_attr(all(verus_keep_ghost, told_messages), verus_spec(out => ensures
    out.schema == wire.schema, out.table == wire.table, out.projection == wire.projection, out.generation == wire.generation,
    out.ordered_group == wire.ordered_group, out.admitted_micros == wire.admitted_micros,
    out.admitted_version == wire.admitted_version, out.rows == wire.rows, out.sums == wire.sums,
    out.live_erase == wire.live_erase, out.absorbed_shard == wire.absorbed_shard, out.absorbed_place == wire.absorbed_place,
))]
pub(super) fn carry(wire: Admission) -> CarryFields {
    let Admission {
        schema, table, projection, generation, ordered_group, admitted_micros, rows, sums, live_erase, admitted_version, absorbed_shard,
        absorbed_place,
    } = wire;
    CarryFields {
        schema, table, projection, generation, ordered_group, admitted_micros, admitted_version, rows, sums, live_erase, absorbed_shard,
        absorbed_place,
    }
}

#[cfg_attr(all(verus_keep_ghost, told_messages), verus_spec(out => ensures
    out.schema == Some(row.schema), out.table == Some(row.table), out.projection == Some(row.projection),
    out.generation == Some(row.generation), out.ordered_group == Some(row.ordered_group),
    out.admitted_micros == Some(row.admitted_micros), out.admitted_version == Some(row.admitted_version),
    out.rows == Some(row.rows), out.sums == row.sums, out.live_erase == Some(row.live_erase),
    out.absorbed_shard == row.absorbed_shard, out.absorbed_place == row.absorbed_place,
))]
pub(super) fn carry_message(row: CarryRow) -> Admission {
    let CarryRow {
        schema, table, projection, generation, ordered_group, admitted_micros, admitted_version, rows, sums, live_erase, absorbed_shard,
        absorbed_place,
    } = row;
    Admission {
        schema: Some(schema), table: Some(table), projection: Some(projection), generation: Some(generation),
        ordered_group: Some(ordered_group), admitted_micros: Some(admitted_micros), rows: Some(rows), sums, live_erase: Some(live_erase),
        admitted_version: Some(admitted_version), absorbed_shard, absorbed_place,
    }
}

/// A hold on one basis.
pub(super) struct HoldFields {
    pub(super) id: Option<Vec<u8>>,
    pub(super) owner: Option<Vec<u8>>,
    pub(super) basis: Option<BasisEntry>,
    pub(super) valid_at: Option<i64>,
    pub(super) expires_at: Option<i64>,
    pub(super) publication: Option<PublicationAddressEntry>,
    pub(super) publication_written: Option<BasisEntry>,
    pub(super) floor: Option<i64>,
}

#[cfg_attr(all(verus_keep_ghost, told_messages), verus_spec(out => ensures
    out.id == wire.id, out.owner == wire.owner, out.basis == wire.basis, out.valid_at == wire.valid_at,
    out.expires_at == wire.expires_at, out.publication == wire.publication,
    out.publication_written == wire.publication_written, out.floor == wire.floor,
))]
pub(super) fn scoped_hold(wire: ScopedHoldEntry) -> HoldFields {
    let ScopedHoldEntry {
        id, owner, basis, valid_at, expires_at, publication, publication_written, floor,
    } = wire;
    HoldFields {
        id, owner, basis, valid_at, expires_at, publication, publication_written, floor,
    }
}

/// A pin on the history.
pub(crate) struct PinFields {
    pub(crate) name: Option<String>,
    pub(crate) time: Option<i64>,
    pub(crate) expires: Option<i64>,
    pub(crate) after: Option<u64>,
    pub(crate) original_at: Option<u64>,
    pub(crate) cursor_started_at_micros: Option<i64>,
    pub(crate) pin_class: Option<i32>,
    pub(crate) settling_request: Option<Vec<u8>>,
    pub(crate) settles_on: Option<i32>,
    pub(crate) settling_fence: Option<i64>,
    pub(crate) account: Option<Vec<u8>>,
    pub(crate) account_quota: Option<u32>,
}

#[cfg_attr(all(verus_keep_ghost, told_messages), verus_spec(out => ensures
    out.name == wire.name, out.time == wire.time, out.expires == wire.expires, out.after == wire.after,
    out.original_at == wire.original_at, out.cursor_started_at_micros == wire.cursor_started_at_micros,
    out.pin_class == wire.pin_class, out.settling_request == wire.settling_request, out.settles_on == wire.settles_on,
    out.settling_fence == wire.settling_fence, out.account == wire.account, out.account_quota == wire.account_quota,
))]
pub(crate) fn pin(wire: HistoryPin) -> PinFields {
    let HistoryPin {
        name, time, expires, after, original_at, cursor_started_at_micros, pin_class, settling_request, settles_on,
        settling_fence, account, account_quota,
    } = wire;
    PinFields {
        name, time, expires, after, original_at, cursor_started_at_micros, pin_class, settling_request, settles_on,
        settling_fence, account, account_quota,
    }
}

/// The range that a constraint of a table counts, every field as it was stored.
pub(super) struct CountFields {
    pub(super) key: Option<String>,
    pub(super) schema: Option<String>,
    pub(super) table: Option<String>,
    pub(super) index: Option<String>,
    pub(super) ends: EndsTold,
    pub(super) n: Option<u64>,
}

#[cfg_attr(all(verus_keep_ghost, told_messages), verus_spec(out => ensures
    out.key == wire.key, out.schema == wire.table_schema, out.table == wire.table_name, out.index == wire.index, out.n == wire.n,
    (out.ends.lower is Some && out.ends.upper is Some && out.ends.valid_at is Some) ==
        range_known(bound_says(wire.lower) is Some, bound_says(wire.upper) is Some, time_says(wire.valid_at) is Some),
    out.ends.lower == bound_says(wire.lower), out.ends.upper == bound_says(wire.upper), out.ends.valid_at == time_says(wire.valid_at),
))]
pub(super) fn count(wire: CountRangeEntry) -> CountFields {
    let CountRangeEntry { key, table_schema, table_name, index, n, lower, upper, valid_at: time } = wire;
    CountFields {
        key, schema: table_schema, table: table_name, index, n,
        ends: EndsTold { lower: key_bound(lower), upper: key_bound(upper), valid_at: valid_at(time) },
    }
}

pub(super) struct CountRow {
    pub(super) key: String,
    pub(super) schema: String,
    pub(super) table: String,
    pub(super) index: String,
    pub(super) ends: Ends,
    pub(super) n: u64,
}

#[cfg_attr(all(verus_keep_ghost, told_messages), verus_spec(out => ensures
    out.key == Some(row.key), out.table_schema == Some(row.schema), out.table_name == Some(row.table), out.index == Some(row.index),
    out.n == Some(row.n),
    bound_says(out.lower) == Some(row.ends.lower), bound_says(out.upper) == Some(row.ends.upper), time_says(out.valid_at) == Some(row.ends.valid_at),
))]
pub(super) fn count_message(row: CountRow) -> CountRangeEntry {
    let CountRow { key, schema, table, index, ends, n } = row;
    let Ends { lower, upper, valid_at: time } = ends;
    CountRangeEntry {
        key: Some(key), table_schema: Some(schema), table_name: Some(table), index: Some(index), n: Some(n),
        lower: Some(key_bound_message(lower)), upper: Some(key_bound_message(upper)), valid_at: Some(valid_at_message(time)),
    }
}
