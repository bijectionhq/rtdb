//! Fields of one type that stand beside each other in a message, taken from it under their own names.
//!
//! Two positions, two flags or two database ids that are swapped pass every other check and destroy what nobody named. So
//! each function here takes the whole generated struct apart, without `..`, and builds the form in the same expression. A
//! field that the message gains does not compile until it is named here. `verification/verus/told` proves each form
//! against the declarations of these messages.
//! The byte views in the drop, restore and region loss contracts use the byte vectors declared under `told_messages`.

#![allow(unexpected_cfgs)]

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use vstd::prelude::*;

use bytes::Bytes;
use rtdb_submit::submit::Instant;
use rtdb_storage_encoding::needed::{present, Refused};
use rtdb_storage_encoding::reach::{limit_of, reach, Reach};
use crate::{
    peer::observation::v1::{RegionLoss, RestoreRequest},
    v1::tables::{
        changes_open, history_window::{End, Start}, index_def::{total::{Bound as BoundOfTotal, Limit}, Total}, instant_series_edit::{span, Span}, sealed_range, valid_time_bound::Bound,
        ChangesOpen, ChangesRestored, Empty, AtomicAdd, HistoryWindow, NamedCut,
        AdvanceRetentionFloorRequest, ReadFootprint, Retract, SealedRange, ValidTimeBound,
        read_footprint::Dependency, projection::Columns, Filter, Predicate, Selection, Table, ValidSelect,
    },
};

/// The two ends of a stretch of time. An end that was left out is `None`, and one without a limit says so.
#[derive(Clone, Copy)]
pub struct Ends<T> {
    pub from: Option<Reach<T>>,
    pub to: Option<Reach<T>>,
}

/// The rows that a guard, a feed or a footprint names. A family names every place under it.
#[derive(Clone, Copy)]
pub struct SelectorForm<'a> {
    pub partition_in: &'a Vec<Bytes>,
    pub partition_prefixes: &'a Vec<Bytes>,
}

/// The same as its writer has it.
pub struct SelectorRow {
    pub partition_in: Vec<Bytes>,
    pub partition_prefixes: Vec<Bytes>,
}

#[derive(Clone, Copy)]
pub struct FootprintForm<'a> {
    pub rows: SelectorForm<'a>,
    /// The text ranking gave up the exact statistics. The reader refuses an answer that does not say it.
    pub statistics_limited: Option<bool>,
    pub may_be_sampled: Option<bool>,
    pub count_digest: &'a Option<Bytes>,
    pub aggregate_digest: &'a Option<Bytes>,
}

/// The same as its writer has it.
pub struct FootprintRow {
    pub rows: SelectorRow,
    pub statistics_limited: bool,
    pub may_be_sampled: bool,
    pub count_digest: Option<Bytes>,
    pub aggregate_digest: Option<Bytes>,
}

#[derive(Clone, Copy)]
pub struct RestoreForm<'a> {
    pub to: Option<&'a NamedCut>,
    pub fence_cut: Option<&'a NamedCut>,
    pub retry_key: &'a [u8],
    pub suspension_retry_key: &'a [u8],
}

#[derive(Clone, Copy)]
pub struct FeedForm {
    pub after: u64,
    pub until: Option<Reach<u64>>,
}

#[derive(Clone, Copy)]
pub struct SealedForm {
    pub after: u64,
    pub until: Option<Reach<u64>>,
    pub writer_epoch: Option<u64>,
}

#[derive(Clone, Copy)]
pub struct FloorForm {
    pub floor: Option<u64>,
}

/// The samples that a series loses, from `from` on and until `to`.
#[derive(Clone, Copy)]
pub struct SpanForm {
    pub from: Option<i64>,
    pub to: Option<Reach<i64>>,
}

/// What a total says about its limits, each part as it was sent.
#[derive(Clone, Copy)]
pub struct TotalForm<'a> {
    pub keeps_erased: Option<bool>,
    pub overflow: Option<i32>,
    pub on_expire: Option<i32>,
    /// `Everything` lets every spend through.
    pub bound: Option<Reach<&'a BoundOfTotal>>,
}

#[derive(Clone, Copy)]
pub struct DeltaForm {
    pub delta: Option<i64>,
    pub min: Option<i64>,
    pub max: Option<i64>,
}

/// A lost region: the Cell that is fenced, and the one that takes its place.
#[derive(Clone, Copy)]
pub struct RegionLossForm<'a> {
    pub operation: &'a [u8],
    pub source_cell: &'a str,
    pub replacement_cell: &'a str,
    pub partner_region: &'a str,
    pub manifest_digest: &'a [u8],
    pub expected_writer_generation: u64,
}

/// A restore that a feed crosses: back to the version `cap`, by the commit at `at`. `cap_time` is the time of `cap`, where it
/// can still be read.
#[derive(Clone, Copy)]
pub struct RestoredForm {
    pub cap: u64,
    pub at: u64,
    pub cap_time: Option<i64>,
}

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
verus! {

/// A missing position cannot be recovered from the optional time of the cap.
// lean-link: restore_marker = RTDB.Read.RestoreMarker.decode
pub open spec fn restored_spec(cap: Option<u64>, at: Option<u64>, time: Option<i64>) -> Option<(u64, u64, Option<i64>)> {
    match cap {
        None => None,
        Some(version) => match at {
            None => None,
            Some(position) => Some((version, position, time)),
        },
    }
}

/// What a bound of the valid time says.
pub open spec fn bound_says(bound: Option<ValidTimeBound>) -> Option<Reach<Instant>> {
    match bound {
        Some(ValidTimeBound { bound: Some(Bound::Unbounded(_)) }) => Some(Reach::Everything),
        Some(ValidTimeBound { bound: Some(Bound::AtMicros(at)) }) => Some(Reach::To(Instant::At(at))),
        Some(ValidTimeBound { bound: Some(Bound::CommitTimePlusMicros(plus_micros)) }) =>
            Some(Reach::To(Instant::CommitTime { plus_micros })),
        _ => None,
    }
}

/// The two ends that a window says.
pub open spec fn window_says(window: HistoryWindow) -> Ends<i64> {
    Ends {
        from: match window.start {
            Some(Start::FromAny(_)) => Some(Reach::Everything),
            Some(Start::NotBefore(at)) => Some(Reach::To(at)),
            None => None,
        },
        to: match window.end {
            Some(End::ToAny(_)) => Some(Reach::Everything),
            Some(End::Before(at)) => Some(Reach::To(at)),
            None => None,
        },
    }
}

}

/// The cut that a restore goes back to and the cut of the fence of its suspension.
#[cfg_attr(all(verus_keep_ghost, told_messages), verus_spec(out => ensures
    out.to is None <==> wire.to is None, out.to matches Some(cut) ==> wire.to == Some(*cut),
    out.fence_cut is None <==> wire.fence_cut is None, out.fence_cut matches Some(cut) ==> wire.fence_cut == Some(*cut),
    out.retry_key@ == wire.retry_key@, out.suspension_retry_key@ == wire.suspension_retry_key@,
))]
pub fn restore(wire: &RestoreRequest) -> RestoreForm<'_> {
    let RestoreRequest {
        scope: _, retry_key, to, suspension_retry_key, fence_cut, mode: _,
    } = wire;
    RestoreForm { to: to.as_ref(), fence_cut: fence_cut.as_ref(), retry_key, suspension_retry_key }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures out == window_says(*wire)))]
pub fn window(wire: &HistoryWindow) -> Ends<i64> {
    let HistoryWindow { start, end } = wire;
    Ends {
        from: match start {
            Some(Start::FromAny(_)) => Some(Reach::Everything),
            Some(Start::NotBefore(at)) => Some(Reach::To(*at)),
            None => None,
        },
        to: match end {
            Some(End::ToAny(_)) => Some(Reach::Everything),
            Some(End::Before(at)) => Some(Reach::To(*at)),
            None => None,
        },
    }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
    rtdb_storage_encoding::reach::says(window_says(out).from, not_before), rtdb_storage_encoding::reach::says(window_says(out).to, before),
))]
pub fn window_message(not_before: Option<i64>, before: Option<i64>) -> HistoryWindow {
    HistoryWindow {
        start: Some(match reach(not_before) { Reach::Everything => Start::FromAny(Empty {}), Reach::To(at) => Start::NotBefore(at) }),
        end: Some(match reach(before) { Reach::Everything => End::ToAny(Empty {}), Reach::To(at) => End::Before(at) }),
    }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
impl HistoryWindow {
    /// The window from `not_before` on and until `before`. An end without a limit is said to have none.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
        rtdb_storage_encoding::reach::says(window_says(out).from, not_before),
        rtdb_storage_encoding::reach::says(window_says(out).to, before),
    ))]
    pub fn between(not_before: Option<i64>, before: Option<i64>) -> Self { window_message(not_before, before) }

    /// The window of a write that may land at any time.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
        window_says(out).from == Some(Reach::Everything),
        window_says(out).to == Some(Reach::Everything),
    ))]
    pub fn open() -> Self { Self::between(None, None) }

    /// The two limits of `window`. A window that was left out is refused, and so is one that leaves out an end.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
        match window {
            None => out matches Err(e) && e.field == "within",
            Some(wire) => {
                let ends = window_says(*wire);
                if ends.from is None {
                    out matches Err(e) && e.field == "within.start"
                } else if ends.to is None {
                    out matches Err(e) && e.field == "within.end"
                } else {
                    out matches Ok(pair)
                        && rtdb_storage_encoding::reach::says(ends.from, pair.0)
                        && rtdb_storage_encoding::reach::says(ends.to, pair.1)
                }
            },
        },
    ))]
    pub fn limits(window: Option<&Self>) -> Result<(Option<i64>, Option<i64>), Refused> {
        let window = present("within", window)?;
        let Ends { from, to } = self::window(window);
        Ok((limit_of("within.start", from)?, limit_of("within.end", to)?))
    }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures out == bound_says(wire)))]
fn bound(wire: Option<ValidTimeBound>) -> Option<Reach<Instant>> {
    let Some(ValidTimeBound { bound }) = wire else { return None };
    match bound {
        Some(Bound::Unbounded(_)) => Some(Reach::Everything),
        Some(Bound::AtMicros(at)) => Some(Reach::To(Instant::At(at))),
        Some(Bound::CommitTimePlusMicros(plus_micros)) => Some(Reach::To(Instant::CommitTime { plus_micros })),
        None => None,
    }
}

/// The stretch of a row's history that a removal takes.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures out.from == bound_says(wire.from), out.to == bound_says(wire.to)))]
pub fn retract(wire: &Retract) -> Ends<Instant> {
    let Retract { row: _, from, to, scope_keys: _ } = wire;
    Ends { from: bound(*from), to: bound(*to) }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures rtdb_storage_encoding::reach::says(bound_says(Some(out)), limit)))]
pub fn bound_message(limit: Option<Instant>) -> ValidTimeBound {
    ValidTimeBound {
        bound: Some(match reach(limit) {
            Reach::Everything => Bound::Unbounded(Empty {}),
            Reach::To(Instant::At(at)) => Bound::AtMicros(at),
            Reach::To(Instant::CommitTime { plus_micros }) => Bound::CommitTimePlusMicros(plus_micros),
        }),
    }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
    out.after == wire.after,
    out.until == (match wire.until {
        Some(changes_open::Until::Live(_)) => Some(Reach::Everything),
        Some(changes_open::Until::Through(version)) => Some(Reach::To(version)),
        Some(changes_open::Until::Sealed(_)) | None => None,
    }),
))]
pub fn feed(wire: &ChangesOpen) -> FeedForm {
    let ChangesOpen {
        database_id: _, after, limit_groups: _, require_seal_evidence: _, database: _, event_pages: _, owner_scope: _, until,
    } = wire;
    FeedForm {
        after: *after,
        until: match until {
            Some(changes_open::Until::Live(_)) => Some(Reach::Everything),
            Some(changes_open::Until::Through(version)) => Some(Reach::To(*version)),
            Some(changes_open::Until::Sealed(_)) | None => None,
        },
    }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
    out.after == open.after, out.writer_epoch == range.writer_epoch,
    out.until == (match range.until {
        Some(sealed_range::Until::Terminal(_)) => Some(Reach::Everything),
        Some(sealed_range::Until::Through(version)) => Some(Reach::To(version)),
        None => None,
    }),
))]
pub fn sealed_changes(open: &ChangesOpen, range: &SealedRange) -> SealedForm {
    let ChangesOpen {
        database_id: _, after, limit_groups: _, require_seal_evidence: _, database: _, event_pages: _, owner_scope: _, until: _,
    } = open;
    let SealedRange { until, interests: _, writer_epoch, expected_registry_digest: _ } = range;
    SealedForm {
        after: *after,
        until: match until {
            Some(sealed_range::Until::Terminal(_)) => Some(Reach::Everything),
            Some(sealed_range::Until::Through(version)) => Some(Reach::To(*version)),
            None => None,
        },
        writer_epoch: *writer_epoch,
    }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures out.floor == wire.floor))]
pub fn floor(wire: &AdvanceRetentionFloorRequest) -> FloorForm {
    let AdvanceRetentionFloorRequest { database_id: _, database: _, floor } = wire;
    FloorForm { floor: *floor }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
    out.from == wire.from_micros,
    out.to == (match wire.end {
        Some(span::End::Unbounded(_)) => Some(Reach::Everything),
        Some(span::End::ToMicros(to)) => Some(Reach::To(to)),
        None => None,
    }),
))]
pub fn series_span(wire: &Span) -> SpanForm {
    let Span { from_micros, end } = wire;
    SpanForm {
        from: *from_micros,
        to: match end {
            Some(span::End::Unbounded(_)) => Some(Reach::Everything),
            Some(span::End::ToMicros(to)) => Some(Reach::To(*to)),
            None => None,
        },
    }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
    out.from_micros == Some(from),
    to matches Some(to) ==> out.end == Some(span::End::ToMicros(to)),
    to is None ==> (out.end matches Some(span::End::Unbounded(_))),
))]
pub fn span_message(from: i64, to: Option<i64>) -> Span {
    Span {
        from_micros: Some(from),
        end: Some(match reach(to) { Reach::Everything => span::End::Unbounded(Empty {}), Reach::To(to) => span::End::ToMicros(to) }),
    }
}

/// The limits of a total. A bound that was lost is told apart from a total without one.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
    out.keeps_erased == wire.keeps_erased, out.overflow == wire.overflow, out.on_expire == wire.on_expire,
    out.bound is None <==> wire.limit is None,
    (out.bound matches Some(Reach::Everything)) <==> (wire.limit matches Some(Limit::Unbounded(_))),
    out.bound matches Some(Reach::To(bound)) ==> wire.limit == Some(Limit::Bound(*bound)),
))]
pub fn total(wire: &Total) -> TotalForm<'_> {
    let Total { group_by: _, sums: _, keeps_erased, overflow, on_expire, limit } = wire;
    TotalForm {
        keeps_erased: *keeps_erased, overflow: *overflow, on_expire: *on_expire,
        bound: match limit {
            Some(Limit::Unbounded(_)) => Some(Reach::Everything),
            Some(Limit::Bound(bound)) => Some(Reach::To(bound)),
            None => None,
        },
    }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
    out.delta == wire.delta, out.min == wire.min, out.max == wire.max,
))]
pub fn delta(wire: &AtomicAdd) -> DeltaForm {
    let AtomicAdd { table: _, primary_key: _, column: _, delta, min, max } = wire;
    DeltaForm { delta: *delta, min: *min, max: *max }
}

#[cfg_attr(all(verus_keep_ghost, told_messages), verus_spec(out => ensures
    out.operation@ == wire.operation_id@, out.source_cell@ == wire.source_cell@,
    out.replacement_cell@ == wire.replacement_cell@, out.partner_region@ == wire.partner_region@,
    out.manifest_digest@ == wire.manifest_digest@, out.expected_writer_generation == wire.expected_writer_generation,
))]
pub fn region_loss(wire: &RegionLoss) -> RegionLossForm<'_> {
    let RegionLoss {
        operation_id, source_cell, replacement_cell, partner_region, manifest_digest, expected_writer_generation,
    } = wire;
    RegionLossForm {
        operation: operation_id, source_cell: source_cell.as_str(), replacement_cell: replacement_cell.as_str(),
        partner_region: partner_region.as_str(), manifest_digest, expected_writer_generation: *expected_writer_generation,
    }
}

/// The restore that a marker names. A marker without its cap or its own position names none.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
    (match out { Some(m) => Some((m.cap, m.at, m.cap_time)), None => None })
        == restored_spec(wire.cap, wire.at, wire.cap_time_micros),
    out is None <==> wire.cap is None || wire.at is None,
    out matches Some(mark) ==> wire.cap == Some(mark.cap) && wire.at == Some(mark.at) && mark.cap_time == wire.cap_time_micros,
))]
pub fn restored(wire: &ChangesRestored) -> Option<RestoredForm> {
    let ChangesRestored { cap, at, cap_time_micros } = wire;
    match (cap, at) {
        (Some(cap), Some(at)) => Some(RestoredForm { cap: *cap, at: *at, cap_time: *cap_time_micros }),
        _ => None,
    }
}

/// Every marker that names its restore is made here.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
    restored_spec(out.cap, out.at, out.cap_time_micros) == Some((mark.cap, mark.at, mark.cap_time)),
    out.cap == Some(mark.cap), out.at == Some(mark.at), out.cap_time_micros == mark.cap_time,
))]
pub fn restored_message(mark: RestoredForm) -> ChangesRestored {
    let RestoredForm { cap, at, cap_time } = mark;
    ChangesRestored { cap: Some(cap), at: Some(at), cap_time_micros: cap_time }
}

/// The rows that a guard watches.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures *out.partition_in == wire.partition_in, *out.partition_prefixes == wire.partition_prefixes))]
pub fn guarded(wire: &Predicate) -> SelectorForm<'_> {
    let Predicate { table: _, partition_in, partition_prefixes, valid: _, filter: _ } = wire;
    SelectorForm { partition_in, partition_prefixes }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
    out.table == Some(table), out.partition_in == rows.partition_in, out.partition_prefixes == rows.partition_prefixes, out.valid == Some(valid), out.filter == filter,
))]
pub fn guarded_message(table: Table, rows: SelectorRow, valid: ValidSelect, filter: Option<Filter>) -> Predicate {
    let SelectorRow { partition_in, partition_prefixes } = rows;
    Predicate { table: Some(table), partition_in, partition_prefixes, valid: Some(valid), filter }
}

/// The rows that a feed delivers.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures *out.partition_in == wire.partition_in, *out.partition_prefixes == wire.partition_prefixes))]
pub fn selected(wire: &Selection) -> SelectorForm<'_> {
    let Selection { table: _, partition_in, partition_prefixes, filter: _, ids_only: _, columns: _ } = wire;
    SelectorForm { partition_in, partition_prefixes }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
    out.table == Some(table), out.partition_in == rows.partition_in, out.partition_prefixes == rows.partition_prefixes, out.filter == filter,
    out.ids_only == ids_only, out.columns == columns,
))]
pub fn selected_message(
    table: Table, rows: SelectorRow, filter: Option<Filter>, ids_only: bool, columns: Option<Columns>,
) -> Selection {
    let SelectorRow { partition_in, partition_prefixes } = rows;
    Selection { table: Some(table), partition_in, partition_prefixes, filter, ids_only, columns }
}

/// What an answer read, for the guard that a client makes of it.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
    *out.rows.partition_in == wire.partition_in, *out.rows.partition_prefixes == wire.partition_prefixes,
    out.statistics_limited == wire.text_statistics_partition_limit, out.may_be_sampled == wire.text_scores_may_be_sampled,
    *out.count_digest == wire.count_contributor_digest, *out.aggregate_digest == wire.aggregate_contributor_digest,
))]
pub fn footprint(wire: &ReadFootprint) -> FootprintForm<'_> {
    let ReadFootprint {
        table: _, partition_in, partition_prefixes, text_statistics_partition_limit, count_contributor_digest, aggregate_contributor_digest,
        text_scores_may_be_sampled, dependency: _,
    } = wire;
    FootprintForm {
        rows: SelectorForm { partition_in, partition_prefixes }, statistics_limited: *text_statistics_partition_limit,
        may_be_sampled: *text_scores_may_be_sampled, count_digest: count_contributor_digest, aggregate_digest: aggregate_contributor_digest,
    }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
    out.table == Some(table), out.partition_in == row.rows.partition_in, out.partition_prefixes == row.rows.partition_prefixes,
    out.text_statistics_partition_limit == Some(row.statistics_limited), out.text_scores_may_be_sampled == Some(row.may_be_sampled),
    out.count_contributor_digest == row.count_digest, out.aggregate_contributor_digest == row.aggregate_digest,
    out.dependency == Some(dependency),
))]
pub fn footprint_message(table: Table, row: FootprintRow, dependency: Dependency) -> ReadFootprint {
    let FootprintRow { rows: SelectorRow { partition_in, partition_prefixes }, statistics_limited, may_be_sampled, count_digest, aggregate_digest } = row;
    ReadFootprint {
        table: Some(table), partition_in, partition_prefixes, text_statistics_partition_limit: Some(statistics_limited),
        count_contributor_digest: count_digest, aggregate_contributor_digest: aggregate_digest,
        text_scores_may_be_sampled: Some(may_be_sampled), dependency: Some(dependency),
    }
}
