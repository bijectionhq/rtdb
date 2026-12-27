//! Fields of one type that stand beside each other in a message, taken from it under their own names.
//!
//! Two positions, two flags or two database ids that are swapped pass every other check and destroy what nobody named. So
//! each function here takes the whole generated struct apart, without `..`, and builds the form in the same expression. A
//! field that the message gains does not compile until it is named here. `verification/verus/told` proves each form
//! against the declarations of these messages.

#![allow(unexpected_cfgs)]

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use vstd::prelude::*;

use bytes::Bytes;
use rtdb_typed::{fence::issued::IssuedForm, submit::Instant};
use rtdb_wire::{
    admission::v1::{hold_decision::{ParentEnd, Decision, TargetOnly, NoneStands, Released}, HoldDecision},
    told::{holds::{RulingForm, StatementForm}, reach::{reach, Reach}},
};

use crate::{
    cell::v1::{
        fork_filter_entry::Ids, fork_request::{BoundTo, Inherits}, id_range, seal_terminal_request::Cause, ForkFilter, ForkFilterEntry, ForkRequest, IdRange,
        LossNamed, RegionLoss, RestoreRequest, SealTerminalRequest},
    data::v1::{
        changes_open, erase_units::Spared, history_window::{End, Start}, index_def::{total::{Bound as BoundOfTotal, Limit}, Total}, instant_series_edit::{span, Span}, seal_fence_range::Upper, sealed_changes_request, valid_time_bound::Bound,
        BoundedAdd, ChangesOpen, ChangesRestored, Cut, Empty, EraseUnits, FenceId, FieldDelta, HistoryWindow, Hold, Lineage, NamedCut, PinFeedRequest,
        RaiseFloorRequest, ReadFootprint, Retract, SealFenceRange, SealedChangesRequest, UnitBindingRef, ValidTimeBound,
        read_footprint::Dependency, scoped_unique::Holder, ChangeColumns, Filter, Predicate, Selection, Table, ValidSelect,
    },
    operator::v1::RegionRecoveryImportRequest,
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
    pub places: &'a Vec<Bytes>,
    pub families: &'a Vec<Bytes>,
}

/// The same as its writer has it.
pub struct SelectorRow {
    pub places: Vec<Bytes>,
    pub families: Vec<Bytes>,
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

/// A row that holds a unique name, as the sender of a scoped decision read it.
#[derive(Clone, Copy)]
pub struct HolderForm<'a> {
    pub id: &'a Bytes,
    pub database: &'a Bytes,
    pub position: u64,
    pub valid_from: i64,
    pub valid_to: Option<i64>,
    pub custody: &'a Bytes,
}

/// The same as its writer has it.
pub struct HolderRow {
    pub id: Bytes,
    pub database: Bytes,
    pub position: u64,
    pub valid_from: i64,
    pub valid_to: Option<i64>,
    pub custody: Bytes,
}

#[derive(Clone, Copy)]
pub struct RestoreForm<'a> {
    pub to: Option<&'a NamedCut>,
    pub fence_cut: Option<&'a NamedCut>,
    pub retry_key: &'a [u8],
    pub suspension_retry_key: &'a [u8],
}

#[derive(Clone, Copy)]
pub struct ForkForm<'a> {
    pub child: &'a [u8],
    /// The database of the parent's cut.
    pub parent: Option<&'a [u8]>,
    /// The rows that the child inherits.
    pub inherits: Option<Reach<&'a ForkFilter>>,
    /// The digest of the audience, and `Everything` for the parent's own.
    pub audience: Option<Reach<&'a [u8]>>,
}

/// The ids that an entry of a fork's filter selects.
#[derive(Clone, Copy)]
pub struct IdsForm<'a> {
    pub start: Option<&'a [u8]>,
    pub end: Option<Reach<&'a [u8]>>,
}

#[derive(Clone, Copy)]
pub struct SealForm<'a> {
    pub database: &'a [u8],
    /// The successor that the order names, if it names one and no split.
    pub successor: Option<&'a [u8]>,
}

#[derive(Clone, Copy)]
pub struct FeedForm {
    pub after: u64,
    pub until: Option<Reach<u64>>,
    pub pin_id: Option<u64>,
    pub cursor_pin_id: Option<u64>,
}

#[derive(Clone, Copy)]
pub struct SealedForm {
    pub after: u64,
    pub until: Option<Reach<u64>>,
    pub pin_id: Option<u64>,
    pub writer_epoch: Option<u64>,
}

#[derive(Clone, Copy)]
pub struct PinForm {
    pub pin_id: Option<u64>,
    pub after: Option<u64>,
}

#[derive(Clone, Copy)]
pub struct FloorForm {
    pub writer_epoch: Option<u64>,
    pub floor: Option<u64>,
}

#[derive(Clone, Copy)]
pub struct FenceForm<'a> {
    pub namespace: &'a [u8],
    pub key: &'a [u8],
}

#[derive(Clone, Copy)]
pub struct RangeForm<'a> {
    pub from: &'a [u8],
    pub to: Option<Reach<&'a [u8]>>,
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
pub struct BindingFlags {
    pub must_exist: Option<bool>,
    pub attach_only: Option<bool>,
}

/// What an add moves and the bounds that it keeps to.
#[derive(Clone, Copy)]
pub struct AddForm {
    pub delta: Option<i64>,
    pub min: Option<i64>,
    pub max: Option<i64>,
}

#[derive(Clone, Copy)]
pub struct DeltaForm {
    pub delta: Option<i64>,
    pub min_bound: Option<i64>,
    pub max_bound: Option<i64>,
}

/// A lost database and the one that goes on from it.
#[derive(Clone, Copy)]
pub struct LossForm<'a> {
    pub cell: &'a str,
    pub lost: &'a [u8],
    pub successor: &'a [u8],
    pub end_version: Option<u64>,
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

/// The lost database of an import, and the database that its certified history goes into.
#[derive(Clone, Copy)]
pub struct ImportForm<'a> {
    pub source: &'a [u8],
    pub replacement: &'a [u8],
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

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
    out.store_epoch == wire.store_epoch, out.generation == wire.generation, out.lineage@ == wire.lineage@,
))]
pub fn issuer(wire: &Lineage) -> IssuedForm<'_> {
    let Lineage { generation, lineage, store_epoch } = wire;
    IssuedForm { store_epoch: *store_epoch, generation: *generation, lineage }
}

/// The decision over a drop. The dropped database and the one that the owner lists are never each other.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
    out.dropped@ == wire.dropped_database_id@, out.listed@ == wire.listed_database_id@,
    match wire.hidden_restore_id { Some(id) => out.restore matches Some(restore) && restore@ == id@, None => out.restore is None },
    out.ruling is None <==> wire.decision is None,
    wire.decision matches Some(Decision::NoneStands(none)) ==> (out.ruling matches Some(RulingForm::NoneStands {
        database, position, fence_version,
    }) && database@ == none.database_id@ && position == none.position && fence_version == none.fence_version),
    wire.decision matches Some(Decision::Released(released)) ==> (out.ruling matches Some(RulingForm::Released {
        statement, fence_version,
    }) && statement@ == released.statement_digest@ && fence_version == released.fence_version),
    wire.decision matches Some(Decision::TargetOnly(_)) ==> (out.ruling matches Some(RulingForm::TargetOnly)),
    wire.decision matches Some(Decision::ParentEnd(retired)) ==> (out.ruling matches Some(RulingForm::ParentEnd {
        database, position,
    }) && database@ == retired.database_id@ && position == retired.position),
))]
pub fn statement(wire: &HoldDecision) -> StatementForm<'_> {
    let HoldDecision { dropped_database_id, listed_database_id, hidden_restore_id, decision } = wire;
    StatementForm {
        dropped: dropped_database_id,
        listed: listed_database_id,
        restore: match hidden_restore_id { Some(id) => Some(id.as_slice()), None => None },
        ruling: match decision {
            Some(Decision::NoneStands(NoneStands { database_id, position, fence_version })) => Some(RulingForm::NoneStands {
                database: database_id, position: *position, fence_version: *fence_version,
            }),
            Some(Decision::Released(Released { statement_digest, fence_version })) => Some(RulingForm::Released {
                statement: statement_digest, fence_version: *fence_version,
            }),
            Some(Decision::TargetOnly(TargetOnly {})) => Some(RulingForm::TargetOnly),
            Some(Decision::ParentEnd(ParentEnd { database_id, position })) => Some(RulingForm::ParentEnd {
                database: database_id, position: *position,
            }),
            None => None,
        },
    }
}

/// The cut that a restore goes back to and the cut of the fence that it was decided behind.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
    out.to is None <==> wire.to is None, out.to matches Some(cut) ==> wire.to == Some(*cut),
    out.fence_cut is None <==> wire.fence_cut is None, out.fence_cut matches Some(cut) ==> wire.fence_cut == Some(*cut),
    out.retry_key@ == wire.retry_key@, out.suspension_retry_key@ == wire.suspension_retry_key@,
))]
pub fn restore(wire: &RestoreRequest) -> RestoreForm<'_> {
    let RestoreRequest {
        scope: _, retry_key, to, keep_undone: _, custody_edep: _, suspension_retry_key, fence_cut, holds: _, mode: _,
    } = wire;
    RestoreForm { to: to.as_ref(), fence_cut: fence_cut.as_ref(), retry_key, suspension_retry_key }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
    out.child@ == wire.child_database_id@,
    out.parent is None <==> wire.parent_cut is None,
    out.parent matches Some(parent) ==> (wire.parent_cut matches Some(cut) && parent@ == cut.database_id@),
    out.inherits is None <==> wire.inherits is None,
    (out.inherits matches Some(Reach::Everything)) <==> (wire.inherits matches Some(Inherits::EveryRow(_))),
    out.inherits matches Some(Reach::To(filter)) ==> wire.inherits == Some(Inherits::Filter(*filter)),
    out.audience is None <==> wire.bound_to is None,
    (out.audience matches Some(Reach::Everything)) <==> (wire.bound_to matches Some(BoundTo::ParentsAudience(_))),
    out.audience matches Some(Reach::To(digest)) ==> (wire.bound_to matches Some(BoundTo::Audience(told)) && digest@ == told@),
))]
pub fn fork(wire: &ForkRequest) -> ForkForm<'_> {
    let ForkRequest {
        retry_key: _, mode: _, parent_cut, parent_seal: _, child_database_id, feed_key: _, inherits, custody_edep: _,
        statement: _, bound_to, purpose: _,
    } = wire;
    ForkForm {
        child: child_database_id,
        parent: match parent_cut {
            Some(Cut { database_id, position: _, time_micros: _ }) => Some(database_id),
            None => None,
        },
        inherits: match inherits {
            Some(Inherits::EveryRow(_)) => Some(Reach::Everything),
            Some(Inherits::Filter(filter)) => Some(Reach::To(filter)),
            None => None,
        },
        audience: match bound_to {
            Some(BoundTo::ParentsAudience(_)) => Some(Reach::Everything),
            Some(BoundTo::Audience(digest)) => Some(Reach::To(digest)),
            None => None,
        },
    }
}

/// The range of ids that an entry selects, or every id.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
    out is None <==> wire.ids is None,
    (out matches Some(Reach::Everything)) <==> (wire.ids matches Some(Ids::EveryId(_))),
    out matches Some(Reach::To(range)) ==> wire.ids == Some(Ids::Range(*range)),
))]
pub fn entry_ids(wire: &ForkFilterEntry) -> Option<Reach<&IdRange>> {
    let ForkFilterEntry { table: _, selector: _, ids } = wire;
    match ids {
        Some(Ids::EveryId(_)) => Some(Reach::Everything),
        Some(Ids::Range(range)) => Some(Reach::To(range)),
        None => None,
    }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
    out.start is None <==> wire.start is None,
    out.start matches Some(start) ==> (wire.start matches Some(told) && start@ == told@),
    out.end is None <==> wire.end is None,
    (out.end matches Some(Reach::Everything)) <==> (wire.end matches Some(id_range::End::Unbounded(_))),
    out.end matches Some(Reach::To(end)) ==> (wire.end matches Some(id_range::End::Before(told)) && end@ == told@),
))]
pub fn id_range(wire: &IdRange) -> IdsForm<'_> {
    let IdRange { start, end } = wire;
    IdsForm {
        start: match start { Some(start) => Some(start), None => None },
        end: match end {
            Some(id_range::End::Unbounded(_)) => Some(Reach::Everything),
            Some(id_range::End::Before(end)) => Some(Reach::To(end)),
            None => None,
        },
    }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
    out.database@ == wire.database_id@,
    out.successor is Some <==> (wire.cause matches Some(Cause::SuccessorDatabaseId(_))),
    out.successor matches Some(successor) ==>
        (wire.cause matches Some(Cause::SuccessorDatabaseId(told)) && successor@ == told@),
))]
pub fn terminal_seal(wire: &SealTerminalRequest) -> SealForm<'_> {
    let SealTerminalRequest {
        database_id, expected_head: _, capture_digest: _, retry_key: _, mode: _, retain_for: _, cause,
    } = wire;
    SealForm {
        database: database_id,
        successor: match cause {
            Some(Cause::SuccessorDatabaseId(successor)) => Some(successor),
            Some(Cause::Split(_)) | None => None,
        },
    }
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
    rtdb_wire::told::reach::says(window_says(out).from, not_before), rtdb_wire::told::reach::says(window_says(out).to, before),
))]
pub fn window_message(not_before: Option<i64>, before: Option<i64>) -> HistoryWindow {
    HistoryWindow {
        start: Some(match reach(not_before) { Reach::Everything => Start::FromAny(Empty {}), Reach::To(at) => Start::NotBefore(at) }),
        end: Some(match reach(before) { Reach::Everything => End::ToAny(Empty {}), Reach::To(at) => End::Before(at) }),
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
    let Retract { row: _, from, to, units: _ } = wire;
    Ends { from: bound(*from), to: bound(*to) }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures rtdb_wire::told::reach::says(bound_says(Some(out)), limit)))]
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
    out.after == wire.after, out.pin_id == wire.pin_id, out.cursor_pin_id == wire.cursor_pin_id,
    out.until == (match wire.until {
        Some(changes_open::Until::Live(_)) => Some(Reach::Everything),
        Some(changes_open::Until::Through(version)) => Some(Reach::To(version)),
        None => None,
    }),
))]
pub fn feed(wire: &ChangesOpen) -> FeedForm {
    let ChangesOpen {
        database_id: _, after, limit_groups: _, require_seal_evidence: _, database: _, event_pages: _, cursor_pin_id,
        cursor_account: _, owner_scope: _, pin_id, holds_nothing: _, until,
    } = wire;
    FeedForm {
        after: *after,
        until: match until {
            Some(changes_open::Until::Live(_)) => Some(Reach::Everything),
            Some(changes_open::Until::Through(version)) => Some(Reach::To(*version)),
            None => None,
        },
        pin_id: *pin_id,
        cursor_pin_id: *cursor_pin_id,
    }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
    out.after == wire.after, out.pin_id == wire.pin_id, out.writer_epoch == wire.writer_epoch,
    out.until == (match wire.until {
        Some(sealed_changes_request::Until::Terminal(_)) => Some(Reach::Everything),
        Some(sealed_changes_request::Until::Through(version)) => Some(Reach::To(version)),
        None => None,
    }),
))]
pub fn sealed_changes(wire: &SealedChangesRequest) -> SealedForm {
    let SealedChangesRequest {
        database_id: _, after, limit_groups: _, interests: _, writer_epoch, expected_registry_digest: _, owner_scope: _, pin_id,
        until,
    } = wire;
    SealedForm {
        after: *after,
        until: match until {
            Some(sealed_changes_request::Until::Terminal(_)) => Some(Reach::Everything),
            Some(sealed_changes_request::Until::Through(version)) => Some(Reach::To(*version)),
            None => None,
        },
        pin_id: *pin_id,
        writer_epoch: *writer_epoch,
    }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures out.pin_id == wire.pin_id, out.after == wire.after))]
pub fn pin(wire: &PinFeedRequest) -> PinForm {
    let PinFeedRequest {
        database_id: _, pin_id, after, until_micros: _, database: _, pin_class: _, settlement: _, account: _,
    } = wire;
    PinForm { pin_id: *pin_id, after: *after }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures out.writer_epoch == wire.writer_epoch, out.floor == wire.floor))]
pub fn floor(wire: &RaiseFloorRequest) -> FloorForm {
    let RaiseFloorRequest { database_id: _, database: _, writer_epoch, floor } = wire;
    FloorForm { writer_epoch: *writer_epoch, floor: *floor }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures out.namespace@ == wire.namespace@, out.key@ == wire.key@))]
pub fn fence(wire: &FenceId) -> FenceForm<'_> {
    let FenceId { namespace, key } = wire;
    FenceForm { namespace, key }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
    out.from@ == wire.from@,
    out.to is None <==> wire.upper is None,
    (out.to matches Some(Reach::Everything)) <==> (wire.upper matches Some(Upper::IdEnd(_))),
    out.to matches Some(Reach::To(to)) ==> (wire.upper matches Some(Upper::To(told)) && to@ == told@),
))]
pub fn fence_range(wire: &SealFenceRange) -> RangeForm<'_> {
    let SealFenceRange { from, issued_under: _, upper } = wire;
    RangeForm {
        from,
        to: match upper {
            Some(Upper::To(to)) => Some(Reach::To(to)),
            Some(Upper::IdEnd(_)) => Some(Reach::Everything),
            None => None,
        },
    }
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

/// The hold that an erase spares. An erase without one takes everything, and says so.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
    out is None <==> wire.spared is None,
    (out matches Some(Reach::Everything)) <==> (wire.spared matches Some(Spared::NoHold(_))),
    out matches Some(Reach::To(hold)) ==> wire.spared == Some(Spared::Hold(*hold)),
))]
pub fn erase_hold(wire: &EraseUnits) -> Option<Reach<&Hold>> {
    let EraseUnits { units: _, permit_digest: _, generation_units: _, requested_micros: _, spared, listed: _ } = wire;
    match spared {
        Some(Spared::NoHold(_)) => Some(Reach::Everything),
        Some(Spared::Hold(hold)) => Some(Reach::To(hold)),
        None => None,
    }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures out.must_exist == wire.must_exist, out.attach_only == wire.attach_only))]
pub fn binding_flags(wire: &UnitBindingRef) -> BindingFlags {
    let UnitBindingRef { place: _, subject: _, proposed_unit: _, must_exist, descendant: _, attach_only } = wire;
    BindingFlags { must_exist: *must_exist, attach_only: *attach_only }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
    out.delta == wire.delta, out.min == wire.min, out.max == wire.max,
))]
pub fn add(wire: &BoundedAdd) -> AddForm {
    let BoundedAdd {
        table: _, place: _, id: _, column: _, delta, min, max, overflow: _, expires_at_micros: _, units_on_create: _,
        bound_debits: _, bindings: _,
    } = wire;
    AddForm { delta: *delta, min: *min, max: *max }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
    out.delta == wire.delta, out.min_bound == wire.min_bound, out.max_bound == wire.max_bound,
))]
pub fn delta(wire: &FieldDelta) -> DeltaForm {
    let FieldDelta { table: _, place: _, id: _, column: _, delta, min_bound, max_bound } = wire;
    DeltaForm { delta: *delta, min_bound: *min_bound, max_bound: *max_bound }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
    out.cell@ == wire.cell@, out.lost@ == wire.lost_database_id@, out.successor@ == wire.successor_database_id@,
    out.end_version == wire.end_version,
))]
pub fn loss(wire: &LossNamed) -> LossForm<'_> {
    let LossNamed { cell, lost_database_id, successor_database_id, end_version } = wire;
    LossForm {
        cell: cell.as_str(), lost: lost_database_id, successor: successor_database_id, end_version: *end_version,
    }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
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

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
    out.source@ == wire.source_database_id@, out.replacement@ == wire.replacement_database_id@,
))]
pub fn import(wire: &RegionRecoveryImportRequest) -> ImportForm<'_> {
    let RegionRecoveryImportRequest { fence: _, certificate: _, source_database_id, replacement_database_id } = wire;
    ImportForm { source: source_database_id, replacement: replacement_database_id }
}

/// The restore that a marker names. A marker without its cap or its own position names none.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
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
    out.cap == Some(mark.cap), out.at == Some(mark.at), out.cap_time_micros == mark.cap_time,
))]
pub fn restored_message(mark: RestoredForm) -> ChangesRestored {
    let RestoredForm { cap, at, cap_time } = mark;
    ChangesRestored { cap: Some(cap), at: Some(at), cap_time_micros: cap_time }
}

/// The rows that a guard watches.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures *out.places == wire.places, *out.families == wire.families))]
pub fn guarded(wire: &Predicate) -> SelectorForm<'_> {
    let Predicate { table: _, places, families, valid: _, filter: _ } = wire;
    SelectorForm { places, families }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
    out.table == Some(table), out.places == rows.places, out.families == rows.families, out.valid == Some(valid), out.filter == filter,
))]
pub fn guarded_message(table: Table, rows: SelectorRow, valid: ValidSelect, filter: Option<Filter>) -> Predicate {
    let SelectorRow { places, families } = rows;
    Predicate { table: Some(table), places, families, valid: Some(valid), filter }
}

/// The rows that a feed delivers.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures *out.places == wire.places, *out.families == wire.families))]
pub fn selected(wire: &Selection) -> SelectorForm<'_> {
    let Selection { table: _, places, families, filter: _, ids_only: _, columns: _ } = wire;
    SelectorForm { places, families }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
    out.table == Some(table), out.places == rows.places, out.families == rows.families, out.filter == filter,
    out.ids_only == ids_only, out.columns == columns,
))]
pub fn selected_message(
    table: Table, rows: SelectorRow, filter: Option<Filter>, ids_only: bool, columns: Option<ChangeColumns>,
) -> Selection {
    let SelectorRow { places, families } = rows;
    Selection { table: Some(table), places, families, filter, ids_only, columns }
}

/// What an answer read, for the guard that a client makes of it.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
    *out.rows.places == wire.places, *out.rows.families == wire.families,
    out.statistics_limited == wire.text_statistics_partition_limit, out.may_be_sampled == wire.text_scores_may_be_sampled,
    *out.count_digest == wire.count_contributor_digest, *out.aggregate_digest == wire.aggregate_contributor_digest,
))]
pub fn footprint(wire: &ReadFootprint) -> FootprintForm<'_> {
    let ReadFootprint {
        table: _, places, families, text_statistics_partition_limit, count_contributor_digest, aggregate_contributor_digest,
        edep_evidence: _, text_scores_may_be_sampled, dependency: _,
    } = wire;
    FootprintForm {
        rows: SelectorForm { places, families }, statistics_limited: *text_statistics_partition_limit,
        may_be_sampled: *text_scores_may_be_sampled, count_digest: count_contributor_digest, aggregate_digest: aggregate_contributor_digest,
    }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
    out.table == Some(table), out.places == row.rows.places, out.families == row.rows.families,
    out.text_statistics_partition_limit == Some(row.statistics_limited), out.text_scores_may_be_sampled == Some(row.may_be_sampled),
    out.count_contributor_digest == row.count_digest, out.aggregate_contributor_digest == row.aggregate_digest,
    out.dependency == Some(dependency),
))]
pub fn footprint_message(table: Table, row: FootprintRow, dependency: Dependency) -> ReadFootprint {
    let FootprintRow { rows: SelectorRow { places, families }, statistics_limited, may_be_sampled, count_digest, aggregate_digest } = row;
    ReadFootprint {
        table: Some(table), places, families, text_statistics_partition_limit: Some(statistics_limited),
        count_contributor_digest: count_digest, aggregate_contributor_digest: aggregate_digest, edep_evidence: None,
        text_scores_may_be_sampled: Some(may_be_sampled), dependency: Some(dependency),
    }
}

/// The judge compares each part with the row that holds the name now. A lost position or time matches no holder.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
    *out.id == wire.id, *out.database == wire.database, out.position == wire.position, out.valid_from == wire.valid_from,
    out.valid_to == wire.valid_to, *out.custody == wire.custody,
))]
pub fn holder(wire: &Holder) -> HolderForm<'_> {
    let Holder { id, database, position, valid_from, valid_to, custody } = wire;
    HolderForm { id, database, position: *position, valid_from: *valid_from, valid_to: *valid_to, custody }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
    out.id == row.id, out.database == row.database, out.position == row.position, out.valid_from == row.valid_from,
    out.valid_to == row.valid_to, out.custody == row.custody,
))]
pub fn holder_message(row: HolderRow) -> Holder {
    let HolderRow { id, database, position, valid_from, valid_to, custody } = row;
    Holder { id, database, position, valid_from, valid_to, custody }
}
