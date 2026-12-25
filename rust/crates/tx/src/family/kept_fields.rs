//! Fields of one type that stand beside each other in a stored submission or outcome, taken under their own names.
//!
//! Each function takes the whole generated struct apart, without `..`, and builds the form in the same expression, as
//! `rtdb_adapter_api::carried` does for the wire. `verification/verus/told` proves each form against the declarations of
//! these messages. The round trips in `typed.rs` and `outcome.rs` hold the writers to these readers.

#![allow(unexpected_cfgs)]

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use vstd::prelude::*;

use rtdb_fold_persisted::said_limits::{key_bound, key_bound_message, valid_at, valid_at_message, Ends as CountEnds, EndsTold};
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use rtdb_fold_persisted::said_limits::{bound_says as key_says, time_says};
use rtdb_typed::submit::Instant;
use rtdb_wire::told::reach::{reach, Reach};

use crate::family::proto::{
    self, erase_units::Spared, hold_step::Command as HoldCommand, mutation::{BindingRef, Retract}, retract_bound, typed_index_def::{total::{Bound, Limit}, Total}, typed_valid_time, AdapterSubmission, BoundedAdd, CountRange, Cut, Effects,
    Empty, EntityId, EraseUnits, FieldDelta, Guard, GuardedWrite, HeldErasureLosses, HoldRelease, HoldRetain, HoldStep, LegalHold, PutRow, RetractBound,
    TableRef, TypedValidTime, Window, scoped_unique::Holder, Filter, Predicate, TypedTable, ValidSelect,
};

/// The two ends of a stretch of time. An end that was left out is `None`, and one without a limit says so.
#[derive(Clone, Copy)]
pub(crate) struct Ends<T> {
    pub(crate) from: Option<Reach<T>>,
    pub(crate) to: Option<Reach<T>>,
}

/// What a total says about its limits, each part as it was sent.
#[derive(Clone, Copy)]
pub(crate) struct TotalForm<'a> {
    pub(crate) keeps_erased: Option<bool>,
    pub(crate) overflow: Option<i32>,
    pub(crate) on_expire: Option<i32>,
    /// `Everything` lets every spend through.
    pub(crate) bound: Option<Reach<&'a Bound>>,
}

/// The two ends of a valid time.
#[derive(Clone, Copy)]
pub(crate) struct ValidEnds {
    pub(crate) from: Option<i64>,
    pub(crate) to: Option<Reach<i64>>,
}

#[derive(Clone, Copy)]
pub(crate) struct PutTimes {
    pub(crate) valid_from: Option<proto::Instant>,
    pub(crate) valid_to: Option<proto::Instant>,
    pub(crate) expires: Option<proto::Instant>,
}

#[derive(Clone, Copy)]
pub(crate) struct AddFields {
    pub(crate) delta: Option<i64>,
    pub(crate) min: Option<i64>,
    pub(crate) max: Option<i64>,
    pub(crate) expires: Option<i64>,
}

#[derive(Clone, Copy)]
pub(crate) struct DeltaFields {
    pub(crate) delta: Option<i64>,
    pub(crate) min_bound: Option<i64>,
    pub(crate) max_bound: Option<i64>,
}

#[derive(Clone, Copy)]
pub(crate) struct BindingFlags {
    pub(crate) must_exist: Option<bool>,
    pub(crate) attach_only: Option<bool>,
}

#[derive(Clone, Copy)]
pub(crate) struct LossCounts {
    pub(crate) omitted: Option<u64>,
    pub(crate) copies: Option<u64>,
    pub(crate) outside: Option<u64>,
    pub(crate) unfound_omitted: Option<u64>,
}

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
verus! {

/// What a stored bound of a removal says.
pub open spec fn bound_says(bound: Option<RetractBound>) -> Option<Reach<Instant>> {
    match bound {
        Some(RetractBound { kind: Some(retract_bound::Kind::Unbounded(_)) }) => Some(Reach::Everything),
        Some(RetractBound { kind: Some(retract_bound::Kind::At(at)) }) => Some(Reach::To(Instant::At(at))),
        Some(RetractBound { kind: Some(retract_bound::Kind::CommitTimePlusMicros(plus_micros)) }) =>
            Some(Reach::To(Instant::CommitTime { plus_micros })),
        _ => None,
    }
}

}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures out == bound_says(bound)))]
fn bound(bound: Option<RetractBound>) -> Option<Reach<Instant>> {
    let Some(RetractBound { kind }) = bound else { return None };
    match kind {
        Some(retract_bound::Kind::Unbounded(_)) => Some(Reach::Everything),
        Some(retract_bound::Kind::At(at)) => Some(Reach::To(Instant::At(at))),
        Some(retract_bound::Kind::CommitTimePlusMicros(plus_micros)) => Some(Reach::To(Instant::CommitTime { plus_micros })),
        None => None,
    }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures rtdb_wire::told::reach::says(bound_says(Some(out)), limit)))]
pub(crate) fn bound_message(limit: Option<Instant>) -> RetractBound {
    RetractBound {
        kind: Some(match reach(limit) {
            Reach::Everything => retract_bound::Kind::Unbounded(Empty {}),
            Reach::To(Instant::At(at)) => retract_bound::Kind::At(at),
            Reach::To(Instant::CommitTime { plus_micros }) => retract_bound::Kind::CommitTimePlusMicros(plus_micros),
        }),
    }
}

/// The stretch of a row's history that a stored removal takes.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures out.from == bound_says(wire.from), out.to == bound_says(wire.to)))]
pub(crate) fn retract(wire: &Retract) -> Ends<Instant> {
    let Retract { table: _, place: _, id: _, from, to, units: _ } = wire;
    Ends { from: bound(*from), to: bound(*to) }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
    out.from == wire.from,
    out.to == (match wire.end {
        Some(typed_valid_time::End::Unbounded(_)) => Some(Reach::Everything),
        Some(typed_valid_time::End::To(to)) => Some(Reach::To(to)),
        None => None,
    }),
))]
pub(crate) fn valid_ends(wire: &TypedValidTime) -> ValidEnds {
    let TypedValidTime { from, end } = wire;
    ValidEnds {
        from: *from,
        to: match end {
            Some(typed_valid_time::End::Unbounded(_)) => Some(Reach::Everything),
            Some(typed_valid_time::End::To(to)) => Some(Reach::To(*to)),
            None => None,
        },
    }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
    out.from == Some(from),
    to matches Some(to) ==> out.end == Some(typed_valid_time::End::To(to)),
    to is None ==> (out.end matches Some(typed_valid_time::End::Unbounded(_))),
))]
pub(crate) fn valid_message(from: i64, to: Option<i64>) -> TypedValidTime {
    TypedValidTime {
        from: Some(from),
        end: Some(match reach(to) {
            Reach::Everything => typed_valid_time::End::Unbounded(Empty {}),
            Reach::To(to) => typed_valid_time::End::To(to),
        }),
    }
}

/// The limits of a total. A bound that was lost is told apart from a total without one.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
    out.keeps_erased == wire.keeps_erased, out.overflow == wire.overflow, out.on_expire == wire.on_expire,
    out.bound is None <==> wire.limit is None,
    (out.bound matches Some(Reach::Everything)) <==> (wire.limit matches Some(Limit::Unbounded(_))),
    out.bound matches Some(Reach::To(bound)) ==> wire.limit == Some(Limit::Bound(*bound)),
))]
pub(crate) fn total(wire: &Total) -> TotalForm<'_> {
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

/// The hold that a stored erase spares. An erase without one says so.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
    out is None <==> wire.spared is None,
    (out matches Some(Reach::Everything)) <==> (wire.spared matches Some(Spared::NoHold(_))),
    out matches Some(Reach::To(hold)) ==> wire.spared == Some(Spared::Hold(*hold)),
))]
pub(crate) fn erase_hold(wire: &EraseUnits) -> Option<Reach<&LegalHold>> {
    let EraseUnits { units: _, permit: _, requested_at: _, spared } = wire;
    match spared {
        Some(Spared::NoHold(_)) => Some(Reach::Everything),
        Some(Spared::Hold(hold)) => Some(Reach::To(hold)),
        None => None,
    }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
    out.valid_from == wire.valid_from, out.valid_to == wire.valid_to, out.expires == wire.expires,
))]
pub(crate) fn put_times(wire: &PutRow) -> PutTimes {
    let PutRow { id: _, place: _, units: _, valid_from, valid_to, expires, columns: _ } = wire;
    PutTimes { valid_from: *valid_from, valid_to: *valid_to, expires: *expires }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
    out.delta == wire.delta, out.min == wire.min, out.max == wire.max, out.expires == wire.expires,
))]
pub(crate) fn add(wire: &BoundedAdd) -> AddFields {
    let BoundedAdd {
        table: _, place: _, id: _, column: _, delta, min, max, overflow: _, expires, units_on_create: _, bindings: _,
        bound_debits: _,
    } = wire;
    AddFields { delta: *delta, min: *min, max: *max, expires: *expires }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
    out.delta == wire.delta, out.min_bound == wire.min_bound, out.max_bound == wire.max_bound,
))]
pub(crate) fn delta(wire: &FieldDelta) -> DeltaFields {
    let FieldDelta { table: _, place: _, id: _, column: _, delta, min_bound, max_bound } = wire;
    DeltaFields { delta: *delta, min_bound: *min_bound, max_bound: *max_bound }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures out.must_exist == wire.must_exist, out.attach_only == wire.attach_only))]
pub(crate) fn binding_flags(wire: &BindingRef) -> BindingFlags {
    let BindingRef { place: _, subject: _, proposed_unit: _, must_exist, descendant: _, attach_only } = wire;
    BindingFlags { must_exist: *must_exist, attach_only: *attach_only }
}

/// What an erase left to the holds: the numbers that its status tells years later.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
    out.omitted == wire.omitted, out.copies == wire.copies, out.outside == wire.outside,
    out.unfound_omitted == wire.unfound_omitted,
))]
pub(crate) fn losses(wire: &HeldErasureLosses) -> LossCounts {
    let HeldErasureLosses { ordinal: _, counted: _, lines: _, omitted, copies, outside, unfound: _, unfound_omitted } = wire;
    LossCounts { omitted: *omitted, copies: *copies, outside: *outside, unfound_omitted: *unfound_omitted }
}

/// The range that a guard or a constraint of a request counts, every field as it was stored.
pub(crate) struct CountFields {
    pub(crate) table: Option<TableRef>,
    pub(crate) index: Option<String>,
    pub(crate) ends: EndsTold,
    pub(crate) n: Option<u64>,
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
    out.table == wire.table, out.index == wire.index, out.n == wire.n,
    out.ends.lower == key_says(wire.lower), out.ends.upper == key_says(wire.upper), out.ends.valid_at == time_says(wire.valid_at),
))]
pub(crate) fn count(wire: CountRange) -> CountFields {
    let CountRange { table, index, n, lower, upper, valid_at: time } = wire;
    CountFields { table, index, n, ends: EndsTold { lower: key_bound(lower), upper: key_bound(upper), valid_at: valid_at(time) } }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
    out.table == Some(table), out.index == Some(index), out.n == Some(n),
    key_says(out.lower) == Some(ends.lower), key_says(out.upper) == Some(ends.upper), time_says(out.valid_at) == Some(ends.valid_at),
))]
pub(crate) fn count_message(table: TableRef, index: String, ends: CountEnds, n: u64) -> CountRange {
    let CountEnds { lower, upper, valid_at: time } = ends;
    CountRange {
        table: Some(table), index: Some(index), n: Some(n),
        lower: Some(key_bound_message(lower)), upper: Some(key_bound_message(upper)), valid_at: Some(valid_at_message(time)),
    }
}

/// The times between which a write may commit. `None` is an end that nobody set.
#[derive(Clone, Copy)]
pub(crate) struct WindowEnds {
    pub(crate) not_before: Option<i64>,
    pub(crate) before: Option<i64>,
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures out.not_before == wire.not_before, out.before == wire.before))]
pub(crate) fn window(wire: Window) -> WindowEnds {
    let Window { not_before, before } = wire;
    WindowEnds { not_before, before }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures out.not_before == ends.not_before, out.before == ends.before))]
pub(crate) fn window_message(ends: WindowEnds) -> Window {
    let WindowEnds { not_before, before } = ends;
    Window { not_before, before }
}

/// A request to write, every field as it was stored.
pub(crate) struct WriteFields {
    pub(crate) key: Option<Vec<u8>>,
    pub(crate) require: Vec<String>,
    pub(crate) window: Option<Window>,
    /// These choose between the two arms.
    pub(crate) guards: Vec<Guard>,
    pub(crate) then: Option<Effects>,
    pub(crate) otherwise: Option<Effects>,
    /// These refuse the whole request.
    pub(crate) requires: Vec<Guard>,
    pub(crate) adapter: Option<AdapterSubmission>,
}

/// The same as its writer has it.
pub(crate) struct WriteRow {
    pub(crate) key: Vec<u8>,
    pub(crate) require: Vec<String>,
    pub(crate) window: Window,
    pub(crate) guards: Vec<Guard>,
    pub(crate) then: Effects,
    pub(crate) otherwise: Effects,
    pub(crate) requires: Vec<Guard>,
    pub(crate) adapter: Option<AdapterSubmission>,
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
    out.key == wire.key, out.require == wire.require, out.window == wire.window, out.guards == wire.guards,
    out.then == wire.then, out.otherwise == wire.otherwise, out.requires == wire.requires, out.adapter == wire.adapter,
))]
pub(crate) fn write(wire: GuardedWrite) -> WriteFields {
    let GuardedWrite { key, require, window, guards, then, otherwise, requires, adapter } = wire;
    WriteFields { key, require, window, guards, then, otherwise, requires, adapter }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
    out.key == Some(row.key), out.require == row.require, out.window == Some(row.window), out.guards == row.guards,
    out.then == Some(row.then), out.otherwise == Some(row.otherwise), out.requires == row.requires, out.adapter == row.adapter,
))]
pub(crate) fn write_message(row: WriteRow) -> GuardedWrite {
    let WriteRow { key, require, window, guards, then, otherwise, requires, adapter } = row;
    GuardedWrite {
        key: Some(key), require, window: Some(window), guards, then: Some(then), otherwise: Some(otherwise), requires, adapter,
    }
}

/// A hold that a transaction takes, every field as it was stored.
pub(crate) struct RetainFields {
    pub(crate) id: Option<Vec<u8>>,
    pub(crate) owner: Option<Vec<u8>>,
    /// What the hold keeps.
    pub(crate) basis: Option<Cut>,
    pub(crate) valid_at: Option<i64>,
    pub(crate) expires_at: Option<i64>,
    pub(crate) table: Option<TableRef>,
    pub(crate) row: Option<EntityId>,
    /// The version that wrote the publication row.
    pub(crate) publication_written: Option<Cut>,
}

/// The same as its writer has it.
pub(crate) struct RetainRow {
    pub(crate) id: Vec<u8>,
    pub(crate) owner: Vec<u8>,
    pub(crate) basis: Cut,
    pub(crate) valid_at: i64,
    pub(crate) expires_at: i64,
    pub(crate) table: TableRef,
    pub(crate) row: EntityId,
    pub(crate) publication_written: Cut,
}

pub(crate) struct ReleaseFields {
    pub(crate) id: Option<Vec<u8>>,
    pub(crate) owner: Option<Vec<u8>>,
}

pub(crate) struct ReleaseRow {
    pub(crate) id: Vec<u8>,
    pub(crate) owner: Vec<u8>,
}

pub(crate) struct StepFields {
    pub(crate) observed_at: Option<i64>,
    /// The floor of the history when it was observed.
    pub(crate) floor: Option<i64>,
    pub(crate) command: Option<HoldCommand>,
}

pub(crate) struct StepRow {
    pub(crate) observed_at: i64,
    pub(crate) floor: i64,
    pub(crate) command: HoldCommand,
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
    out.id == wire.id, out.owner == wire.owner, out.basis == wire.basis, out.valid_at == wire.valid_at,
    out.expires_at == wire.expires_at, out.table == wire.table, out.row == wire.row,
    out.publication_written == wire.publication_written,
))]
pub(crate) fn hold_retain(wire: HoldRetain) -> RetainFields {
    let HoldRetain { id, owner, basis, valid_at, expires_at, table, row, publication_written } = wire;
    RetainFields { id, owner, basis, valid_at, expires_at, table, row, publication_written }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
    out.id == Some(hold.id), out.owner == Some(hold.owner), out.basis == Some(hold.basis), out.valid_at == Some(hold.valid_at),
    out.expires_at == Some(hold.expires_at), out.table == Some(hold.table), out.row == Some(hold.row),
    out.publication_written == Some(hold.publication_written),
))]
pub(crate) fn hold_retain_message(hold: RetainRow) -> HoldRetain {
    let RetainRow { id, owner, basis, valid_at, expires_at, table, row, publication_written } = hold;
    HoldRetain {
        id: Some(id), owner: Some(owner), basis: Some(basis), valid_at: Some(valid_at), expires_at: Some(expires_at),
        table: Some(table), row: Some(row), publication_written: Some(publication_written),
    }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures out.id == wire.id, out.owner == wire.owner))]
pub(crate) fn hold_release(wire: HoldRelease) -> ReleaseFields {
    let HoldRelease { id, owner } = wire;
    ReleaseFields { id, owner }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures out.id == Some(hold.id), out.owner == Some(hold.owner)))]
pub(crate) fn hold_release_message(hold: ReleaseRow) -> HoldRelease {
    let ReleaseRow { id, owner } = hold;
    HoldRelease { id: Some(id), owner: Some(owner) }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
    out.observed_at == wire.observed_at, out.floor == wire.floor, out.command == wire.command,
))]
pub(crate) fn hold_step(wire: HoldStep) -> StepFields {
    let HoldStep { observed_at, floor, command } = wire;
    StepFields { observed_at, floor, command }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
    out.observed_at == Some(step.observed_at), out.floor == Some(step.floor), out.command == Some(step.command),
))]
pub(crate) fn hold_step_message(step: StepRow) -> HoldStep {
    let StepRow { observed_at, floor, command } = step;
    HoldStep { observed_at: Some(observed_at), floor: Some(floor), command: Some(command) }
}

/// The rows that a stored guard watches. A family names every place under it.
pub(crate) struct SelectorFields {
    pub(crate) table: Option<TypedTable>,
    pub(crate) places: Vec<Vec<u8>>,
    pub(crate) families: Vec<Vec<u8>>,
    pub(crate) valid: Option<ValidSelect>,
    /// Without a filter the guard watches every row of its places.
    pub(crate) filter: Option<Filter>,
}

/// The same as its writer has it.
pub(crate) struct SelectorRow {
    pub(crate) table: TypedTable,
    pub(crate) places: Vec<Vec<u8>>,
    pub(crate) families: Vec<Vec<u8>>,
    pub(crate) valid: ValidSelect,
    pub(crate) filter: Option<Filter>,
}

/// A row that holds a unique name, as a scoped decision read it. Without `valid_to` it holds the name for good.
pub(crate) struct HolderFields {
    pub(crate) id: Option<Vec<u8>>,
    pub(crate) database: Option<Vec<u8>>,
    pub(crate) position: Option<u64>,
    pub(crate) valid_from: Option<i64>,
    pub(crate) valid_to: Option<i64>,
    pub(crate) custody: Option<Vec<u8>>,
}

/// The same as its writer has it.
pub(crate) struct HolderRow {
    pub(crate) id: Vec<u8>,
    pub(crate) database: Vec<u8>,
    pub(crate) position: u64,
    pub(crate) valid_from: i64,
    pub(crate) valid_to: Option<i64>,
    pub(crate) custody: Vec<u8>,
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
    out.table == wire.table, out.places == wire.places, out.families == wire.families, out.valid == wire.valid,
    out.filter == wire.filter,
))]
pub(crate) fn guarded(wire: Predicate) -> SelectorFields {
    let Predicate { table, places, families, valid, filter } = wire;
    SelectorFields { table, places, families, valid, filter }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
    out.table == Some(row.table), out.places == row.places, out.families == row.families, out.valid == Some(row.valid),
    out.filter == row.filter,
))]
pub(crate) fn guarded_message(row: SelectorRow) -> Predicate {
    let SelectorRow { table, places, families, valid, filter } = row;
    Predicate { table: Some(table), places, families, valid: Some(valid), filter }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
    out.id == wire.id, out.database == wire.database, out.position == wire.position, out.valid_from == wire.valid_from,
    out.valid_to == wire.valid_to, out.custody == wire.custody,
))]
pub(crate) fn holder(wire: Holder) -> HolderFields {
    let Holder { id, database, position, valid_from, valid_to, custody } = wire;
    HolderFields { id, database, position, valid_from, valid_to, custody }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
    out.id == Some(row.id), out.database == Some(row.database), out.position == Some(row.position),
    out.valid_from == Some(row.valid_from), out.valid_to == row.valid_to, out.custody == Some(row.custody),
))]
pub(crate) fn holder_message(row: HolderRow) -> Holder {
    let HolderRow { id, database, position, valid_from, valid_to, custody } = row;
    Holder {
        id: Some(id), database: Some(database), position: Some(position), valid_from: Some(valid_from), valid_to, custody: Some(custody),
    }
}
