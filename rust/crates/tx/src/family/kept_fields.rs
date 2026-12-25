//! Fields of one type that stand beside each other in a stored submission or outcome, taken under their own names.
//!
//! Each function takes the whole generated struct apart, without `..`, and builds the form in the same expression, as
//! `rtdb_adapter_api::carried` does for the wire. `verification/verus/told` proves each form against the declarations of
//! these messages. The round trips in `typed.rs` and `outcome.rs` hold the writers to these readers.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use rtdb_fold_persisted::said_limits::{key_bound, key_bound_message, valid_at, valid_at_message, Ends as CountEnds, EndsTold};
#[cfg(verus_keep_ghost)]
use rtdb_fold_persisted::said_limits::{bound_says as key_says, time_says};
use rtdb_typed::submit::Instant;
use rtdb_wire::told::reach::{reach, Reach};

use crate::family::proto::{
    self, erase_units::Spared, mutation::{BindingRef, Retract}, retract_bound, typed_index_def::{total::{Bound, Limit}, Total}, typed_valid_time, BoundedAdd, CountRange, Empty, EraseUnits,
    FieldDelta, HeldErasureLosses, LegalHold, PutRow, RetractBound, TableRef, TypedValidTime,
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

#[cfg(verus_keep_ghost)]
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

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == bound_says(bound)))]
fn bound(bound: Option<RetractBound>) -> Option<Reach<Instant>> {
    let Some(RetractBound { kind }) = bound else { return None };
    match kind {
        Some(retract_bound::Kind::Unbounded(_)) => Some(Reach::Everything),
        Some(retract_bound::Kind::At(at)) => Some(Reach::To(Instant::At(at))),
        Some(retract_bound::Kind::CommitTimePlusMicros(plus_micros)) => Some(Reach::To(Instant::CommitTime { plus_micros })),
        None => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures rtdb_wire::told::reach::says(bound_says(Some(out)), limit)))]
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
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.from == bound_says(wire.from), out.to == bound_says(wire.to)))]
pub(crate) fn retract(wire: &Retract) -> Ends<Instant> {
    let Retract { table: _, place: _, id: _, from, to, units: _ } = wire;
    Ends { from: bound(*from), to: bound(*to) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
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

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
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
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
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
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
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

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.valid_from == wire.valid_from, out.valid_to == wire.valid_to, out.expires == wire.expires,
))]
pub(crate) fn put_times(wire: &PutRow) -> PutTimes {
    let PutRow { id: _, place: _, units: _, valid_from, valid_to, expires, columns: _ } = wire;
    PutTimes { valid_from: *valid_from, valid_to: *valid_to, expires: *expires }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.delta == wire.delta, out.min == wire.min, out.max == wire.max, out.expires == wire.expires,
))]
pub(crate) fn add(wire: &BoundedAdd) -> AddFields {
    let BoundedAdd {
        table: _, place: _, id: _, column: _, delta, min, max, overflow: _, expires, units_on_create: _, bindings: _,
        bound_debits: _,
    } = wire;
    AddFields { delta: *delta, min: *min, max: *max, expires: *expires }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.delta == wire.delta, out.min_bound == wire.min_bound, out.max_bound == wire.max_bound,
))]
pub(crate) fn delta(wire: &FieldDelta) -> DeltaFields {
    let FieldDelta { table: _, place: _, id: _, column: _, delta, min_bound, max_bound } = wire;
    DeltaFields { delta: *delta, min_bound: *min_bound, max_bound: *max_bound }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.must_exist == wire.must_exist, out.attach_only == wire.attach_only))]
pub(crate) fn binding_flags(wire: &BindingRef) -> BindingFlags {
    let BindingRef { place: _, subject: _, proposed_unit: _, must_exist, descendant: _, attach_only } = wire;
    BindingFlags { must_exist: *must_exist, attach_only: *attach_only }
}

/// What an erase left to the holds: the numbers that its status tells years later.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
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

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.table == wire.table, out.index == wire.index, out.n == wire.n,
    out.ends.lower == key_says(wire.lower), out.ends.upper == key_says(wire.upper), out.ends.valid_at == time_says(wire.valid_at),
))]
pub(crate) fn count(wire: CountRange) -> CountFields {
    let CountRange { table, index, n, lower, upper, valid_at: time } = wire;
    CountFields { table, index, n, ends: EndsTold { lower: key_bound(lower), upper: key_bound(upper), valid_at: valid_at(time) } }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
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
