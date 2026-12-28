//! Fields of `rtdb.v1` where a slip is silent, taken from their messages under their own names.
//!
//! Each function that has two fields of one type takes the whole generated struct apart, without `..`, and builds the form in
//! the same expression, as `rtdb_adapter_api::carried` does. `verification/verus/told` proves each form against the
//! declarations of these messages under its `told_messages` configuration.

#![allow(unexpected_cfgs)]

#[cfg(all(verus_keep_ghost, told_messages))]
use vstd::prelude::*;

use rtdb_storage_encoding::reach::Reach;
use rtdb_adapter_api::v1::{TransactRequest, tables::{Guard, Mutation, RetryKey, HistoryWindow, history_window::{End, Start}}};
use rtdb_wire::v1::sql::{
    self as proto, declare::Change, count_bound, group_width, valid_at, Anchor, Basis, Cell, ChangesRestored,
    CountAtMost, CountBound, CountRangeConstraint, GroupWidth, ValidAt,
};

/// The range that a guard or a constraint counts. A limit that was left out is `None`, and one that is not there says so.
pub(crate) struct CountForm {
    pub(crate) index: String,
    pub(crate) lower: Option<Reach<Cell>>,
    pub(crate) upper: Option<Reach<Cell>>,
    /// `Everything` is the time of the transaction.
    pub(crate) valid_at: Option<Reach<i64>>,
    pub(crate) n: u64,
}

pub(crate) struct CountGuardForm {
    pub(crate) table: String,
    pub(crate) range: CountForm,
    pub(crate) when: i32,
}

/// A restore of the database, as a feed tells it.
pub(crate) struct RestoredForm {
    /// The batch that the restore went back to.
    pub(crate) position: Basis,
    pub(crate) cap_micros: i64,
    /// The record of the restore.
    pub(crate) at: Basis,
}

/// The times between which a write may commit. An end that was left out is `None`, and one without a limit says so.
#[derive(Clone, Copy)]
pub(crate) struct WindowForm {
    pub(crate) not_before: Option<Reach<i64>>,
    pub(crate) before: Option<Reach<i64>>,
}

/// A request to write, without the parts that the service reads before it.
pub(crate) struct WriteForm {
    pub(crate) retry_key: Option<RetryKey>,
    pub(crate) require: Vec<String>,
    pub(crate) window: WindowForm,
    /// These refuse the whole request.
    pub(crate) requires: Vec<Guard>,
    /// These choose between the two arms.
    pub(crate) guards: Vec<Guard>,
    pub(crate) then: Vec<Mutation>,
    pub(crate) otherwise: Vec<Mutation>,
    /// `None` keeps the receipt at Home.
    pub(crate) anchor: Option<Anchor>,
    /// How many entries the caller states for `require`, `requires` and `guards` together.
    pub(crate) conditions: u64,
}

#[cfg(all(verus_keep_ghost, told_messages))]
verus! {

/// What a window says. A window that was left out says nothing of either end.
pub(crate) open spec fn window_says(wire: Option<HistoryWindow>) -> WindowForm {
    WindowForm {
        not_before: match wire {
            Some(HistoryWindow { start: Some(Start::FromAny(_)), .. }) => Some(Reach::Everything),
            Some(HistoryWindow { start: Some(Start::NotBefore(at)), .. }) => Some(Reach::To(at)),
            _ => None,
        },
        before: match wire {
            Some(HistoryWindow { end: Some(End::ToAny(_)), .. }) => Some(Reach::Everything),
            Some(HistoryWindow { end: Some(End::Before(at)), .. }) => Some(Reach::To(at)),
            _ => None,
        },
    }
}

pub open spec fn bound_says(wire: Option<CountBound>) -> Option<Reach<Cell>> {
    match wire {
        Some(CountBound { bound: Some(count_bound::Bound::Unbounded(_)) }) => Some(Reach::Everything),
        Some(CountBound { bound: Some(count_bound::Bound::Cell(cell)) }) => Some(Reach::To(cell)),
        _ => None,
    }
}

pub open spec fn time_says(wire: Option<ValidAt>) -> Option<Reach<i64>> {
    match wire {
        Some(ValidAt { at: Some(valid_at::At::TransactionTime(_)) }) => Some(Reach::Everything),
        Some(ValidAt { at: Some(valid_at::At::Micros(at)) }) => Some(Reach::To(at)),
        _ => None,
    }
}

pub open spec fn width_says(wire: Option<GroupWidth>) -> Option<Reach<u32>> {
    match wire {
        Some(GroupWidth { width: Some(group_width::Width::WholeValue(_)) }) => Some(Reach::Everything),
        Some(GroupWidth { width: Some(group_width::Width::PrefixBytes(bytes)) }) => Some(Reach::To(bytes)),
        _ => None,
    }
}

}

#[cfg_attr(all(verus_keep_ghost, told_messages), verus_spec(out => ensures out == bound_says(wire)))]
fn bound(wire: Option<CountBound>) -> Option<Reach<Cell>> {
    let Some(CountBound { bound }) = wire else { return None };
    match bound {
        Some(count_bound::Bound::Unbounded(_)) => Some(Reach::Everything),
        Some(count_bound::Bound::Cell(cell)) => Some(Reach::To(cell)),
        None => None,
    }
}

/// The valid time that a guard or a constraint looks at. `Everything` is the time of the transaction.
#[cfg_attr(all(verus_keep_ghost, told_messages), verus_spec(out => ensures out == time_says(wire)))]
pub(crate) fn valid_at(wire: Option<ValidAt>) -> Option<Reach<i64>> {
    let Some(ValidAt { at }) = wire else { return None };
    match at {
        Some(valid_at::At::TransactionTime(_)) => Some(Reach::Everything),
        Some(valid_at::At::Micros(at)) => Some(Reach::To(at)),
        None => None,
    }
}

/// How much of a value names its group. `Everything` is the whole value.
#[cfg_attr(all(verus_keep_ghost, told_messages), verus_spec(out => ensures out == width_says(wire)))]
pub(crate) fn group_width(wire: Option<GroupWidth>) -> Option<Reach<u32>> {
    let Some(GroupWidth { width }) = wire else { return None };
    match width {
        Some(group_width::Width::WholeValue(_)) => Some(Reach::Everything),
        Some(group_width::Width::PrefixBytes(bytes)) => Some(Reach::To(bytes)),
        None => None,
    }
}

#[cfg_attr(all(verus_keep_ghost, told_messages), verus_spec(out => ensures
    out.table == wire.table, out.when == wire.when, out.range.index == wire.index, out.range.n == wire.n,
    out.range.lower == bound_says(wire.lower), out.range.upper == bound_says(wire.upper),
    out.range.valid_at == time_says(wire.valid_at),
))]
pub(crate) fn count_guard(wire: CountAtMost) -> CountGuardForm {
    let CountAtMost { table, index, n, when, lower, upper, valid_at: time } = wire;
    CountGuardForm { table, when, range: CountForm { index, n, lower: bound(lower), upper: bound(upper), valid_at: valid_at(time) } }
}

#[cfg_attr(all(verus_keep_ghost, told_messages), verus_spec(out => ensures
    out.index == wire.index, out.n == wire.n, out.lower == bound_says(wire.lower), out.upper == bound_says(wire.upper),
    out.valid_at == time_says(wire.valid_at),
))]
pub(crate) fn count_constraint(wire: CountRangeConstraint) -> CountForm {
    let CountRangeConstraint { index, n, lower, upper, valid_at: time } = wire;
    CountForm { index, n, lower: bound(lower), upper: bound(upper), valid_at: valid_at(time) }
}

/// The one place that makes the message of a restore.
#[cfg_attr(all(verus_keep_ghost, told_messages), verus_spec(out => ensures
    out.position == Some(mark.position), out.cap_micros == mark.cap_micros, out.at == Some(mark.at),
))]
pub(crate) fn restored_message(mark: RestoredForm) -> ChangesRestored {
    let RestoredForm { position, cap_micros, at } = mark;
    ChangesRestored { position: Some(position), cap_micros, at: Some(at) }
}

#[cfg_attr(all(verus_keep_ghost, told_messages), verus_spec(out => ensures out == window_says(wire)))]
fn window(wire: Option<HistoryWindow>) -> WindowForm {
    let Some(HistoryWindow { start, end }) = wire else { return WindowForm { not_before: None, before: None } };
    WindowForm {
        not_before: match start {
            Some(Start::FromAny(_)) => Some(Reach::Everything),
            Some(Start::NotBefore(at)) => Some(Reach::To(at)),
            None => None,
        },
        before: match end {
            Some(End::ToAny(_)) => Some(Reach::Everything),
            Some(End::Before(at)) => Some(Reach::To(at)),
            None => None,
        },
    }
}

#[cfg_attr(all(verus_keep_ghost, told_messages), verus_spec(out => ensures
    out.retry_key == wire.retry_identity, out.require == wire.require, out.window == window_says(wire.within),
    out.requires == wire.requires, out.guards == wire.guards, out.then == wire.mutations, out.otherwise == wire.otherwise,
    out.anchor == wire.anchor, out.conditions == wire.conditions,
))]
pub(crate) fn write(wire: TransactRequest) -> WriteForm {
    let TransactRequest {
        require, within: times, guards, mutations, otherwise, requires, anchor, database: _, retry_identity: retry_key, conditions,
        rows: _, bound: _, basis_generation: _, report_work: _, incarnation: _,
        blinding: _, require_keeper_quorum: _, expect_versions: _, database_id: _, history_pin: _,
    } = wire;
    WriteForm { retry_key, require, window: window(times), requires, guards, then: mutations, otherwise, anchor, conditions }
}

/// A declaration either needs a second decoder or sets a table property directly.
pub(crate) enum DeclarationForm {
    Schema(Vec<u8>),
    Index(proto::Index),
    Constraint(proto::Constraint),
    Setting(TableSetting),
}

pub(crate) enum TableSetting {
    Ttl(Option<u64>),
    Drop,
    Visibility(String),
    SingleScopePerTx,
    Erasable,
    Current,
    Archive,
}

/// Only the two named history codes declare access. In particular, zero is not a default.
#[cfg_attr(all(verus_keep_ghost, told_messages), verus_spec(out => ensures
    out == match change {
        Change::Schema(s) => Some(DeclarationForm::Schema(s.arrow_schema_ipc)),
        Change::Index(i) => Some(DeclarationForm::Index(i)),
        Change::Constraint(c) => Some(DeclarationForm::Constraint(c)),
        Change::Ttl(t) => Some(DeclarationForm::Setting(TableSetting::Ttl(t.duration_micros))),
        Change::Drop(_) => Some(DeclarationForm::Setting(TableSetting::Drop)),
        Change::Visibility(v) => Some(DeclarationForm::Setting(TableSetting::Visibility(v.column))),
        Change::SingleScopePerTx(_) => Some(DeclarationForm::Setting(TableSetting::SingleScopePerTx)),
        Change::Erasable(_) => Some(DeclarationForm::Setting(TableSetting::Erasable)),
        Change::History(code) => if code == current {
            Some(DeclarationForm::Setting(TableSetting::Current))
        } else if code == archive {
            Some(DeclarationForm::Setting(TableSetting::Archive))
        } else { None },
    },
))]
pub(crate) fn declaration_form(change: Change, current: i32, archive: i32) -> Option<DeclarationForm> {
    let setting = match change {
        Change::Schema(proto::Schema { arrow_schema_ipc }) => return Some(DeclarationForm::Schema(arrow_schema_ipc)),
        Change::Index(index) => return Some(DeclarationForm::Index(index)),
        Change::Constraint(constraint) => return Some(DeclarationForm::Constraint(constraint)),
        Change::Ttl(proto::Ttl { duration_micros }) => TableSetting::Ttl(duration_micros),
        Change::Drop(_) => TableSetting::Drop,
        Change::Visibility(proto::Visibility { column }) => TableSetting::Visibility(column),
        Change::SingleScopePerTx(_) => TableSetting::SingleScopePerTx,
        Change::Erasable(_) => TableSetting::Erasable,
        Change::History(code) => {
            if code == current { TableSetting::Current }
            else if code == archive { TableSetting::Archive }
            else { return None }
        }
    };
    Some(DeclarationForm::Setting(setting))
}
