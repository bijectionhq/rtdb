//! The words of a stored submission or outcome that say which of a few things is meant: a column, a comparison, an
//! instant, a window, an arm, a policy.
//!
//! Each of them has one table, `…_says`, that tells what a stored word means. The reader answers by the table, and the
//! writer is held to it: what it writes says what it was given. So no writer and reader can differ. A number that no word
//! has says nothing, and the callers in `typed.rs` and `family.rs` refuse it.
//!
//! The stored_words harness supplies the message declarations for these contracts.
//! Cargo Verus sees the generated protobuf types instead, which it cannot inspect.

#![allow(unexpected_cfgs)]

use rtdb_index::total::Overflow;
use rtdb_typed::filter::{Column, Compare, KeysetSide, ValidSelect};
use rtdb_typed::model::{OnExpire, TableName, ValidTime};
use rtdb_typed::submit::{Branch, DeadlineMinimumArm, HistoryWindow, Instant, VersionAt};
use rtdb_value::id::{PlacementClass, TableRef};
use rtdb_value::logical::TimeUnit;
use rtdb_value::timestamp::Timestamp;
#[cfg(all(verus_keep_ghost, stored_words_model))]
use vstd::prelude::*;

use rtdb_tx_contract::proto::{
    self, history_window, instant::Kind as InstantKind, placement_class::Kind as PlacementKind,
    row_deadline_edited::MinimumArm, typed_column::Kind as ColumnKind, typed_index_def::total::OnExpire as ExpiryWord,
    valid_select::Kind as SelectKind, CompareOp, Empty,
};

#[cfg(all(verus_keep_ghost, stored_words_model))]
verus! {

// lean-link: stored_words = RTDB.Transaction.StoredWords.compareTag
pub open spec fn compare_tag(code: int, is_eq: bool, is_ne: bool, is_lt: bool, is_le: bool, is_gt: bool, is_ge: bool) -> bool {
    &&& (is_eq <==> code == 1)
    &&& (is_ne <==> code == 2)
    &&& (is_lt <==> code == 3)
    &&& (is_le <==> code == 4)
    &&& (is_gt <==> code == 5)
    &&& (is_ge <==> code == 6)
}

// lean-link: stored_words = RTDB.Transaction.StoredWords.sideTag
pub open spec fn side_tag(code: int, is_after: bool, is_through: bool) -> bool {
    &&& (is_after <==> code == 1)
    &&& (is_through <==> code == 2)
}

// lean-link: stored_words = RTDB.Transaction.StoredWords.overflowTag
pub open spec fn overflow_tag(code: int, is_refuse: bool, is_clamp: bool) -> bool {
    &&& (is_refuse <==> code == 1)
    &&& (is_clamp <==> code == 2)
}

// lean-link: stored_words = RTDB.Transaction.StoredWords.expiryTag
pub open spec fn expiry_tag(code: int, is_drop: bool, is_fold: bool) -> bool {
    &&& (is_drop <==> code == 0)
    &&& (is_fold <==> code == 1)
}

// lean-link: stored_words = RTDB.Transaction.StoredWords.branchTag
pub open spec fn branch_tag(code: int, is_primary: bool, is_alternative: bool) -> bool {
    &&& (is_primary <==> code == 1)
    &&& (is_alternative <==> code == 2)
}

// lean-link: stored_words = RTDB.Transaction.StoredWords.minimumArmTag
pub open spec fn minimum_arm_tag(code: int, is_absolute: bool, is_commit_relative: bool) -> bool {
    &&& (is_absolute <==> code == 1)
    &&& (is_commit_relative <==> code == 2)
}

// lean-link: stored_words = RTDB.Transaction.StoredWords.timeUnitTag
pub open spec fn time_unit_tag(code: int, is_second: bool, is_millisecond: bool, is_microsecond: bool, is_nanosecond: bool) -> bool {
    &&& (is_second <==> code == 1)
    &&& (is_millisecond <==> code == 2)
    &&& (is_microsecond <==> code == 3)
    &&& (is_nanosecond <==> code == 4)
}

// lean-link: stored_words = RTDB.Transaction.StoredWords.versionFields
pub open spec fn version_fields(at: i64, position: u64, ordinal: u64,
    time: Option<i64>, written: Option<u64>, index: Option<u64>) -> bool {
    time == Some(at) && written == Some(position) && index == Some(ordinal)
}

pub open spec fn column_says(kind: ColumnKind) -> Column {
    match kind {
        ColumnKind::Id(_) => Column::Id,
        ColumnKind::Units(_) => Column::Units,
        ColumnKind::ValidFrom(_) => Column::ValidFrom,
        ColumnKind::ValidTo(_) => Column::ValidTo,
        ColumnKind::Expires(_) => Column::Expires,
        ColumnKind::Field(name) => Column::Field(name),
    }
}

pub open spec fn compare_says(code: i32) -> Option<Compare> {
    if code == CompareOp::Eq as i32 { Some(Compare::Eq) }
    else if code == CompareOp::Ne as i32 { Some(Compare::Ne) }
    else if code == CompareOp::Lt as i32 { Some(Compare::Lt) }
    else if code == CompareOp::Le as i32 { Some(Compare::Le) }
    else if code == CompareOp::Gt as i32 { Some(Compare::Gt) }
    else if code == CompareOp::Ge as i32 { Some(Compare::Ge) }
    else { None }
}

pub open spec fn side_says(code: i32) -> Option<KeysetSide> {
    if code == proto::KeysetSide::After as i32 { Some(KeysetSide::After) }
    else if code == proto::KeysetSide::Through as i32 { Some(KeysetSide::Through) }
    else { None }
}

pub open spec fn overflow_says(code: i32) -> Option<Overflow> {
    if code == proto::Overflow::Refuse as i32 { Some(Overflow::Refuse) }
    else if code == proto::Overflow::Clamp as i32 { Some(Overflow::Clamp) }
    else { None }
}

pub open spec fn expiry_says(code: i32) -> Option<OnExpire> {
    if code == ExpiryWord::Drop as i32 { Some(OnExpire::Drop) }
    else if code == ExpiryWord::Fold as i32 { Some(OnExpire::Fold) }
    else { None }
}

pub open spec fn branch_says(code: i32) -> Option<Branch> {
    if code == proto::Branch::Primary as i32 { Some(Branch::Primary) }
    else if code == proto::Branch::Alternative as i32 { Some(Branch::Alternative) }
    else { None }
}

pub open spec fn minimum_arm_says(code: i32) -> Option<DeadlineMinimumArm> {
    if code == MinimumArm::Absolute as i32 { Some(DeadlineMinimumArm::Absolute) }
    else if code == MinimumArm::CommitRelative as i32 { Some(DeadlineMinimumArm::CommitRelative) }
    else { None }
}

pub open spec fn time_unit_says(code: i32) -> Option<TimeUnit> {
    if code == proto::TimeUnit::Second as i32 { Some(TimeUnit::Second) }
    else if code == proto::TimeUnit::Millisecond as i32 { Some(TimeUnit::Millisecond) }
    else if code == proto::TimeUnit::Microsecond as i32 { Some(TimeUnit::Microsecond) }
    else if code == proto::TimeUnit::Nanosecond as i32 { Some(TimeUnit::Nanosecond) }
    else { None }
}

pub open spec fn instant_says(kind: InstantKind) -> Instant {
    match kind {
        InstantKind::At(at) => Instant::At(at),
        InstantKind::CommitTimePlusMicros(plus_micros) => Instant::CommitTime { plus_micros },
    }
}

/// What a stored window says. One with a side left out, or whose sides the caller may still refuse, says so by its sides.
pub open spec fn window_says(kind: history_window::Kind, window: HistoryWindow) -> bool {
    match kind {
        history_window::Kind::NotBefore(at) => window == HistoryWindow::NotBefore(Timestamp(at)),
        history_window::Kind::Before(at) => window == HistoryWindow::Before(Timestamp(at)),
        history_window::Kind::Between(sides) => sides.not_before is Some && sides.before is Some
            && window == (HistoryWindow::Between { not_before: Timestamp(sides.not_before->0), before: Timestamp(sides.before->0) }),
    }
}

/// What a stored placement says. A group with a name left out says nothing.
pub open spec fn placement_says(kind: PlacementKind, class: PlacementClass) -> bool {
    match kind {
        PlacementKind::Home(_) => class is Home,
        PlacementKind::PlaceBy(by) => class == (PlacementClass::PlaceBy { column: by }),
        PlacementKind::Group(group) => group.name is Some && group.column is Some
            && class == (PlacementClass::Group { name: group.name->0, column: group.column->0 }),
    }
}

}

#[cfg_attr(all(verus_keep_ghost, stored_words_model), verus_spec(out => ensures out.schema == Some(named.schema), out.name == Some(named.name)))]
pub(crate) fn table(named: &TableName) -> proto::TypedTable {
    proto::TypedTable { schema: Some(named.schema.clone()), name: Some(named.name.clone()) }
}

#[cfg_attr(all(verus_keep_ghost, stored_words_model), verus_spec(out => ensures out.schema == Some(named.schema), out.table == Some(named.table)))]
pub(crate) fn table_ref(named: &TableRef) -> proto::TableRef {
    proto::TableRef { schema: Some(named.schema.clone()), table: Some(named.table.clone()) }
}

/// The version and the ordinal are two counts beside each other, and each keeps its name.
#[cfg_attr(all(verus_keep_ghost, stored_words_model), verus_spec(out => ensures
    version_fields(version.system_from.0, version.version, version.ordinal, out.system_from, out.version, out.ordinal),
))]
pub(super) fn version_at(version: &VersionAt) -> proto::VersionAt {
    proto::VersionAt { system_from: Some(version.system_from.0), ordinal: Some(version.ordinal), version: Some(version.version) }
}

#[cfg_attr(all(verus_keep_ghost, stored_words_model), verus_spec(out => ensures out.kind is Some, column_says(out.kind->0) == *of))]
pub(super) fn column(of: &Column) -> proto::TypedColumn {
    let kind = match of {
        Column::Id => ColumnKind::Id(Empty {}),
        Column::Units => ColumnKind::Units(Empty {}),
        Column::ValidFrom => ColumnKind::ValidFrom(Empty {}),
        Column::ValidTo => ColumnKind::ValidTo(Empty {}),
        Column::Expires => ColumnKind::Expires(Empty {}),
        Column::Field(name) => ColumnKind::Field(name.clone()),
    };
    proto::TypedColumn { kind: Some(kind) }
}

#[cfg_attr(all(verus_keep_ghost, stored_words_model), verus_spec(out => ensures out == column_says(kind)))]
pub(super) fn column_said(kind: ColumnKind) -> Column {
    match kind {
        ColumnKind::Id(_) => Column::Id,
        ColumnKind::Units(_) => Column::Units,
        ColumnKind::ValidFrom(_) => Column::ValidFrom,
        ColumnKind::ValidTo(_) => Column::ValidTo,
        ColumnKind::Expires(_) => Column::Expires,
        ColumnKind::Field(name) => Column::Field(name),
    }
}

#[cfg_attr(all(verus_keep_ghost, stored_words_model), verus_spec(out => ensures compare_says(out) == Some(op),
    compare_tag(out as int, op is Eq, op is Ne, op is Lt, op is Le, op is Gt, op is Ge),
))]
pub(super) fn compare(op: Compare) -> i32 {
    match op {
        Compare::Eq => CompareOp::Eq as i32,
        Compare::Ne => CompareOp::Ne as i32,
        Compare::Lt => CompareOp::Lt as i32,
        Compare::Le => CompareOp::Le as i32,
        Compare::Gt => CompareOp::Gt as i32,
        Compare::Ge => CompareOp::Ge as i32,
    }
}

#[cfg_attr(all(verus_keep_ghost, stored_words_model), verus_spec(out => ensures out == compare_says(code),
    compare_tag(code as int, out == Some(Compare::Eq), out == Some(Compare::Ne), out == Some(Compare::Lt), out == Some(Compare::Le), out == Some(Compare::Gt), out == Some(Compare::Ge)),
))]
pub(super) fn compare_said(code: i32) -> Option<Compare> {
    if code == CompareOp::Eq as i32 { return Some(Compare::Eq); }
    if code == CompareOp::Ne as i32 { return Some(Compare::Ne); }
    if code == CompareOp::Lt as i32 { return Some(Compare::Lt); }
    if code == CompareOp::Le as i32 { return Some(Compare::Le); }
    if code == CompareOp::Gt as i32 { return Some(Compare::Gt); }
    if code == CompareOp::Ge as i32 { return Some(Compare::Ge); }
    None
}

#[cfg_attr(all(verus_keep_ghost, stored_words_model), verus_spec(out => ensures side_says(out) == Some(of),
    side_tag(out as int, of is After, of is Through),
))]
pub(super) fn side(of: KeysetSide) -> i32 {
    match of {
        KeysetSide::After => proto::KeysetSide::After as i32,
        KeysetSide::Through => proto::KeysetSide::Through as i32,
    }
}

#[cfg_attr(all(verus_keep_ghost, stored_words_model), verus_spec(out => ensures out == side_says(code),
    side_tag(code as int, out == Some(KeysetSide::After), out == Some(KeysetSide::Through)),
))]
pub(super) fn side_said(code: i32) -> Option<KeysetSide> {
    if code == proto::KeysetSide::After as i32 { return Some(KeysetSide::After); }
    if code == proto::KeysetSide::Through as i32 { return Some(KeysetSide::Through); }
    None
}

#[cfg_attr(all(verus_keep_ghost, stored_words_model), verus_spec(out => ensures overflow_says(out) == Some(of),
    overflow_tag(out as int, of is Refuse, of is Clamp),
))]
pub(super) fn overflow(of: Overflow) -> i32 {
    match of {
        Overflow::Refuse => proto::Overflow::Refuse as i32,
        Overflow::Clamp => proto::Overflow::Clamp as i32,
    }
}

#[cfg_attr(all(verus_keep_ghost, stored_words_model), verus_spec(out => ensures out == overflow_says(code),
    overflow_tag(code as int, out == Some(Overflow::Refuse), out == Some(Overflow::Clamp)),
))]
pub(super) fn overflow_said(code: i32) -> Option<Overflow> {
    if code == proto::Overflow::Refuse as i32 { return Some(Overflow::Refuse); }
    if code == proto::Overflow::Clamp as i32 { return Some(Overflow::Clamp); }
    None
}

#[cfg_attr(all(verus_keep_ghost, stored_words_model), verus_spec(out => ensures expiry_says(out) == Some(policy),
    expiry_tag(out as int, policy is Drop, policy is Fold),
))]
pub(super) fn on_expire(policy: OnExpire) -> i32 {
    match policy {
        OnExpire::Drop => ExpiryWord::Drop as i32,
        OnExpire::Fold => ExpiryWord::Fold as i32,
    }
}

#[cfg_attr(all(verus_keep_ghost, stored_words_model), verus_spec(out => ensures out == expiry_says(code),
    expiry_tag(code as int, out == Some(OnExpire::Drop), out == Some(OnExpire::Fold)),
))]
pub(super) fn on_expire_said(code: i32) -> Option<OnExpire> {
    if code == ExpiryWord::Drop as i32 { return Some(OnExpire::Drop); }
    if code == ExpiryWord::Fold as i32 { return Some(OnExpire::Fold); }
    None
}

#[cfg_attr(all(verus_keep_ghost, stored_words_model), verus_spec(out => ensures branch_says(out) == Some(of),
    branch_tag(out as int, of is Primary, of is Alternative),
))]
pub(crate) fn branch(of: Branch) -> i32 {
    match of {
        Branch::Primary => proto::Branch::Primary as i32,
        Branch::Alternative => proto::Branch::Alternative as i32,
    }
}

#[cfg_attr(all(verus_keep_ghost, stored_words_model), verus_spec(out => ensures out == branch_says(code),
    branch_tag(code as int, out == Some(Branch::Primary), out == Some(Branch::Alternative)),
))]
pub(super) fn branch_said(code: i32) -> Option<Branch> {
    if code == proto::Branch::Primary as i32 { return Some(Branch::Primary); }
    if code == proto::Branch::Alternative as i32 { return Some(Branch::Alternative); }
    None
}

#[cfg_attr(all(verus_keep_ghost, stored_words_model), verus_spec(out => ensures minimum_arm_says(out) == Some(arm),
    minimum_arm_tag(out as int, arm is Absolute, arm is CommitRelative),
))]
pub(super) fn minimum_arm(arm: DeadlineMinimumArm) -> i32 {
    match arm {
        DeadlineMinimumArm::Absolute => MinimumArm::Absolute as i32,
        DeadlineMinimumArm::CommitRelative => MinimumArm::CommitRelative as i32,
    }
}

#[cfg_attr(all(verus_keep_ghost, stored_words_model), verus_spec(out => ensures out == minimum_arm_says(code),
    minimum_arm_tag(code as int, out == Some(DeadlineMinimumArm::Absolute), out == Some(DeadlineMinimumArm::CommitRelative)),
))]
pub(super) fn minimum_arm_said(code: i32) -> Option<DeadlineMinimumArm> {
    if code == MinimumArm::Absolute as i32 { return Some(DeadlineMinimumArm::Absolute); }
    if code == MinimumArm::CommitRelative as i32 { return Some(DeadlineMinimumArm::CommitRelative); }
    None
}

#[cfg_attr(all(verus_keep_ghost, stored_words_model), verus_spec(out => ensures time_unit_says(out) == Some(unit),
    time_unit_tag(out as int, unit is Second, unit is Millisecond, unit is Microsecond, unit is Nanosecond),
))]
pub(super) fn time_unit(unit: TimeUnit) -> i32 {
    match unit {
        TimeUnit::Second => proto::TimeUnit::Second as i32,
        TimeUnit::Millisecond => proto::TimeUnit::Millisecond as i32,
        TimeUnit::Microsecond => proto::TimeUnit::Microsecond as i32,
        TimeUnit::Nanosecond => proto::TimeUnit::Nanosecond as i32,
    }
}

#[cfg_attr(all(verus_keep_ghost, stored_words_model), verus_spec(out => ensures out == time_unit_says(code),
    time_unit_tag(code as int, out == Some(TimeUnit::Second), out == Some(TimeUnit::Millisecond), out == Some(TimeUnit::Microsecond), out == Some(TimeUnit::Nanosecond)),
))]
pub(super) fn time_unit_said(code: i32) -> Option<TimeUnit> {
    if code == proto::TimeUnit::Second as i32 { return Some(TimeUnit::Second); }
    if code == proto::TimeUnit::Millisecond as i32 { return Some(TimeUnit::Millisecond); }
    if code == proto::TimeUnit::Microsecond as i32 { return Some(TimeUnit::Microsecond); }
    if code == proto::TimeUnit::Nanosecond as i32 { return Some(TimeUnit::Nanosecond); }
    None
}

#[cfg_attr(all(verus_keep_ghost, stored_words_model), verus_spec(out => ensures out.kind is Some, instant_says(out.kind->0) == of))]
pub(super) fn instant(of: Instant) -> proto::Instant {
    proto::Instant {
        kind: Some(match of {
            Instant::At(at) => InstantKind::At(at),
            Instant::CommitTime { plus_micros } => InstantKind::CommitTimePlusMicros(plus_micros),
        }),
    }
}

#[cfg_attr(all(verus_keep_ghost, stored_words_model), verus_spec(out => ensures out == instant_says(kind)))]
pub(super) fn instant_said(kind: InstantKind) -> Instant {
    match kind {
        InstantKind::At(at) => Instant::At(at),
        InstantKind::CommitTimePlusMicros(plus_micros) => Instant::CommitTime { plus_micros },
    }
}

#[cfg_attr(all(verus_keep_ghost, stored_words_model), verus_spec(out => ensures out.kind is Some, window_says(out.kind->0, of)))]
pub(crate) fn window(of: HistoryWindow) -> proto::HistoryWindow {
    proto::HistoryWindow {
        kind: Some(match of {
            HistoryWindow::NotBefore(not_before) => history_window::Kind::NotBefore(not_before.0),
            HistoryWindow::Before(before) => history_window::Kind::Before(before.0),
            HistoryWindow::Between { not_before, before } => history_window::Kind::Between(history_window::Between {
                not_before: Some(not_before.0), before: Some(before.0),
            }),
        }),
    }
}

/// The window that `kind` says. `between` reads the one with two sides, which it may refuse.
#[cfg_attr(all(verus_keep_ghost, stored_words_model), verus_spec(out =>
    requires forall|sides: history_window::Between| call_requires(between, (sides,)),
    ensures match kind {
        history_window::Kind::Between(sides) => call_ensures(between, (sides,), out),
        _ => out is Ok && window_says(kind, out->Ok_0),
    },
))]
pub(super) fn window_said<E, F: FnOnce(history_window::Between) -> Result<HistoryWindow, E>>(
    kind: history_window::Kind, between: F,
) -> Result<HistoryWindow, E> {
    match kind {
        history_window::Kind::NotBefore(not_before) => Ok(HistoryWindow::NotBefore(Timestamp(not_before))),
        history_window::Kind::Before(before) => Ok(HistoryWindow::Before(Timestamp(before))),
        history_window::Kind::Between(sides) => between(sides),
    }
}

/// `time` writes a valid time.
#[cfg_attr(all(verus_keep_ghost, stored_words_model), verus_spec(out =>
    requires forall|valid: ValidTime| call_requires(time, (valid,)),
    ensures match valid {
        ValidSelect::All => out.kind matches Some(SelectKind::All(_)),
        ValidSelect::At(at) => out.kind == Some(SelectKind::At(at)),
        ValidSelect::Overlaps(over) => out.kind matches Some(SelectKind::Overlaps(wire)) && call_ensures(time, (over,), wire),
        ValidSelect::Present(at) => out.kind == Some(SelectKind::Present(at)),
    },
))]
pub(super) fn valid_select<F: FnOnce(ValidTime) -> proto::TypedValidTime>(valid: ValidSelect, time: F) -> proto::ValidSelect {
    proto::ValidSelect {
        kind: Some(match valid {
            ValidSelect::All => SelectKind::All(Empty {}),
            ValidSelect::At(at) => SelectKind::At(at),
            ValidSelect::Overlaps(over) => SelectKind::Overlaps(time(over)),
            ValidSelect::Present(at) => SelectKind::Present(at),
        }),
    }
}

/// `time` reads a valid time, or refuses it.
#[cfg_attr(all(verus_keep_ghost, stored_words_model), verus_spec(out =>
    requires forall|wire: proto::TypedValidTime| call_requires(time, (wire,)),
    ensures match kind {
        SelectKind::All(_) => out is Ok && out->Ok_0 == ValidSelect::All,
        SelectKind::At(at) => out is Ok && out->Ok_0 == ValidSelect::At(at),
        SelectKind::Present(at) => out is Ok && out->Ok_0 == ValidSelect::Present(at),
        SelectKind::Overlaps(wire) => match out {
            Ok(said) => said matches ValidSelect::Overlaps(over) && call_ensures(time, (wire,), Ok(over)),
            Err(error) => call_ensures(time, (wire,), Err(error)),
        },
    },
))]
pub(super) fn valid_select_said<E, F: FnOnce(proto::TypedValidTime) -> Result<ValidTime, E>>(
    kind: SelectKind, time: F,
) -> Result<ValidSelect, E> {
    match kind {
        SelectKind::All(_) => Ok(ValidSelect::All),
        SelectKind::At(at) => Ok(ValidSelect::At(at)),
        SelectKind::Present(at) => Ok(ValidSelect::Present(at)),
        SelectKind::Overlaps(wire) => match time(wire) {
            Ok(over) => Ok(ValidSelect::Overlaps(over)),
            Err(error) => Err(error),
        },
    }
}

#[cfg_attr(all(verus_keep_ghost, stored_words_model), verus_spec(out => ensures out.kind is Some, placement_says(out.kind->0, *class)))]
pub(crate) fn placement(class: &PlacementClass) -> proto::PlacementClass {
    proto::PlacementClass {
        kind: Some(match class {
            PlacementClass::Home => PlacementKind::Home(Empty {}),
            PlacementClass::PlaceBy { column } => PlacementKind::PlaceBy(column.clone()),
            PlacementClass::Group { name, column } =>
                PlacementKind::Group(proto::PlacementGroup { name: Some(name.clone()), column: Some(column.clone()) }),
        }),
    }
}

/// The class that `kind` says. `group` reads a group, which it may refuse.
#[cfg_attr(all(verus_keep_ghost, stored_words_model), verus_spec(out =>
    requires forall|wire: proto::PlacementGroup| call_requires(group, (wire,)),
    ensures match kind {
        PlacementKind::Group(wire) => call_ensures(group, (wire,), out),
        _ => out is Ok && placement_says(kind, out->Ok_0),
    },
))]
pub(super) fn placement_said<E, F: FnOnce(proto::PlacementGroup) -> Result<PlacementClass, E>>(
    kind: PlacementKind, group: F,
) -> Result<PlacementClass, E> {
    match kind {
        PlacementKind::Home(_) => Ok(PlacementClass::Home),
        PlacementKind::PlaceBy(column) => Ok(PlacementClass::PlaceBy { column }),
        PlacementKind::Group(wire) => group(wire),
    }
}
