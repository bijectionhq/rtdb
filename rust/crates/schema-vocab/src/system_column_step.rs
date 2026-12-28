//! Closed column vocabulary and the policies induced by each class.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

use rtdb_storage_encoding::logical::{ScalarType, TimeUnit};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Bitemporal period axis with its pseudo-column spelling and bound columns.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq, PartialOrd, Ord, Hash))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Period {
    Valid,
    System,
}

/// Lower (`From`) or upper (`To`) endpoint of a temporal interval.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq, PartialOrd, Ord, Hash))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Bound {
    From,
    To,
}

/// Row-identity column kind.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq, PartialOrd, Ord, Hash))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum IdentityKind {
    Id,
    Iid,
}

/// Protected row metadata column kind (cross-pass X13: custody columns leave RTDB, leaving only
/// [`ProtectedKind::WrittenBasis`]).
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq, PartialOrd, Ord, Hash))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum ProtectedKind {
    WrittenBasis,
}

/// Event-header / evidence column kind.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq, PartialOrd, Ord, Hash))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum EventKind {
    RangeEventPosition,
}

/// The sole stored attribute of a [`SystemColumn`].
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq, Hash))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum SystemColumnClass {
    Identity(IdentityKind),
    Temporal { axis: Period, bound: Bound },
    Protected(ProtectedKind),
    Event(EventKind),
}

/// Query-surface addressability derived from [`SystemColumnClass`].
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq, Hash))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Addressability {
    /// Included in wildcard expansion (`SELECT *`) and addressable by name (`_id`).
    Wildcard,
    /// Excluded from wildcard expansion; addressable explicitly by name (`_iid`, `_valid_*`, `_system_*`).
    Named,
    /// Internal storage/evidence metadata; never bindable from SQL or XTQL.
    Internal,
}

/// DML admissibility derived from [`SystemColumnClass`].
/// No system column is a writable document column; keys and valid-time bounds arrive through typed op fields.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq, Hash))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum DmlAdmissibility {
    KeyField,
    ValidTimeBound,
    Forbidden,
}

/// Closed vocabulary of RTDB system columns.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq, PartialOrd, Ord, Hash))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum SystemColumn {
    Id,
    Iid,
    ValidFrom,
    ValidTo,
    SystemFrom,
    SystemTo,
    WrittenBasis,
    RangeEventPosition,
}

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn period_spelling(axis: Period) -> Seq<char> {
    match axis {
        Period::Valid => "_valid_time"@,
        Period::System => "_system_time"@,
    }
}

pub open spec fn column_spelling(column: SystemColumn) -> Seq<char> {
    match column {
        SystemColumn::Id => "_id"@,
        SystemColumn::Iid => "_iid"@,
        SystemColumn::ValidFrom => "_valid_from"@,
        SystemColumn::ValidTo => "_valid_to"@,
        SystemColumn::SystemFrom => "_system_from"@,
        SystemColumn::SystemTo => "_system_to"@,
        SystemColumn::WrittenBasis => "_rtdb_written_basis"@,
        SystemColumn::RangeEventPosition => "_rtdb_range_event_position"@,
    }
}

pub open spec fn has_period(periods: Seq<Period>, name: Seq<char>) -> bool {
    exists|i: int| 0 <= i < periods.len() && period_spelling(#[trigger] periods[i]) == name
}

pub open spec fn has_column(columns: Seq<SystemColumn>, name: Seq<char>) -> bool {
    exists|i: int| 0 <= i < columns.len() && column_spelling(#[trigger] columns[i]) == name
}

pub open spec fn endpoints(input: Period) -> (SystemColumn, SystemColumn) {
    match input {
        Period::Valid => (SystemColumn::ValidFrom, SystemColumn::ValidTo),
        Period::System => (SystemColumn::SystemFrom, SystemColumn::SystemTo),
    }
}

pub open spec fn classified(input: SystemColumn) -> SystemColumnClass {
    match input {
        SystemColumn::Id => SystemColumnClass::Identity(IdentityKind::Id),
        SystemColumn::Iid => SystemColumnClass::Identity(IdentityKind::Iid),
        SystemColumn::ValidFrom => SystemColumnClass::Temporal { axis: Period::Valid, bound: Bound::From },
        SystemColumn::ValidTo => SystemColumnClass::Temporal { axis: Period::Valid, bound: Bound::To },
        SystemColumn::SystemFrom => SystemColumnClass::Temporal { axis: Period::System, bound: Bound::From },
        SystemColumn::SystemTo => SystemColumnClass::Temporal { axis: Period::System, bound: Bound::To },
        SystemColumn::WrittenBasis => SystemColumnClass::Protected(ProtectedKind::WrittenBasis),
        SystemColumn::RangeEventPosition => SystemColumnClass::Event(EventKind::RangeEventPosition),
    }
}

pub open spec fn access(input: SystemColumnClass) -> Addressability {
    match input {
        SystemColumnClass::Identity(IdentityKind::Id) => Addressability::Wildcard,
        SystemColumnClass::Identity(IdentityKind::Iid)
        | SystemColumnClass::Temporal { .. } => Addressability::Named,
        SystemColumnClass::Protected(_) | SystemColumnClass::Event(_) => Addressability::Internal,
    }
}

pub open spec fn axis_of(input: SystemColumnClass) -> Option<Period> {
    match input {
        SystemColumnClass::Temporal { axis, .. } => Some(axis),
        SystemColumnClass::Identity(_)
        | SystemColumnClass::Protected(_)
        | SystemColumnClass::Event(_) => None,
    }
}

pub open spec fn allows_null(column: SystemColumn) -> bool {
    column is ValidTo || column is SystemTo || column is RangeEventPosition
}

pub open spec fn writable(input: SystemColumnClass) -> DmlAdmissibility {
    match input {
        SystemColumnClass::Identity(IdentityKind::Id) => DmlAdmissibility::KeyField,
        SystemColumnClass::Temporal { axis: Period::Valid, .. } => DmlAdmissibility::ValidTimeBound,
        SystemColumnClass::Identity(IdentityKind::Iid)
        | SystemColumnClass::Temporal { axis: Period::System, .. }
        | SystemColumnClass::Protected(_)
        | SystemColumnClass::Event(_) => DmlAdmissibility::Forbidden,
    }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == endpoints(axis),
))]
pub(crate) const fn bounds(axis: Period) -> (SystemColumn, SystemColumn) {
    match axis {
        Period::Valid => (SystemColumn::ValidFrom, SystemColumn::ValidTo),
        Period::System => (SystemColumn::SystemFrom, SystemColumn::SystemTo),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == classified(column),
))]
pub(crate) const fn class(column: SystemColumn) -> SystemColumnClass {
    match column {
        SystemColumn::Id => SystemColumnClass::Identity(IdentityKind::Id),
        SystemColumn::Iid => SystemColumnClass::Identity(IdentityKind::Iid),
        SystemColumn::ValidFrom => SystemColumnClass::Temporal { axis: Period::Valid, bound: Bound::From },
        SystemColumn::ValidTo => SystemColumnClass::Temporal { axis: Period::Valid, bound: Bound::To },
        SystemColumn::SystemFrom => SystemColumnClass::Temporal { axis: Period::System, bound: Bound::From },
        SystemColumn::SystemTo => SystemColumnClass::Temporal { axis: Period::System, bound: Bound::To },
        SystemColumn::WrittenBasis => SystemColumnClass::Protected(ProtectedKind::WrittenBasis),
        SystemColumn::RangeEventPosition => SystemColumnClass::Event(EventKind::RangeEventPosition),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == access(class),
))]
pub(crate) const fn addressability(class: SystemColumnClass) -> Addressability {
    match class {
        SystemColumnClass::Identity(IdentityKind::Id) => Addressability::Wildcard,
        SystemColumnClass::Identity(IdentityKind::Iid)
        | SystemColumnClass::Temporal { .. } => Addressability::Named,
        SystemColumnClass::Protected(_) | SystemColumnClass::Event(_) => Addressability::Internal,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (column is ValidFrom || column is ValidTo || column is SystemTo || column is RangeEventPosition),
))]
pub(crate) const fn requires_resolution(column: SystemColumn) -> bool {
    matches!(column, SystemColumn::ValidFrom | SystemColumn::ValidTo | SystemColumn::SystemTo | SystemColumn::RangeEventPosition)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == axis_of(class),
))]
pub(crate) const fn period(class: SystemColumnClass) -> Option<Period> {
    match class {
        SystemColumnClass::Temporal { axis, .. } => Some(axis),
        SystemColumnClass::Identity(_)
        | SystemColumnClass::Protected(_)
        | SystemColumnClass::Event(_) => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == writable(class),
))]
pub(crate) const fn dml_admissibility(class: SystemColumnClass) -> DmlAdmissibility {
    match class {
        SystemColumnClass::Identity(IdentityKind::Id) => DmlAdmissibility::KeyField,
        SystemColumnClass::Temporal { axis: Period::Valid, .. } => DmlAdmissibility::ValidTimeBound,
        SystemColumnClass::Identity(IdentityKind::Iid)
        | SystemColumnClass::Temporal { axis: Period::System, .. }
        | SystemColumnClass::Protected(_)
        | SystemColumnClass::Event(_) => DmlAdmissibility::Forbidden,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == period_spelling(axis)))]
pub(crate) const fn period_name(axis: Period) -> &'static str {
    match axis {
        Period::Valid => "_valid_time",
        Period::System => "_system_time",
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == column_spelling(column)))]
pub(crate) const fn column_name(column: SystemColumn) -> &'static str {
    match class(column) {
        SystemColumnClass::Identity(IdentityKind::Id) => "_id",
        SystemColumnClass::Identity(IdentityKind::Iid) => "_iid",
        SystemColumnClass::Temporal { axis: Period::Valid, bound: Bound::From } => "_valid_from",
        SystemColumnClass::Temporal { axis: Period::Valid, bound: Bound::To } => "_valid_to",
        SystemColumnClass::Temporal { axis: Period::System, bound: Bound::From } => "_system_from",
        SystemColumnClass::Temporal { axis: Period::System, bound: Bound::To } => "_system_to",
        SystemColumnClass::Protected(ProtectedKind::WrittenBasis) => "_rtdb_written_basis",
        SystemColumnClass::Event(EventKind::RangeEventPosition) => "_rtdb_range_event_position",
    }
}

#[allow(clippy::indexing_slicing, reason = "The loop guard bounds the period index.")]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> has_period(periods@, name@),
        out matches Some(axis) ==> periods@.contains(axis) && period_spelling(axis) == name@,
))]
pub(crate) fn period_named(periods: &[Period], name: &str) -> Option<Period> {
    let mut at = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= periods@.len(),
            forall|i: int| 0 <= i < at ==> period_spelling(#[trigger] periods@[i]) != name@,
        decreases periods@.len() - at,
    ))]
    while at < periods.len() {
        let axis = periods[at];
        if period_name(axis) == name { return Some(axis); }
        at += 1;
    }
    None
}

#[allow(clippy::indexing_slicing, reason = "The loop guard bounds the column index.")]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> has_column(columns@, name@),
        out matches Some(column) ==> columns@.contains(column) && column_spelling(column) == name@,
))]
pub(crate) fn column_named(columns: &[SystemColumn], name: &str) -> Option<SystemColumn> {
    let mut at = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= columns@.len(),
            forall|i: int| 0 <= i < at ==> column_spelling(#[trigger] columns@[i]) != name@,
        decreases columns@.len() - at,
    ))]
    while at < columns.len() {
        let column = columns[at];
        if column_name(column) == name { return Some(column); }
        at += 1;
    }
    None
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (has_column(columns@, name@) || has_period(periods@, name@)),
))]
pub(crate) fn reserved(columns: &[SystemColumn], periods: &[Period], name: &str) -> bool {
    column_named(columns, name).is_some() || period_named(periods, name).is_some()
}

/// Only the document key takes its type from the table.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match column {
        SystemColumn::Id => out is None,
        SystemColumn::Iid => out == Some(ScalarType::FixedSizeBinary(16)),
        SystemColumn::ValidFrom | SystemColumn::ValidTo | SystemColumn::SystemFrom | SystemColumn::SystemTo =>
            out matches Some(ScalarType::Timestamp { unit: TimeUnit::Microsecond, timezone: Some(zone) }) && zone@ == "UTC"@,
        SystemColumn::WrittenBasis | SystemColumn::RangeEventPosition => out == Some(ScalarType::Binary),
    },
))]
pub(crate) fn fixed_scalar(column: SystemColumn) -> Option<ScalarType> {
    match class(column) {
        SystemColumnClass::Identity(IdentityKind::Id) => None,
        SystemColumnClass::Identity(IdentityKind::Iid) => Some(ScalarType::FixedSizeBinary(16)),
        SystemColumnClass::Temporal { .. } => Some(ScalarType::Timestamp {
            unit: TimeUnit::Microsecond,
            timezone: Some("UTC".to_string()),
        }),
        SystemColumnClass::Protected(ProtectedKind::WrittenBasis)
        | SystemColumnClass::Event(EventKind::RangeEventPosition) => Some(ScalarType::Binary),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == ((class matches SystemColumnClass::Temporal { bound: Bound::To, .. }) || class is Event),
))]
pub(crate) fn nullable(class: SystemColumnClass) -> bool {
    match class {
        SystemColumnClass::Temporal { bound: Bound::To, .. } | SystemColumnClass::Event(_) => true,
        SystemColumnClass::Identity(_) | SystemColumnClass::Protected(_)
        | SystemColumnClass::Temporal { bound: Bound::From, .. } => false,
    }
}

/// Only open upper bounds and the optional range event position widen the fixed type.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires allows_null(column) ==> call_requires(widen, (ty,)),
    ensures
        allows_null(column) ==> call_ensures(widen, (ty,), out),
        !allows_null(column) ==> out == ty,
))]
pub(super) fn with_nullability<T, F: FnOnce(T) -> T>(column: SystemColumn, ty: T, widen: F) -> T {
    if nullable(class(column)) { widen(ty) } else { ty }
}
