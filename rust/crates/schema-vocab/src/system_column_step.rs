//! Closed column vocabulary and the policies induced by each class.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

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

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (column || period),
))]
pub(crate) fn reserved(column: bool, period: bool) -> bool {
    column || period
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
