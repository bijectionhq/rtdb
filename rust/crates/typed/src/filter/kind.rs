//! Which kinds of value a test may compare, and the fault of one that may not. The Verus area is `filter_meaning`.
//!
//! The canonical order puts values of two kinds in an order that says nothing about either, so a test over two kinds is
//! refused where a filter is admitted. Evaluation does not ask, and the replay of a decision evaluates no filter.
//! A null operand has no kind and faults no test. A null within a list or a struct is a fault, as no row stores one.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The kind of a column, of a list item or of an operand.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, PartialEq, Eq)]
#[cfg_attr(verus_keep_ghost, derive(Structural))]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug))]
pub enum Kind {
    Bool,
    Int64,
    Float64,
    Utf8,
    Binary,
    Timestamp,
    Id,
    Vector,
    Point,
    List,
    Struct,
    Decimal,
    Geometry,
}

/// Why a test over a column cannot be meant.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
pub enum Fault {
    Operand { wants: Kind, given: Kind },
    Item { wants: Kind, given: Kind },
    /// A containment test over a column that is no list.
    NoList(Kind),
    /// A prefix test over a column whose values are neither text nor bytes.
    NoPrefix(Kind),
    /// A range test over a column whose values have no order of their own.
    NoOrder(Kind),
    NoSpatial(Kind),
    /// A vector of another length than the column's.
    Length { wants: u16, given: usize },
    /// A struct with a field that its type does not declare.
    UnknownField,
    /// A struct without a field that its type requires.
    MissingField,
    /// A null item of a list, or a null field of a struct. A row omits such a field.
    NullWithin,
    /// A geometry in other bytes than the ones that a column stores.
    NotCanonical,
}

#[cfg(verus_keep_ghost)]
verus! {

/// `leaf::compare` orders integers and decimals of any scale as numbers.
pub open spec fn exact_number(kind: Kind) -> bool { kind is Int64 || kind is Decimal }

pub open spec fn comparable(column: Kind, operand: Kind) -> bool {
    column == operand || exact_number(column) && exact_number(operand)
}

/// The canonical order puts two values of these kinds in an order that serves equality alone.
pub open spec fn unordered(kind: Kind) -> bool {
    kind is Vector || kind is Point || kind is List || kind is Struct || kind is Geometry
}

/// The kind that `meaning::starts_with` takes as a prefix of a `column` value.
pub open spec fn prefix_kind(column: Kind) -> Option<Kind> {
    match column {
        Kind::Utf8 => Some(Kind::Utf8),
        Kind::Binary | Kind::Id => Some(Kind::Binary),
        _ => None,
    }
}

}

/// Whether the canonical order of a `column` value and an `operand` says how they compare.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == comparable(column, operand)))]
fn compares(column: Kind, operand: Kind) -> bool {
    match (column, operand) {
        (Kind::Int64, Kind::Decimal) | (Kind::Decimal, Kind::Int64) => true,
        _ => column == operand,
    }
}

/// The fault of an operand that a value of kind `wants` is compared with.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (if given is Some && !comparable(wants, given->0) { Some(Fault::Operand { wants, given: given->0 }) } else { None }),
))]
pub(super) fn compared(wants: Kind, given: Option<Kind>) -> Option<Fault> {
    match given {
        Some(given) => if compares(wants, given) { None } else { Some(Fault::Operand { wants, given }) },
        None => None,
    }
}

/// The fault of a bound that a value of kind `wants` is ranged by.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    unordered(wants) ==> out == Some(Fault::NoOrder(wants)),
    !unordered(wants) ==> out
        == (if given is Some && !comparable(wants, given->0) { Some(Fault::Operand { wants, given: given->0 }) } else { None }),
))]
pub(super) fn ranged(wants: Kind, given: Option<Kind>) -> Option<Fault> {
    match wants {
        Kind::Vector | Kind::Point | Kind::List | Kind::Struct | Kind::Geometry => Some(Fault::NoOrder(wants)),
        _ => compared(wants, given),
    }
}

/// The fault of an operand that the items of a list, each of kind `wants`, are compared with.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (if given is Some && !comparable(wants, given->0) { Some(Fault::Item { wants, given: given->0 }) } else { None }),
))]
pub(super) fn contained(wants: Kind, given: Option<Kind>) -> Option<Fault> {
    match given {
        Some(given) => if compares(wants, given) { None } else { Some(Fault::Item { wants, given }) },
        None => None,
    }
}

/// The fault of an item in a list operand. Two lists compare by the canonical order of their items, which orders an
/// integer and a decimal by kind.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> given == Some(wants),
    given is None ==> out == Some(Fault::NullWithin),
    given is Some && given->0 != wants ==> out == Some(Fault::Item { wants, given: given->0 }),
))]
pub(super) fn listed(wants: Kind, given: Option<Kind>) -> Option<Fault> {
    match given {
        Some(given) => if wants == given { None } else { Some(Fault::Item { wants, given }) },
        None => Some(Fault::NullWithin),
    }
}

/// The fault of a vector of `given` components beside a column of vectors of `wants`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (if given as int == wants as int { None } else { Some(Fault::Length { wants, given }) }),
))]
pub(super) fn measured(wants: u16, given: usize) -> Option<Fault> {
    if given == wants as usize { None } else { Some(Fault::Length { wants, given }) }
}

/// The fault of one field name of a struct type or of a struct operand. `declared` holds the kind of the type's field and
/// whether a row may omit it, and `given` the kind of the operand's, none within for a null.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match (declared, given) {
        (None, None) => None,
        (None, Some(_)) => Some(Fault::UnknownField),
        (Some(field), None) => if field.1 { None } else { Some(Fault::MissingField) },
        (Some(field), Some(given)) => if given is None {
            Some(Fault::NullWithin)
        } else if given->0 != field.0 {
            Some(Fault::Item { wants: field.0, given: given->0 })
        } else {
            None
        },
    },
))]
pub(super) fn fielded(declared: Option<(Kind, bool)>, given: Option<Option<Kind>>) -> Option<Fault> {
    match (declared, given) {
        (None, None) => None,
        (None, Some(_)) => Some(Fault::UnknownField),
        (Some((_, nullable)), None) => if nullable { None } else { Some(Fault::MissingField) },
        (Some((wants, _)), Some(given)) => listed(wants, given),
    }
}

/// The fault of a prefix of a `column` value.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match prefix_kind(column) {
        None => Some(Fault::NoPrefix(column)),
        Some(wants) => if given is Some && given->0 != wants { Some(Fault::Operand { wants, given: given->0 }) } else { None },
    },
))]
pub(super) fn begun(column: Kind, given: Option<Kind>) -> Option<Fault> {
    let wants = match column {
        Kind::Utf8 => Kind::Utf8,
        Kind::Binary | Kind::Id => Kind::Binary,
        _ => return Some(Fault::NoPrefix(column)),
    };
    match given {
        Some(given) => if given == wants { None } else { Some(Fault::Operand { wants, given }) },
        None => None,
    }
}
