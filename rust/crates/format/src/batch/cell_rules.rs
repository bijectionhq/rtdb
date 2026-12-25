//! What the copy of a put column decides over the types of its cells.
//!
//! The copy walks from a cell of a stored document to the values in it. Here stands which types it walks into, which two
//! cells may be one, which stored cell is whole, and when a column may be handed on as it lies instead of being copied.
//! `verification/verus/cell_rules` mounts this file.

#![allow(unexpected_cfgs)]

use rtdb_columnar::column_type::ColumnKind;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// How a cell of a type is walked.
#[derive(Clone, Copy, PartialEq, Eq)]
#[cfg_attr(verus_keep_ghost, derive(Structural))]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Walk {
    /// Into the leg that the row names.
    Union,
    /// Into the run that holds the row.
    Runs,
    List,
    FixedList,
    Map,
    Struct,
    /// It has columns below it that the walk does not enter. It is copied whole, between equal types.
    Closed,
    Leaf,
}

/// What a stored cell says of itself.
#[derive(Clone, Copy, PartialEq, Eq)]
#[cfg_attr(verus_keep_ghost, derive(Structural))]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Whole {
    Yes,
    No,
    /// As far as the values below it are.
    AsItsValues(Walk),
}

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn walk_spec(kind: ColumnKind) -> Walk {
    match kind {
        ColumnKind::Union { dense: true } => Walk::Union,
        ColumnKind::RunEnds(_) => Walk::Runs,
        ColumnKind::List => Walk::List,
        ColumnKind::FixedSizeList(_) => Walk::FixedList,
        ColumnKind::Map { .. } => Walk::Map,
        ColumnKind::Struct => Walk::Struct,
        ColumnKind::Union { dense: false } | ColumnKind::LargeList | ColumnKind::ListView | ColumnKind::LargeListView
            | ColumnKind::Dictionary(_) => Walk::Closed,
        ColumnKind::Null | ColumnKind::Boolean | ColumnKind::Int8 | ColumnKind::Int16 | ColumnKind::Int32
            | ColumnKind::Int64 | ColumnKind::UInt8 | ColumnKind::UInt16 | ColumnKind::UInt32
            | ColumnKind::UInt64 | ColumnKind::Float16 | ColumnKind::Float32 | ColumnKind::Float64
            | ColumnKind::Timestamp { .. } | ColumnKind::Date32 | ColumnKind::Date64
            | ColumnKind::Time32(_) | ColumnKind::Time64(_) | ColumnKind::Duration(_)
            | ColumnKind::Interval(_) | ColumnKind::Binary | ColumnKind::FixedSizeBinary(_)
            | ColumnKind::LargeBinary | ColumnKind::BinaryView | ColumnKind::Utf8
            | ColumnKind::LargeUtf8 | ColumnKind::Utf8View | ColumnKind::Decimal32(..)
            | ColumnKind::Decimal64(..) | ColumnKind::Decimal128(..) | ColumnKind::Decimal256(..) => Walk::Leaf,
    }
}

/// The cells of a list, a map and a struct are compared value by value, and those of any other type only between equal types.
pub open spec fn by_values(walk: Walk) -> bool {
    walk is List || walk is FixedList || walk is Map || walk is Struct
}

/// Whether a null above a column can hide a row of the column that has a place of its own.
pub open spec fn hides(walk: Walk) -> bool { walk is Struct || walk is FixedList }

pub open spec fn apart(names: Seq<&[u8]>, count: int) -> bool {
    forall|a: int, b: int| 0 <= a < b < count ==> (#[trigger] names[a])@ != (#[trigger] names[b])@
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == walk_spec(kind)))]
pub fn walk_of(kind: ColumnKind) -> Walk {
    match kind {
        ColumnKind::Union { dense: true } => Walk::Union,
        ColumnKind::RunEnds(_) => Walk::Runs,
        ColumnKind::List => Walk::List,
        ColumnKind::FixedSizeList(_) => Walk::FixedList,
        ColumnKind::Map { .. } => Walk::Map,
        ColumnKind::Struct => Walk::Struct,
        ColumnKind::Union { dense: false } | ColumnKind::LargeList | ColumnKind::ListView | ColumnKind::LargeListView
            | ColumnKind::Dictionary(_) => Walk::Closed,
        ColumnKind::Null | ColumnKind::Boolean | ColumnKind::Int8 | ColumnKind::Int16 | ColumnKind::Int32
            | ColumnKind::Int64 | ColumnKind::UInt8 | ColumnKind::UInt16 | ColumnKind::UInt32
            | ColumnKind::UInt64 | ColumnKind::Float16 | ColumnKind::Float32 | ColumnKind::Float64
            | ColumnKind::Timestamp { .. } | ColumnKind::Date32 | ColumnKind::Date64
            | ColumnKind::Time32(_) | ColumnKind::Time64(_) | ColumnKind::Duration(_)
            | ColumnKind::Interval(_) | ColumnKind::Binary | ColumnKind::FixedSizeBinary(_)
            | ColumnKind::LargeBinary | ColumnKind::BinaryView | ColumnKind::Utf8
            | ColumnKind::LargeUtf8 | ColumnKind::Utf8View | ColumnKind::Decimal32(..)
            | ColumnKind::Decimal64(..) | ColumnKind::Decimal128(..) | ColumnKind::Decimal256(..) => Walk::Leaf,
    }
}

/// Whether a cell of the one type may stand for a cell of the other. `equal`: Arrow has the two types as equal.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> a == b && (equal || by_values(walk_spec(a)))))]
pub fn cells_meet(a: ColumnKind, b: ColumnKind, equal: bool) -> bool {
    a == b && (equal || matches!(walk_of(a), Walk::List | Walk::FixedList | Walk::Map | Walk::Struct))
}

/// Whether a stored cell is whole. `bottom`: the column may be one that no value has.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    kind is Null ==> out == if nullable || bottom { Whole::Yes } else { Whole::No },
    !(kind is Null) && null ==> out is Yes,
    !(kind is Null) && !null ==> out == Whole::AsItsValues(walk_spec(kind)),
))]
pub fn whole_cell(kind: ColumnKind, null: bool, nullable: bool, bottom: bool) -> Whole {
    if matches!(kind, ColumnKind::Null) { return if nullable || bottom { Whole::Yes } else { Whole::No }; }
    if null { Whole::Yes } else { Whole::AsItsValues(walk_of(kind)) }
}

/// Whether a column may be handed on as it lies, as far as its own type goes, and whether a null may then hide rows of the
/// columns below it. `masked`: a null above may hide rows of this column. `nulls`: the column has nulls itself.
/// `None` where it is copied: the copy may give a hidden row another leg, and no other type lies as a copy would write it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> walk is Runs || walk is Closed || (walk is Union && masked),
    out matches Some(below) ==> (below <==> hides(walk) && (masked || nulls)),
))]
pub fn as_it_lies(walk: Walk, masked: bool, nulls: bool) -> Option<bool> {
    match walk {
        Walk::Runs | Walk::Closed => None,
        Walk::Union => if masked { None } else { Some(false) },
        Walk::Struct | Walk::FixedList => Some(masked || nulls),
        Walk::List | Walk::Map | Walk::Leaf => Some(false),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> a@ == b@))]
fn one_name(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() { return false; }
    let mut at = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant at <= a@.len(), a@.len() == b@.len(), forall|before: int| 0 <= before < at ==> a@[before] == b@[before],
        decreases a@.len() - at,
    ))]
    while at < a.len() {
        if a[at] != b[at] { return false; }
        at += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(a@ =~= b@); }
    true
}

/// Whether no two legs of a union have one name. A cell is copied to its leg by the name.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> apart(names@, names@.len() as int)))]
pub fn names_apart(names: &[&[u8]]) -> bool {
    let mut at = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant at <= names@.len(), apart(names@, at as int),
        decreases names@.len() - at,
    ))]
    while at < names.len() {
        let mut before = 0usize;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                at < names@.len(), before <= at, apart(names@, at as int),
                forall|a: int| 0 <= a < before ==> (#[trigger] names@[a])@ != names@[at as int]@,
            decreases at - before,
        ))]
        while before < at {
            if one_name(names[before], names[at]) { return false; }
            before += 1;
        }
        at += 1;
    }
    true
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_union_below_a_null_is_never_handed_on_as_it_lies() {
        assert_eq!(as_it_lies(Walk::Struct, false, true).and_then(|below| as_it_lies(Walk::Union, below, false)), None);
        assert_eq!(as_it_lies(Walk::List, false, true).and_then(|below| as_it_lies(Walk::Union, below, false)), Some(false));
        assert_eq!(as_it_lies(walk_of(ColumnKind::LargeList), false, false), None);
    }

    #[test]
    fn two_legs_with_one_name_are_found() {
        assert!(names_apart(&[b"a", b"ab", b"b"]));
        assert!(!names_apart(&[b"a", b"b", b"a"]));
    }
}
