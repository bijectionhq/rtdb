//! What a request may do with a column that it names, and which group values name one group of a total.
//!
//! A reader takes a column that is not there for one whose values are all null, and orders values that have no order by bytes
//! that say nothing. So a request that names a column is held against the definition here, before it is read. `query.rs`
//! looks each name up and brings what the definition says of it.
//!
//! The Verus area is `query_names`.

#![allow(unexpected_cfgs)]
#![allow(clippy::ptr_arg, reason = "The contracts speak of the vectors that a caller made.")]

use crate::filter::kind::Kind;
#[cfg(verus_keep_ghost)]
use crate::filter::kind::unordered;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a request does with a column.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Use {
    /// It shows it.
    Shown,
    /// It makes one group of the rows with one value.
    Grouped,
    /// It asks for the least or the greatest value.
    Extreme,
    /// It adds the values up.
    Summed,
    /// It ranks by the distance to a vector of this length.
    Nearest(usize),
    /// It measures distances from the column's value.
    Origin,
}

/// What the definition says of a column.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) struct Held {
    pub kind: Kind,
    /// The length of its vectors, or 0 where it holds none.
    pub(crate) dims: u16,
}

/// A group value beside the column that it is a value of.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Given {
    Null,
    NotANumber,
    /// Another value of the column's type.
    Value,
    /// It is no value of that column, or the column is not declared.
    Foreign,
}

/// Why group values name no group.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Misgrouped {
    Unfit,
    /// An address keeps the bits of a NaN, so the rows that hold a NaN lie in several groups.
    NotANumber,
}

#[cfg(verus_keep_ghost)]
verus! {
/// Values of the kind have a key whose bytes order as they do. A decimal compares by value, and its key would tell scales apart.
pub(crate) open spec fn has_key(kind: Kind) -> bool { !unordered(kind) && !(kind is Decimal) }

/// The column is declared, and its values can be used so.
pub(crate) open spec fn served(name: (Use, Option<Held>)) -> bool {
    name.1 matches Some(held) && match name.0 {
        Use::Shown => true,
        Use::Grouped | Use::Extreme => has_key(held.kind),
        Use::Summed => held.kind is Int64 || held.kind is Float64,
        Use::Nearest(len) => held.kind is Vector && held.dims == len,
        Use::Origin => held.kind is Point || held.kind is Geometry,
    }
}

/// A row can hold the value, in a column that is nullable or not.
pub(crate) open spec fn holdable(given: (Given, bool)) -> bool {
    match given.0 {
        Given::Null => given.1,
        Given::Foreign => false,
        Given::NotANumber | Given::Value => true,
    }
}

/// Rows with these values lie in one group, whose address they make: a value for each column that groups the total.
pub(crate) open spec fn one_group(given: Seq<(Given, bool)>, values: int, columns: int) -> bool {
    &&& values == columns && given.len() == columns
    &&& forall|i: int| 0 <= i < given.len() ==> holdable(#[trigger] given[i]) && !(given[i].0 is NotANumber)
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == has_key(kind)))]
pub(crate) fn keyed(kind: Kind) -> bool {
    !matches!(kind, Kind::Vector | Kind::Point | Kind::List | Kind::Struct | Kind::Geometry | Kind::Decimal)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == served((asked, held))))]
fn serves(asked: Use, held: Option<Held>) -> bool {
    let Some(held) = held else { return false };
    match asked {
        Use::Shown => true,
        Use::Grouped | Use::Extreme => keyed(held.kind),
        Use::Summed => matches!(held.kind, Kind::Int64 | Kind::Float64),
        Use::Nearest(len) => matches!(held.kind, Kind::Vector) && held.dims as usize == len,
        Use::Origin => matches!(held.kind, Kind::Point | Kind::Geometry),
    }
}

/// The first name that the request may not use so. None where the definition holds all of them.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match out {
        None => forall|i: int| 0 <= i < asked@.len() ==> served(#[trigger] asked@[i]),
        Some(at) => {
            &&& at < asked@.len() && !served(asked@[at as int])
            &&& forall|i: int| 0 <= i < at ==> served(#[trigger] asked@[i])
        },
    },
))]
pub(super) fn first_unserved(asked: &Vec<(Use, Option<Held>)>) -> Option<usize> {
    let mut at = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= asked@.len(),
            forall|i: int| 0 <= i < at ==> served(#[trigger] asked@[i]),
        decreases asked@.len() - at,
    ))]
    while at < asked.len() {
        let (used, held) = asked[at];
        if !serves(used, held) { return Some(at); }
        at += 1;
    }
    None
}

/// Why the values name no group of a total, or none where they name one. `given` holds each value and whether its column is
/// nullable, as far as `values` and `columns` go side by side.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None == one_group(given@, values as int, columns as int),
        out == Some(Misgrouped::NotANumber) ==> exists|i: int| 0 <= i < given@.len() && (#[trigger] given@[i]).0 is NotANumber,
))]
pub(super) fn misgrouped(given: &Vec<(Given, bool)>, values: usize, columns: usize) -> Option<Misgrouped> {
    if values != columns || given.len() != columns { return Some(Misgrouped::Unfit); }
    let mut nan: Option<usize> = None;
    let mut at = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= given@.len(),
            forall|i: int| 0 <= i < at ==> holdable(#[trigger] given@[i]),
            nan matches Some(found) ==> found < at && given@[found as int].0 is NotANumber,
            nan is None ==> forall|i: int| 0 <= i < at ==> !((#[trigger] given@[i]).0 is NotANumber),
        decreases given@.len() - at,
    ))]
    while at < given.len() {
        let (value, nullable) = given[at];
        match value {
            Given::Foreign => return Some(Misgrouped::Unfit),
            Given::Null => if !nullable { return Some(Misgrouped::Unfit); },
            Given::NotANumber => nan = Some(at),
            Given::Value => {}
        }
        at += 1;
    }
    if nan.is_some() { Some(Misgrouped::NotANumber) } else { None }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    fn held(kind: Kind) -> Option<Held> { Some(Held { kind, dims: if kind == Kind::Vector { 3 } else { 0 } }) }

    #[test]
    fn a_column_serves_the_uses_that_its_values_have() {
        for (asked, kind, fits) in [
            (Use::Shown, Kind::Geometry, true),
            (Use::Grouped, Kind::Id, true),
            (Use::Grouped, Kind::Decimal, false),
            (Use::Extreme, Kind::Utf8, true),
            (Use::Extreme, Kind::List, false),
            (Use::Summed, Kind::Float64, true),
            (Use::Summed, Kind::Decimal, false),
            (Use::Nearest(3), Kind::Vector, true),
            (Use::Nearest(2), Kind::Vector, false),
            (Use::Origin, Kind::Point, true),
            (Use::Origin, Kind::Geometry, true),
            (Use::Origin, Kind::Utf8, false),
        ] {
            assert_eq!(first_unserved(&vec![(asked, held(kind))]), (!fits).then_some(0), "{kind:?}");
        }
        assert_eq!(first_unserved(&vec![(Use::Shown, held(Kind::Bool)), (Use::Shown, None), (Use::Shown, None)]), Some(1));
        assert_eq!(first_unserved(&Vec::new()), None);
    }

    #[test]
    fn group_values_name_one_group() {
        let value = (Given::Value, false);
        assert_eq!(misgrouped(&vec![value, (Given::Null, true)], 2, 2), None);
        assert_eq!(misgrouped(&Vec::new(), 0, 0), None);
        assert_eq!(misgrouped(&vec![value], 1, 2), Some(Misgrouped::Unfit));
        assert_eq!(misgrouped(&vec![value], 2, 1), Some(Misgrouped::Unfit));
        assert_eq!(misgrouped(&vec![(Given::Null, false)], 1, 1), Some(Misgrouped::Unfit));
        assert_eq!(misgrouped(&vec![(Given::NotANumber, false), value], 2, 2), Some(Misgrouped::NotANumber));
        assert_eq!(misgrouped(&vec![(Given::NotANumber, false), (Given::Foreign, true)], 2, 2), Some(Misgrouped::Unfit));
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out is Null) == null,
    (out is Foreign) == (!null && !admitted),
    (out is NotANumber) == (!null && admitted && nan),
    (out is Value) == (!null && admitted && !nan),
))]
pub(super) fn group_input(null: bool, admitted: bool, nan: bool) -> Given {
    if null { Given::Null }
    else if !admitted { Given::Foreign }
    else if nan { Given::NotANumber }
    else { Given::Value }
}
