//! Which form a subquery, an IN list and a quantified comparison take in the plan, and which rows a ROW constructor names.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// How an IN list is planned.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Listed {
    /// As one comparison for each candidate, joined by OR.
    Compared,
    /// As a list of keys that a scan looks up.
    Points,
    /// As a table of candidates that the needle is marked against.
    Table,
}

/// What a call named `row` was given that it does not take.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Modified { Nothing, Function, Argument }

/// What one type of a compared array adds to the type of its elements.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Leg { Element, Nothing, Refused }

/// The clauses that a call may have after or around its arguments.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Clauses {
    pub(super) over: bool,
    pub(super) filter: bool,
    pub(super) within_group: bool,
    pub(super) null_treatment: bool,
    pub(super) distinct: bool,
    pub(super) units: bool,
    pub(super) order_by: bool,
}

/// What an ANY over a parameter must be for a scan to look its elements up as keys.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Lookup {
    pub(super) all: bool,
    pub(super) equality: bool,
    pub(super) parameter: bool,
    /// The needle is the `_id` column.
    pub(super) key: bool,
    /// The type of the needle is one that a key index holds.
    pub(super) indexed: bool,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The call has a clause that belongs to an aggregate or a window function.
pub(super) open spec fn as_function(clauses: Clauses) -> bool {
    clauses.over || clauses.filter || clauses.within_group || clauses.null_treatment
}

/// The call has a word that changes how its arguments are read.
pub(super) open spec fn on_arguments(clauses: Clauses) -> bool {
    clauses.distinct || clauses.units || clauses.order_by
}

}

/// Whether one column, one element or one argument stands where exactly one is taken.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> count == 1))]
pub(super) fn is_single(count: usize) -> bool {
    count == 1
}

/// How a list of `count` candidates is planned. `constructed` says that one of them is a ROW, `key` that the needle is the
/// `_id` column, and `constant` that every candidate is a literal or a parameter.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Compared <==> count <= 8 && !constructed,
    out is Points <==> (count > 8 || constructed) && key && constant,
))]
pub(super) fn listed(count: usize, constructed: bool, key: bool, constant: bool) -> Listed {
    if count <= 8 && !constructed {
        Listed::Compared
    } else if key && constant {
        Listed::Points
    } else {
        Listed::Table
    }
}

/// Whether the needle stands once beside the whole list. A volatile one has one value for all candidates.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    points ==> out,
    !points ==> out == (count > 1 && volatile),
))]
pub(super) fn stands_once(points: bool, count: usize, volatile: bool) -> bool {
    points || (count > 1 && volatile)
}

/// Whether a candidate up to this one is known to equal the needle. `equal` is the answer for this one, if it is known.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> !matched && equal != Some(true)))]
pub(super) fn matched_by(matched: bool, equal: Option<bool>) -> bool {
    match equal {
        Some(equal) => matched || equal,
        None => matched,
    }
}

/// Whether the equalities of a list are written out: no candidate has a subquery of its own, and for one of them a table of
/// candidates would not compare as its equality does.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> !plain || !differs))]
pub(super) fn writes_out(plain: bool, differs: bool) -> bool {
    plain && differs
}

/// Whether a scalar subquery is joined once. One that reads its outer row is applied for each row.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> scalar && arguments == 0))]
pub(super) fn joins_once(scalar: bool, arguments: usize) -> bool {
    scalar && arguments == 0
}

/// Whether a call is a ROW constructor: its name is the one word `row`, without quotes.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> parts != 1 || quoted || !row))]
pub(super) fn constructs_row(parts: usize, quoted: bool, row: bool) -> bool {
    parts == 1 && !quoted && row
}

/// The first kind of clause that a ROW constructor was given and does not take.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Function <==> as_function(clauses),
    out is Argument <==> !as_function(clauses) && on_arguments(clauses),
))]
pub(super) fn modified(clauses: Clauses) -> Modified {
    if clauses.over || clauses.filter || clauses.within_group || clauses.null_treatment {
        Modified::Function
    } else if clauses.distinct || clauses.units || clauses.order_by {
        Modified::Argument
    } else {
        Modified::Nothing
    }
}

/// Whether `needle = ANY (parameter)` is a lookup of keys.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out ==> lookup.equality && lookup.parameter && lookup.key && lookup.indexed,
    lookup.all ==> !out,
    !out ==> lookup.all || !lookup.equality || !lookup.parameter || !lookup.key || !lookup.indexed,
))]
pub(super) fn looks_up(lookup: Lookup) -> bool {
    !lookup.all && lookup.equality && lookup.parameter && lookup.key && lookup.indexed
}

/// What one type of an array adds. An array that is NULL has no elements, and a type that is no list is refused.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Element <==> list,
    out is Refused <==> !list && !null,
))]
pub(super) fn leg_of(list: bool, null: bool) -> Leg {
    if list {
        Leg::Element
    } else if null {
        Leg::Nothing
    } else {
        Leg::Refused
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn in_list_expansion_stops_at_eight_or_a_row_constructor() {
    assert_eq!(listed(8, false, true, true), Listed::Compared);
    assert_eq!(listed(9, false, true, true), Listed::Points);
    assert_eq!(listed(9, false, true, false), Listed::Table);
    assert_eq!(listed(8, true, false, true), Listed::Table);
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (volatile || !same_needle),
))]
pub(super) fn varies_per_candidate(volatile: bool, same_needle: bool) -> bool {
    volatile || !same_needle
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if count == 1 { first } else { None },
))]
pub(super) fn sole<T>(count: usize, first: Option<T>) -> Option<T> {
    if is_single(count) { first } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match modifier {
        Modified::Nothing => None,
        Modified::Function => Some("ROW constructor does not accept function modifiers"),
        Modified::Argument => Some("ROW constructor does not accept argument modifiers"),
    },
))]
pub(super) fn row_issue(modifier: Modified) -> Option<&'static str> {
    match modifier {
        Modified::Function => Some("ROW constructor does not accept function modifiers"),
        Modified::Argument => Some("ROW constructor does not accept argument modifiers"),
        Modified::Nothing => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if element is Some || null { Ok(element) } else { Err(()) },
))]
pub(super) fn array_leg<T>(element: Option<T>, null: bool) -> Result<Option<T>, ()> {
    match leg_of(element.is_some(), null) {
        Leg::Element => Ok(element),
        Leg::Nothing => Ok(None),
        Leg::Refused => Err(()),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires same_type ==> call_requires(compare, ()),
    ensures
        !same_type ==> out is None,
        same_type ==> call_ensures(compare, (), out),
))]
pub(super) fn literal_equality<F: FnOnce() -> Option<bool>>(same_type: bool, compare: F) -> Option<bool> {
    if same_type { compare() } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match key { Ok(value) => Some(value), Err(_) => None },
))]
pub(super) fn comparable_key<T, E>(key: Result<T, E>) -> Option<T> {
    match key {
        Ok(value) => Some(value),
        Err(_) => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if many { pull_many } else { pull },
))]
pub(super) fn pull_kind<T>(many: bool, pull: T, pull_many: T) -> T {
    if many { pull_many } else { pull }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires constant is None ==> call_requires(column, ()),
    ensures
        constant matches Some(value) ==> out == value,
        constant is None ==> call_ensures(column, (), out),
))]
pub(super) fn written_needle<T, F: FnOnce() -> T>(constant: Option<T>, column: F) -> T {
    match constant {
        Some(value) => value,
        None => column(),
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn scalar_comparisons_and_rows_keep_unknown_distinct_from_false() {
    assert_eq!(literal_equality(false, || Some(false)), None);
    assert_eq!(literal_equality(true, || Some(false)), Some(false));
    assert_eq!(comparable_key::<_, u8>(Ok(7)), Some(7));
    assert_eq!(comparable_key::<u8, _>(Err(9)), None);
    assert_eq!(written_needle(Some(1), || 2), 1);
    assert_eq!(written_needle(None, || 2), 2);
    assert_eq!(array_leg::<u8>(None, true), Ok(None));
    assert_eq!(array_leg::<u8>(None, false), Err(()));
    assert_eq!(sole(2, Some(1)), None);
    assert_eq!(pull_kind(true, 1, 2), 2);
    assert!(varies_per_candidate(false, false));
    assert!(row_issue(Modified::Argument).is_some());
}
