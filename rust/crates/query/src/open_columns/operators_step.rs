//! Which input of a join is built, which rows a limit leaves, and which operators count or compute what they return.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether an operator reports for itself. One below another is reported by that one, and a system scan opens its own report.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !(inside || system),
))]
pub(super) fn reports_itself(inside: bool, system: bool) -> bool {
    !inside && !system
}

/// Whether the opening of a plan reserves the state of its root. A `let` reserves its own.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (asked && !binds),
))]
pub(super) fn reserves_state(asked: bool, binds: bool) -> bool {
    asked && !binds
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Reference {
    Shared,
    OtherName,
    CompareRelation,
}

/// Reference identity is sufficient. Distinct bindings need both name and relation equality.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Shared <==> shared,
    out is OtherName <==> (!shared && !named),
    out is CompareRelation <==> (!shared && named),
))]
pub(super) fn reference_step(shared: bool, named: bool) -> Reference {
    if shared { Reference::Shared } else if named { Reference::CompareRelation } else { Reference::OtherName }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn separate_bindings_with_the_same_name_need_a_relation_check() {
    assert!(matches!(reference_step(true, true), Reference::Shared));
    assert!(matches!(reference_step(false, false), Reference::OtherName));
    assert!(matches!(reference_step(false, true), Reference::CompareRelation));
}

/// Whether the keys of an order are computed into columns of their own first.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> (keys == 0 || supported),
))]
pub(super) fn computes_keys(keys: usize, supported: bool) -> bool {
    keys > 0 && !supported
}

/// Which side of a join the plan has chosen to build: whether the sides are swapped. `None` where the row counts decide,
/// as they do for every join that is not inner.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> (inner && build_left is Some),
        out is Some ==> build_left == Some(!out->Some_0),
))]
pub(super) fn planned_swap(build_left: Option<bool>, inner: bool) -> Option<bool> {
    match build_left { Some(left) if inner => Some(!left), Some(_) | None => None }
}

/// The input that a join builds and the one that probes it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.0 as int + out.1 as int == 1,
        swapped <==> out.0 == 1,
))]
pub(super) fn sides(swapped: bool) -> (usize, usize) {
    if swapped { (1, 0) } else { (0, 1) }
}

/// Whether an aggregate only counts the rows of its input.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (star && !argument && !filter && !distinct && ordered_by == 0),
))]
pub(super) fn counts_rows(star: bool, argument: bool, filter: bool, distinct: bool, ordered_by: usize) -> bool {
    star && !argument && !filter && !distinct && ordered_by == 0
}

/// Whether the input under an aggregate may give the number of its rows and no row.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (groups == 0 && aggregates > 0 && supports_count && all_count),
))]
pub(super) fn needs_count_alone(groups: usize, aggregates: usize, supports_count: bool, all_count: bool) -> bool {
    groups == 0 && aggregates > 0 && supports_count && all_count
}

/// The column id after the greatest one. `None` where there is none.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(id) ==> (id as int == greatest as int + 1),
        out is None ==> greatest == u32::MAX,
))]
pub(super) fn id_after(greatest: u32) -> Option<u32> {
    if greatest < u32::MAX { Some(greatest + 1) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out >= one, out >= other, out == one || out == other,
))]
pub(super) fn greater_id(one: u32, other: u32) -> u32 {
    if one >= other { one } else { other }
}

/// Whether a limit leaves no row at all.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (offset == 0 && count == Some(0u64)),
))]
pub(super) fn is_empty_limit(offset: u64, count: Option<u64>) -> bool {
    offset == 0 && match count { Some(count) => count == 0, None => false }
}

/// The rows that are left of a sorted prefix after `offset` of them.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        offset <= prefix ==> out as int + offset as int == prefix as int,
        offset > prefix ==> out == 0,
))]
pub(super) fn rows_after(prefix: u64, offset: u64) -> u64 {
    if offset <= prefix { prefix - offset } else { 0 }
}

/// The bound of an operator's state with one more part. `None` past the memory that an address reaches.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(sum) ==> (sum as int == bound as int + part as int),
        out is None ==> (bound as int + part as int > usize::MAX as int),
))]
pub(super) fn state_with(bound: usize, part: usize) -> Option<usize> {
    bound.checked_add(part)
}

/// Whether a set reads each row of both inputs and drops none.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (union && all),
))]
pub(super) fn keeps_duplicates(union: bool, all: bool) -> bool {
    union && all
}
