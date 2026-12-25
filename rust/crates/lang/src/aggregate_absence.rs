//! Where an aggregate can answer NULL, so that its type says so.
//!
//! An aggregate leaves nulls out, except COUNT(*), which counts rows, and the lists, which keep them. Where nothing is left it
//! answers NULL, except a count, which is 0, and VEC_AGG over no row at all, which is the empty list. A group has a row, and
//! the one answer without grouping may have none. A FILTER may keep no row of those that there are. The Verus area is
//! `aggregate_absence`, and `aggregate_rules::shows_list` of the query operators decides a list by the same rule.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What an aggregate answers where nothing is left for it.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Leaves {
    /// COUNT and COUNT(*): the number 0.
    Zero,
    /// An aggregate over the values that are not null: NULL.
    Null,
    /// ARRAY_AGG, which keeps the nulls: NULL where it is given no row.
    NullWithoutRows,
    /// VEC_AGG, which keeps the nulls: the empty list where there is no row, and NULL where its filter keeps none of them.
    EmptyWithoutRows,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The rows of one answer: `rows` of them, of which the filter keeps `kept`, of which `values` are not null.
pub struct Counts { pub rows: nat, pub kept: nat, pub values: nat }

/// Whether an answer can have these rows.
pub open spec fn occurs(counts: Counts, grouped: bool, filtered: bool) -> bool {
    &&& counts.values <= counts.kept <= counts.rows
    &&& grouped ==> counts.rows > 0
    &&& !filtered ==> counts.kept == counts.rows
}

/// Whether the aggregate answers NULL over these rows.
pub open spec fn is_null(leaves: Leaves, counts: Counts) -> bool {
    match leaves {
        Leaves::Zero => false,
        Leaves::Null => counts.values == 0,
        Leaves::NullWithoutRows => counts.kept == 0,
        Leaves::EmptyWithoutRows => counts.kept == 0 && counts.rows > 0,
    }
}

}

/// Whether an aggregate can answer NULL: exactly where some rows make it do so.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == exists|counts: Counts| #[trigger] occurs(counts, grouped, filtered) && is_null(leaves, counts),
))]
pub fn may_be_null(leaves: Leaves, grouped: bool, filtered: bool) -> bool {
    #[cfg(verus_keep_ghost)]
    proof! {
        // No row at all, one null that is kept, and one row that the filter leaves out.
        let (none, null, left) = (Counts { rows: 0, kept: 0, values: 0 }, Counts { rows: 1, kept: 1, values: 0 }, Counts { rows: 1, kept: 0, values: 0 });
        assert(occurs(null, grouped, filtered));
        assert(occurs(none, grouped, filtered) == !grouped);
        assert(occurs(left, grouped, filtered) == filtered);
    }
    match leaves {
        Leaves::Zero => false,
        Leaves::Null => true,
        Leaves::NullWithoutRows => !grouped || filtered,
        Leaves::EmptyWithoutRows => filtered,
    }
}
