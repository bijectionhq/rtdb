//! What a filter says about the expiry of a row: a test of the expiry follows the order of the instants, and a row without
//! an expiry passes `IS NULL` alone. A read at one instant keeps the rows that live then, and the guard of a commit keeps
//! the rows that end after the read and through the commit. `Filter::matches_columns` hands its filter and its reader to
//! `selected`, and the last two functions state what that answers. `masked` answers the same `truth`.

use vstd::prelude::*;
use crate::filter::{Column, Compare, Filter};
use crate::leaf::Cell;
use crate::meaning::{connectives, one_is, one_more, selected, shows, steady, truth};
use crate::model::Value;
use crate::term::satisfies;

verus! {

/// The row ends at `end`, or never. That the reader of a row shows its expiry so is a premise about the reader.
pub open spec fn ends(row: spec_fn(Column) -> Value, end: Option<i64>) -> bool {
    row(Column::Expires) == match end { Some(end) => Value::Timestamp(end), None => Value::Null }
}

pub open spec fn tests(filter: Filter, op: Compare, at: i64) -> bool {
    filter matches Filter::Compare { column: Column::Expires, op: own, value: Value::Timestamp(own_at) } && own == op && own_at == at
}

pub proof fn a_test_follows_the_instants(filter: Filter, op: Compare, at: i64, row: spec_fn(Column) -> Value, end: Option<i64>)
    requires tests(filter, op, at), ends(row, end),
    ensures truth(filter, row) == match end { Some(end) => Some(satisfies((op, at), end)), None => None::<bool> },
{
}

pub proof fn only_a_missing_expiry_is_null(row: spec_fn(Column) -> Value, end: Option<i64>)
    requires ends(row, end),
    ensures truth(Filter::IsNull(Column::Expires), row) == Some(end is None),
{
}

/// `IS NULL OR > at` keeps exactly the rows that live at `at`.
pub proof fn a_live_term_keeps_what_lives(terms: Vec<Filter>, at: i64, row: spec_fn(Column) -> Value, end: Option<i64>)
    requires
        terms@.len() == 2, terms@[0] == Filter::IsNull(Column::Expires), tests(terms@[1], Compare::Gt, at), ends(row, end),
    ensures (truth(Filter::Or(terms), row) == Some(true)) == (end matches Some(end) ==> at < end),
{
    two(terms, row);
    only_a_missing_expiry_is_null(row, end);
    a_test_follows_the_instants(terms@[1], Compare::Gt, at, row, end);
}

/// `> from AND <= through` keeps exactly the rows that end after `from` and through `through`.
pub proof fn a_window_keeps_what_ends_in_it(
    terms: Vec<Filter>, from: i64, through: i64, row: spec_fn(Column) -> Value, end: Option<i64>,
)
    requires
        terms@.len() == 2, tests(terms@[0], Compare::Gt, from), tests(terms@[1], Compare::Le, through), ends(row, end),
    ensures (truth(Filter::And(terms), row) == Some(true)) == (end matches Some(end) && from < end <= through),
{
    two(terms, row);
    a_test_follows_the_instants(terms@[0], Compare::Gt, from, row, end);
    a_test_follows_the_instants(terms@[1], Compare::Le, through, row, end);
}

/// Two terms joined are true as their own truths say.
proof fn two(terms: Vec<Filter>, row: spec_fn(Column) -> Value)
    requires terms@.len() == 2,
    ensures
        (truth(Filter::Or(terms), row) == Some(true))
            == (truth(terms@[0], row) == Some(true) || truth(terms@[1], row) == Some(true)),
        (truth(Filter::And(terms), row) == Some(true))
            == (truth(terms@[0], row) == Some(true) && truth(terms@[1], row) == Some(true)),
{
    connectives(terms, row, 2);
    one_more(terms@, row, 2, true);
    one_more(terms@, row, 1, true);
    assert(!one_is(terms@, row, 0, true));
}

pub open spec fn live_term(filter: Filter, at: i64) -> bool {
    filter matches Filter::Or(terms) && terms@.len() == 2 && terms@[0] == Filter::IsNull(Column::Expires)
        && tests(terms@[1], Compare::Gt, at)
}

pub open spec fn ending_term(filter: Filter, from: i64, through: i64) -> bool {
    filter matches Filter::And(terms) && terms@.len() == 2 && tests(terms@[0], Compare::Gt, from)
        && tests(terms@[1], Compare::Le, through)
}

/// The evaluator keeps a row under the live term of `at` exactly where the row lives at `at`.
pub fn a_live_row_is_selected<V: Cell, R: Fn(&Column) -> V>(
    filter: &Filter, read: &R, Ghost(at): Ghost<i64>, Ghost(row): Ghost<spec_fn(Column) -> Value>,
    Ghost(end): Ghost<Option<i64>>,
) -> (out: bool)
    requires live_term(*filter, at), shows::<V, R>(*read, row), ends(row, end),
    ensures out == (end matches Some(last) ==> at < last),
{
    proof {
        assert(steady::<V, R>(*read));
        a_live_term_keeps_what_lives((*filter)->Or_0, at, row, end);
    }
    selected(filter, read)
}

/// The evaluator keeps a row under the window of a commit exactly where the row ends after `from` and through `through`.
pub fn a_row_that_ends_in_the_window_is_selected<V: Cell, R: Fn(&Column) -> V>(
    filter: &Filter, read: &R, Ghost(from): Ghost<i64>, Ghost(through): Ghost<i64>,
    Ghost(row): Ghost<spec_fn(Column) -> Value>, Ghost(end): Ghost<Option<i64>>,
) -> (out: bool)
    requires ending_term(*filter, from, through), shows::<V, R>(*read, row), ends(row, end),
    ensures out == (end matches Some(last) && from < last <= through),
{
    proof {
        assert(steady::<V, R>(*read));
        a_window_keeps_what_ends_in_it((*filter)->And_0, from, through, row, end);
    }
    selected(filter, read)
}

}
