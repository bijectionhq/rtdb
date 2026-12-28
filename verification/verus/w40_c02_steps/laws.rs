//! Composition laws for the reads of a hosted database, the readings and pages of a series, the writers of a table and the
//! admission of a reply.

use vstd::prelude::*;

use crate::{
    database_w40_step as database, range_w40_step as range, read_admission_w40_step as admission, series_axis::Method,
    series_query_w40_step as query, series_w40_step as pages, typed_tables_w40_step as tables,
};

verus! {

/// Keeping one more feed never passes the limit, however often it is done.
proof fn idle_feeds_stay_within_their_limit(held: int, most: int)
    requires 0 <= held <= most,
    ensures held <= database::kept(held, most) <= most, database::kept(most, most) == most,
{
}

/// The cells of a reading fit one basis, so a reader never has to choose between two.
proof fn a_reading_has_one_basis(
    method: Method, at: int, gap: int, value: query::Cell, one: int, other: int, before: query::Cell, after: query::Cell,
)
    requires
        query::reads(method, at, gap, value, one, before, after),
        query::reads(method, at, gap, value, other, before, after),
    ensures one == other,
{
}

/// A longer gap refuses no reading that a shorter one admits.
proof fn a_longer_gap_keeps_every_reading(
    method: Method, at: int, gap: int, longer: int, value: query::Cell, basis: int, before: query::Cell, after: query::Cell,
)
    requires gap <= longer, query::reads(method, at, gap, value, basis, before, after),
    ensures query::reads(method, at, longer, value, basis, before, after),
{
}

/// What answers a measure of a pane is never an instant, and a count of samples that found one also passes where none may be.
proof fn a_positive_count_is_a_natural_one(cell: query::Cell)
    requires query::fitting(query::Wants::Positive, cell),
    ensures query::fitting(query::Wants::Natural, cell), query::fitting(query::Wants::Number, cell),
{
}

/// After a full page the rest of a value lies on the rest of its pages, so a load that reads each page once reads it all.
proof fn a_page_leaves_a_paged_rest(length: int, count: int)
    requires 0 < length, pages::paged(length, count),
    ensures
        0 < count,
        pages::paged(length - pages::part(length), count - 1),
{
}

/// A value has one number of pages.
proof fn a_value_has_one_page_count(length: int, one: int, other: int)
    requires 0 <= length, pages::paged(length, one), pages::paged(length, other),
    ensures one == other,
{
}

/// An instant that a window and a run share is shared by every wider window.
proof fn a_wider_window_keeps_what_is_shared(window: (i64, i64), wider: (i64, i64), at: int)
    requires wider.0 <= window.0, window.1 <= wider.1, range::holds(window, at),
    ensures range::holds(wider, at),
{
}

/// The typed storage of the engine is not one of the tables that only the engine writes, and its schema is typed. So the
/// check of an untyped write has to ask for both.
proof fn typed_storage_is_held_back_by_its_schema(engine: bool, application: bool)
    ensures
        !tables::engine_only(engine, true, true, false),
        tables::typed(true, application),
        !tables::untyped_allowed(tables::engine_only(engine, true, true, false), tables::typed(true, application)),
{
}

/// A page that stands on a speculative head stands on no durable basis.
proof fn a_speculative_basis_is_no_durable_one(head: Option<u64>, evidence: bool, position: u64)
    requires admission::based(true, head, evidence, position),
    ensures !admission::based(false, head, evidence, position), !evidence,
{
}

/// Two cursors that go on at one cut tell one time.
proof fn a_cut_has_one_stamp(position: u64, time: i64, other: i64)
    ensures
        admission::stamp(position, time) == admission::stamp(position, other) <==> (position == 0 || time == other),
{
}

}
