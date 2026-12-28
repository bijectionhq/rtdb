//! Composition laws for the decisions of retained edits, closure pages, refused requests and observed versions.

use crate::{answers_w40_step, cut_w40_step};
use vstd::prelude::*;

verus! {

/// A merge takes an entry in every move while a stream has one, so it ends, and it ends only when both are empty.
proof fn a_merge_ends_with_its_streams(prior: bool, next: bool, order: i8)
    ensures
        cut_w40_step::advanced(prior, next, order) is End <==> !prior && !next,
        cut_w40_step::advanced(prior, next, order) is Gone ==> prior,
        cut_w40_step::advanced(prior, next, order) is Put ==> next,
        cut_w40_step::advanced(prior, next, order) is Both ==> prior && next,
{
}

/// A merge of the streams the other way round undoes the edit: what went comes, and what came goes.
proof fn a_merge_has_an_inverse(prior: bool, next: bool, order: i8)
    requires order != i8::MIN,
    ensures
        cut_w40_step::advanced(prior, next, order) is Gone <==> cut_w40_step::advanced(next, prior, (-order) as i8) is Put,
        cut_w40_step::advanced(prior, next, order) is Both <==> cut_w40_step::advanced(next, prior, (-order) as i8) is Both,
{
}

/// The first cut of a history never reads the one before it.
proof fn a_first_cut_stands_alone<T>(one: Option<T>, other: Option<T>)
    ensures cut_w40_step::based(false, one) == cut_w40_step::based(false, other),
{
}

/// The places that one version leaves are places of every longer row.
proof fn places_stand_in_a_longer_row(gone: Seq<usize>, length: int, longer: int)
    requires cut_w40_step::in_slots(gone, length), length <= longer,
    ensures cut_w40_step::in_slots(gone, longer),
{
}

/// A page with no versions passes only where none was to be checked.
proof fn an_unchecked_page_was_asked_nothing<E, T>(expected: Option<E>, checks: bool)
    requires answers_w40_step::met(expected, checks, None::<T>) is Unasked,
    ensures expected is None || !checks,
{
}

}
