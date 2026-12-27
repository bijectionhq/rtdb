//! Composition laws for the decisions of retained edits, restore chains, closure pages, refused requests and observed versions.

use crate::{answers_w40_step, blob_http_w40_step, closure_w40_step, cut_w40_step, evidenced_w40_step};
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

/// Two pages of a walk go back twice, so no walk comes to a marker again.
proof fn a_walk_never_returns(from: u64, next: u64, last: u64, entries: (usize, usize), limit: usize, told: (evidenced_w40_step::Told, evidenced_w40_step::Told))
    requires
        evidenced_w40_step::after_page(from, entries.0, limit, told.0) == evidenced_w40_step::Walked::On(next),
        evidenced_w40_step::after_page(next, entries.1, limit, told.1) == evidenced_w40_step::Walked::On(last),
    ensures last < next < from,
{
}

/// A visit that owes another pass owes it to its end, whatever its later pages prove.
proof fn an_owed_pass_stays_owed(prefix: Option<bool>, unchanged: bool, later: bool)
    requires closure_w40_step::revisited(prefix, unchanged),
    ensures
        closure_w40_step::revisited(Some(closure_w40_step::revisited(prefix, unchanged)), later),
        !(closure_w40_step::ended(true, closure_w40_step::revisited(prefix, unchanged)) is Complete),
{
}

/// Only the last page of a visit completes it, and only over a prefix that was proved unchanged.
proof fn a_visit_completes_over_an_unchanged_prefix(prefix: bool, unchanged: bool, terminal: bool)
    requires closure_w40_step::ended(terminal, closure_w40_step::revisited(Some(prefix), unchanged)) is Complete,
    ensures terminal, unchanged, !prefix,
{
}

/// What leads from one count to a later one leads there by way of each count between them.
proof fn insertions_add_up(now: u64, middle: u64, then: u64, kept: usize)
    requires then < middle < now, closure_w40_step::between(now, then, kept) is Some,
    ensures
        closure_w40_step::between(now, middle, kept) is Some,
        closure_w40_step::between(middle, then, kept) is Some,
        closure_w40_step::between(now, then, kept)->0
            == closure_w40_step::between(now, middle, kept)->0 + closure_w40_step::between(middle, then, kept)->0,
{
}

/// A write that the store left open is told as neither missing nor turned away.
proof fn an_open_write_is_never_settled(status: u16)
    requires blob_http_w40_step::meant(status) is Missing || status == 503,
    ensures blob_http_w40_step::leaves_open(status),
{
}

/// A page with no versions passes only where none was to be checked.
proof fn an_unchecked_page_was_asked_nothing<E, T>(expected: Option<E>, checks: bool)
    requires answers_w40_step::met(expected, checks, None::<T>) is Unasked,
    ensures expected is None || !checks,
{
}

}
