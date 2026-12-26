//! Composition laws for the decisions used by the six production callers.

use crate::{certificate_step, merge_step, process_step, query_step, sql_time_step, vectorized_filter_step};
use vstd::prelude::*;

verus! {

/// A history candidate cannot cross epochs or acquire a time absent from the certificate.
fn owner_progress_is_not_an_unsigned_time(epoch: u64, stated_epoch: u64, stated: Option<i64>, candidate: u64) {
    let absent = certificate_step::owner_history(epoch, None, stated_epoch, stated, candidate);
    let zero = certificate_step::owner_history(epoch, Some(0), stated_epoch, stated, candidate);
    assert(absent == Some(candidate) <==> (epoch == stated_epoch && stated is None));
    assert(zero == Some(candidate) <==> (epoch == stated_epoch && stated == Some(0)));
    assert(!(absent is Some && zero is Some));
}

/// Both cursors of a continuing page bind this cut and retain their distinct positions.
fn strict_scan_handoff(before: u64, after: u64, prior_cut: bool, next_cut: bool) {
    let tokens = certificate_step::scan_tokens(Some((prior_cut, before)), Some((next_cut, after)));
    assert(tokens is Some <==> (prior_cut && next_cut));
    assert(tokens matches Some(pair) ==> pair == (Some(before), Some(after)));
    let next = certificate_step::scan_next(false, false, false, Some(after));
    assert(next == Ok(Some(after)));
}

/// Among real inherited cuts, the signed endpoint is exactly the one that admits an exact read.
proof fn exact_birth_is_the_last_inherited_cut(position: u64, stated: Option<i64>, through: u64, signed: i64)
    ensures
        certificate_step::at_birth(position, stated, through, signed) <==> (
            position > 0 && certificate_step::within_birth(position, stated, through, signed) && position == through
        ),
        (position > 0 && certificate_step::within_birth(position, stated, through, signed)
            && !certificate_step::at_birth(position, stated, through, signed)) <==> (0 < position < through),
{
}

/// The birth record signs no time for an earlier position.
proof fn inherited_time_is_free_only_below_birth(position: u64, through: u64, signed: i64)
    requires position > 0,
    ensures
        certificate_step::within_birth(position, None, through, signed) <==> position < through,
        position < through ==> (forall|stated: Option<i64>|
            #[trigger] certificate_step::within_birth(position, stated, through, signed)),
{
}

proof fn inherited_page_never_stands_at_the_origin(position: u64, after: u64, frame: bool, sealed: bool)
    requires certificate_step::above(position, after), after > 0,
    ensures !certificate_step::origin(position, frame, sealed),
{
}

proof fn origin_carries_bare_evidence(position: u64, frame: bool, sealed: bool)
    requires certificate_step::origin(position, frame, sealed),
    ensures
        certificate_step::bare(false, frame, sealed),
        forall|after: u64| #[trigger] certificate_step::above(position, after) ==> after == 0,
{
}

proof fn join_gains_known_rows_on_one_side_only(left: bool, right: bool)
    ensures
        !(vectorized_filter_step::needs_known(left, right) && vectorized_filter_step::needs_known(right, left)),
        (vectorized_filter_step::needs_known(left, right) || vectorized_filter_step::needs_known(right, left))
            <==> vectorized_filter_step::bit(left) != vectorized_filter_step::bit(right),
{
}

proof fn pages_admitted_in_turn_fit_together(used: usize, limit: usize, first: usize, second: usize)
    requires
        merge_step::room(used, limit, first),
        merge_step::room((used + first) as usize, limit, second),
    ensures
        used + first + second <= limit,
        merge_step::room(used, limit, second),
{
}

proof fn several_tasks_are_never_one(tasks: usize, most: usize)
    requires merge_step::several(tasks, most),
    ensures tasks != 1, most >= 2, !merge_step::several(tasks, 1),
{
}

proof fn digits_split_at_any_place(bytes: Seq<u8>, at: int)
    requires 0 <= at <= bytes.len(),
    ensures
        sql_time_step::digits_only(bytes) <==> (
            sql_time_step::digits_only(bytes.subrange(0, at)) && sql_time_step::digits_only(bytes.subrange(at, bytes.len() as int))
        ),
{
    let head = bytes.subrange(0, at);
    let tail = bytes.subrange(at, bytes.len() as int);
    if sql_time_step::digits_only(bytes) {
        assert forall|i: int| 0 <= i < head.len() implies 48 <= #[trigger] head[i] <= 57 by {
            assert(head[i] == bytes[i]);
        }
        assert forall|i: int| 0 <= i < tail.len() implies 48 <= #[trigger] tail[i] <= 57 by {
            assert(tail[i] == bytes[at + i]);
        }
    }
    if sql_time_step::digits_only(head) && sql_time_step::digits_only(tail) {
        assert forall|i: int| 0 <= i < bytes.len() implies 48 <= #[trigger] bytes[i] <= 57 by {
            if i < at {
                assert(bytes[i] == head[i]);
            } else {
                assert(bytes[i] == tail[i - at]);
            }
        }
    }
}

proof fn stated_limits_keep_their_order(small: int, large: int, limit: int)
    requires small <= large,
    ensures
        process_step::least(small, limit) <= process_step::least(large, limit) <= limit,
        process_step::least(process_step::least(small, limit), limit) == process_step::least(small, limit),
{
}

proof fn right_operand_excludes_its_own_precedence(precedence: u8, minimum: u8)
    requires query_step::binds(precedence, minimum), precedence < u8::MAX,
    ensures
        !query_step::binds(precedence, (precedence + 1) as u8),
        query_step::binds((precedence + 1) as u8, minimum),
{
}

proof fn a_plain_axis_is_the_only_one(all: bool, portion: bool, system: bool)
    ensures query_step::plain_axis(all, portion, system) <==> (all, portion, system) == (false, false, false),
{
}

}
