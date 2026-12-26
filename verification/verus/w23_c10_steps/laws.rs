//! Laws over the steps of spatial joins, token keys, member ranks, batch times, index entries and point reads of history.

use std::cmp::Ordering;

use crate::{asked::{self, Evidence}, encoding_step, entity_history_step, rank_step, token_keys_step};
use vstd::prelude::*;

verus! {

fn a_live_time_settles_the_search(time: i64, requested: i64) {
    let answer = asked::after_live(Some(time), requested);
    assert(answer == Some(time == requested));
}

fn a_row_of_the_segments_settles_the_search(time: Option<i64>, requested: i64) {
    let live = asked::after_live(None, requested);
    let answer = asked::after_segments(Evidence::Row(time), requested);
    let file = asked::after_files(Evidence::Row(time), requested);
    assert(live is None);
    assert(answer == Some(time == Some(requested)));
    assert(answer == Some(file));
}

fn only_absence_reaches_an_older_file(requested: i64) {
    let missed = asked::after_segments(Evidence::Missing, requested);
    let malformed = asked::after_segments(Evidence::Row(None), requested);
    let absent = asked::after_files(Evidence::Missing, requested);
    assert(missed is None && malformed == Some(false) && !absent);
}

/// A walk that met an absent key reads nothing more and keeps the key that it stood at.
proof fn an_absent_key_ends_a_walk<K>(walk: token_keys_step::Walk<K>, next: u64)
    ensures
        token_keys_step::following(token_keys_step::taken(walk, next, None).number, token_keys_step::taken(walk, next, None).open) is None,
        token_keys_step::taken(walk, next, None).key == walk.key,
{
}

/// A walk only moves on, so the number that it ends at is one that later walks may start from.
proof fn a_walk_never_goes_back<K>(walk: token_keys_step::Walk<K>, next: u64, found: Option<K>)
    requires token_keys_step::following(walk.number, walk.open) == Some(next as int),
    ensures token_keys_step::taken(walk, next, found).number >= walk.number,
{
}

/// Two members agree on which of them comes first, whichever is asked.
proof fn a_place_does_not_depend_on_who_asks(priority: Ordering, score: Ordering, key: Ordering)
    ensures
        rank_step::placed(rank_step::flipped(priority), rank_step::flipped(score), rank_step::flipped(key))
            == rank_step::flipped(rank_step::placed(priority, score, key)),
{
}

/// Every draw is a share of the whole that is neither nothing nor all of it, so its logarithm is a number below 0.
proof fn every_draw_is_a_proper_share(bits: u64)
    ensures 0 < rank_step::draw(bits as int) < rank_step::draw(u64::MAX as int) + 1,
{
}

/// A greater score never draws less.
proof fn a_draw_grows_with_its_score(one: u64, other: u64)
    requires one <= other,
    ensures rank_step::draw(one as int) <= rank_step::draw(other as int),
{
}



/// The expiry that a writer puts behind the fields of a payload is found where the fields end.
proof fn an_expiry_is_found_behind_its_fields(fields: nat, expires: bool)
    ensures encoding_step::tail_at(fields + encoding_step::expiry_bytes(expires), expires) == Some(fields as int),
{
}

/// Every time but the last is told as it was stored, so no two of them are told alike.
proof fn an_expiry_is_told_as_it_was_stored(one: i64, other: i64)
    requires encoding_step::told_expiry(one) == encoding_step::told_expiry(other),
    ensures one == other,
{
}

/// More versions or longer keys never take less.
proof fn more_versions_never_take_less(rows: nat, more: nat, key_bytes: nat, longer: nat)
    requires rows <= more, key_bytes <= longer,
    ensures
        entity_history_step::versions_take(rows as int, key_bytes as int)
            <= entity_history_step::versions_take(more as int, longer as int),
{
}

/// A charge that grew covers the need, and what it held before.
proof fn a_grown_charge_covers_the_need(held: usize, needed: usize)
    requires needed > held,
    ensures
        entity_history_step::grown_to(held as int, needed as int) >= needed,
        held <= entity_history_step::grown_to(held as int, needed as int) <= usize::MAX,
{
}

}
