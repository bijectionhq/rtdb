//! Composition laws for the decisions used by the six production callers.

use crate::{credit_step, keyring_step, probe_step, router_maintenance_step, run_index_step};
use vstd::prelude::*;

verus! {

/// Two blocks that follow each other hold the rows of both, and lie in every file that holds the second.
proof fn blocks_that_abut_hold_the_rows_of_both(start: int, middle: int, end: int, first: int, second: int, length: int)
    requires
        run_index_step::within(start, middle, length),
        run_index_step::within(middle, end, length),
        middle - start == run_index_step::block_bytes(first),
        end - middle == run_index_step::block_bytes(second),
    ensures
        run_index_step::within(start, end, length),
        end - start == run_index_step::block_bytes(first + second),
{
}

/// Smaller components fit the same reservation, including both decoded inventories.
proof fn a_shorter_prefix_needs_no_more_room(
    d: int, t: int, n: int, p: int, directory: int, topology: int, nodes: int, pages: int, reserved: int,
)
    requires d <= directory, t <= topology, n <= nodes, p <= pages,
        run_index_step::prefix_room(directory, topology, nodes, pages) <= reserved,
    ensures run_index_step::prefix_room(d, t, n, p) <= reserved,
{
}

/// A fault that names no text goes off at every key, and one that names a whole key goes off at that key.
proof fn a_key_mentions_nothing_and_itself(key: Seq<u8>)
    ensures
        probe_step::mentioned(key, Seq::<u8>::empty()),
        probe_step::mentioned(key, key),
{
    assert(probe_step::stands_at(key, Seq::<u8>::empty(), 0));
    assert(probe_step::stands_at(key, key, 0));
}

/// A fault that goes off at a directory goes off at every key under it.
proof fn a_longer_key_still_mentions(key: Seq<u8>, rest: Seq<u8>, needle: Seq<u8>)
    requires probe_step::mentioned(key, needle),
    ensures probe_step::mentioned(key + rest, needle),
{
    let at = choose|at: int| #[trigger] probe_step::stands_at(key, needle, at);
    assert forall|i: int| 0 <= i < needle.len() implies (key + rest)[at + i] == #[trigger] needle[i] by {
        assert(key[at + i] == needle[i]);
    }
    assert(probe_step::stands_at(key + rest, needle, at));
}

/// The order in which a probe adds up its counts does not change the sum.
proof fn counts_add_up_in_any_order(total: int, one: int, other: int)
    requires 0 <= total, 0 <= one, 0 <= other,
    ensures
        probe_step::plus(probe_step::plus(total, one), other) == probe_step::plus(probe_step::plus(total, other), one),
{
}

/// A name of a keyring stays in its own segment of the path.
proof fn a_keyring_name_holds_no_separator(name: Seq<u8>, i: int)
    requires keyring_step::segment(name), 0 <= i < name.len(),
    ensures name[i] != 47, name[i] != 0,
{
    assert(keyring_step::plain(name[i]));
}

/// The 32 hexadecimal digits of an id always name a keyring.
proof fn an_id_names_a_keyring(name: Seq<u8>)
    requires
        name.len() == 32,
        forall|i: int| 0 <= i < name.len() ==>
            (48 <= #[trigger] name[i] && name[i] <= 57) || (97 <= name[i] && name[i] <= 102),
    ensures keyring_step::segment(name),
{
    assert forall|i: int| 0 <= i < name.len() implies keyring_step::plain(#[trigger] name[i]) by {
    }
}

/// The bound of a wait doubles with each try until it stands.
proof fn a_wait_doubles_until_it_stands(attempt: int)
    requires 0 <= attempt,
    ensures
        attempt < 7 ==> keyring_step::bound(attempt + 1) == 2 * keyring_step::bound(attempt),
        attempt >= 7 ==> keyring_step::bound(attempt + 1) == keyring_step::bound(attempt),
{
}

/// A vector that lacks no room for some elements lacks it for no fewer, and has at least that much left.
proof fn a_vector_with_room_takes_fewer(length: int, capacity: int, more: int, fewer: int)
    requires !credit_step::short(length, capacity, more), 0 <= fewer <= more,
    ensures
        !credit_step::short(length, capacity, fewer),
        credit_step::less(capacity, length) >= more,
{
}

/// A credit without chunks gives back all of its slack.
proof fn a_credit_without_chunks_always_settles(slack: int)
    requires 0 <= slack,
    ensures credit_step::gives_back(slack, 0), credit_step::less(slack, slack) == 0,
{
}

/// A floor that rises brings back no activation that was lost.
proof fn a_lost_activation_stays_lost(written: int, floor_time: int, later: int, at: int, floor: int, raised: int)
    requires
        router_maintenance_step::below_floor(written, floor_time, at, floor),
        floor_time <= later,
        floor <= raised,
    ensures router_maintenance_step::below_floor(written, later, at, raised),
{
}

/// The charge of a place stops where the counts of a probe do.
proof fn charges_and_counts_stop_at_one_end(one: int, other: int)
    ensures router_maintenance_step::capped(one + other) == probe_step::plus(one, other),
{
}

}
