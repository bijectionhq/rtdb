//! Composition laws for the decisions that the production callers use.

use crate::slab_step::{self as slab, State};
use crate::transition_w30_step::{self as transition, HoldState};
use crate::wal_driver_step::{self as wal, Phase};
use crate::zonemap_step::{self as zone, End};
use vstd::arithmetic::mul::{lemma_mul_inequality, lemma_mul_is_distributive_add_other_way};
use vstd::prelude::*;

verus! {

/// A driver that takes an append has no I/O to follow, and one that has I/O takes none.
fn an_append_never_meets_running_io(phase: Phase) {
    let gate = wal::append_gate(phase);
    let next = wal::follow_up(phase);
    let transfer = wal::transfer_of(phase);
    assert(gate is Open ==> next is Refuse && transfer is None);
    assert(transfer is Some ==> gate is Busy);
}

/// A written page that rests is whole. So a group reaches its sync only with every byte written.
fn a_write_rests_only_on_a_whole_page(in_flight: bool, transferred: usize, n: usize, page: usize) {
    if let Some(total) = wal::moved(in_flight, transferred, n, page) {
        let next = wal::progress(Phase::Writing, n, total, page);
        assert(next is Rest ==> total == page);
    }
}

/// No header is admitted with the count of a page behind its group.
fn a_page_behind_its_group_is_no_header(pages: usize, payload: usize, limit: usize) {
    let left = wal::pages_left(pages, pages);
    let stands = wal::header_stands(true, left, payload, limit);
    assert(!stands);
}

/// The pages of a group lie one behind the other.
proof fn pages_are_adjacent(cursor: int, index: int, page: int)
    ensures wal::place(cursor, index + 1, page) == wal::place(cursor, index, page) + page,
{
    lemma_mul_is_distributive_add_other_way(page, index, 1);
}

/// Two buffers of a slab share no byte.
proof fn buffers_are_apart(base: int, index: int, other: int, stride: int, size: int)
    requires index < other, 0 <= size <= stride,
    ensures slab::begins(base, index, stride) + size <= slab::begins(base, other, stride),
{
    lemma_mul_inequality(index + 1, other, stride);
    lemma_mul_is_distributive_add_other_way(stride, index, 1);
}

/// The next checkout of a slot ends every lease on the one before, whatever happens to the slot.
fn a_checkout_expires_the_lease_before_it(own: bool, asked: u64, state: State) {
    if let Some(held) = slab::next_generation(asked) {
        let found = slab::judge(own, held, asked, state);
        let back = slab::gives_back(own, held, asked, state);
        assert(found is Stale);
        assert(!back);
    }
}

/// A value that the query asks for is never in a block that its extrema rule out.
fn no_matching_value_is_pruned(min: i64, max: i64, low: i64, high: i64, value: i64)
    requires min <= value <= max, low <= value <= high,
{
    let lower = zone::end_of(low < max, low == max, true);
    let upper = zone::end_of(min < high, min == high, true);
    let both = zone::meets(lower, upper, low <= high);
    let above = zone::meets(lower, End::Free, true);
    let below = zone::meets(End::Free, upper, true);
    assert(both && above && below);
}

/// An open end that rules a block out does so with its own literal at the extremum as well.
fn a_strict_bound_prunes_no_less(max: i64, low: i64) {
    let closed = zone::end_of(low < max, low == max, true);
    let open = zone::end_of(low < max, low == max, false);
    assert(zone::excludes(closed) ==> zone::excludes(open));
}

proof fn a_word_of_the_union_covers_the_row(any: u64, row: u64, clearance: u64)
    ensures (any | row) & !clearance == 0 ==> row & !clearance == 0,
{
    assert((any | row) & !clearance == 0 ==> row & !clearance == 0) by (bit_vector);
}

/// A clearance for the union of the labels is one for each row. So a fast block needs no check of its rows.
fn a_fast_block_clears_each_row(any: [u64; 4], row: [u64; 4], clearance: [u64; 4]) {
    let whole = zone::union_labels(&any, &row);
    let fast = zone::covers(&whole, &clearance);
    let one = zone::covers(&row, &clearance);
    proof {
        a_word_of_the_union_covers_the_row(any@[0], row@[0], clearance@[0]);
        a_word_of_the_union_covers_the_row(any@[1], row@[1], clearance@[1]);
        a_word_of_the_union_covers_the_row(any@[2], row@[2], clearance@[2]);
        a_word_of_the_union_covers_the_row(any@[3], row@[3], clearance@[3]);
    }
    assert(fast ==> one);
}

/// The observation that ends a hold closes it for each later one, whatever clock that one reads.
proof fn a_hold_ends_once(expired: bool, bounded: bool, held: bool, later: bool)
    requires transition::hold(true, expired, bounded, held) is JustExpired,
    ensures !expired, transition::hold(true, true, bounded, later) is Closed,
{
}

/// A seal that grants a fork can be read up to its own position.
fn a_fork_can_read_its_seal(state: HoldState, seal: u64) {
    let forkable = transition::is_forkable(state);
    let read = transition::admits_read(state, seal, seal);
    let ended = transition::ends_hold(state);
    assert(forkable ==> read && !ended);
}

/// An order that holds a birth is never told that its slot is unused.
fn a_birth_is_never_replayed_as_unused(retired: bool, live: bool, fresh: bool) {
    let slot = transition::replay_slot(retired, live, true, fresh);
    assert(!(slot is Vacant));
}

/// A writer has one successor.
fn an_epoch_has_one_successor(epoch: u64, one: u64, other: u64) {
    let first = transition::succeeds(true, epoch, one);
    let second = transition::succeeds(true, epoch, other);
    assert(first && second ==> one == other);
}

/// A closure of a slot that nothing used, and that expired, keeps its target only if its order had a key.
fn an_unadmitted_fork_has_no_birth(born: bool, expired: bool, vacant: bool, keyed: bool) {
    let unadmitted = transition::is_unadmitted(born, expired);
    let stands = transition::vacancy_stands(vacant, born, keyed);
    assert(unadmitted && stands ==> (vacant <==> keyed));
}

} // verus!
