//! Composition laws for the decisions used by the six production callers.

use vstd::prelude::*;

verus! {

/// Every value of an arena starts at an address in which no bit of its mask is set.
proof fn a_place_is_aligned(address: u64, mask: u64)
    requires address + mask <= u64::MAX,
    ensures (arena_step::moved_up(address as int, mask as int) as u64) & mask == 0,
{
    let top = (address + mask) as u64;
    assert(top & mask <= top) by (bit_vector);
    assert(sub(top, top & mask) & mask == 0) by (bit_vector);
    assert(arena_step::moved_up(address as int, mask as int) as u64 == sub(top, top & mask));
}

/// A value starts behind the bytes that are in use, so no two values of a chunk overlap.
proof fn a_value_lies_behind_the_used_bytes(base: usize, used: usize, mask: usize, size: usize, capacity: usize)
    requires arena_step::placed(base as int, used as int, mask as int, size as int, capacity as int) is Some,
    ensures arena_step::placed(base as int, used as int, mask as int, size as int, capacity as int)->Some_0.0 >= used,
{
    let top = (base + used + mask) as u64;
    let low = mask as u64;
    assert(top & low <= low) by (bit_vector);
}

/// The timer fires exactly when the sweep finds its entry due.
proof fn the_timer_fires_when_the_sweep_is_due(now: int, at: int)
    ensures owner_step::micros_between(now, at) == 0 <==> owner_step::due_at(at, now),
{
}

/// A sweep never waits for keepers whose clock is not behind the local one.
proof fn keepers_ahead_hold_nothing_back(next: Option<i64>, through: i64, now: i64)
    requires now <= through,
    ensures !owner_step::held_back(next, through, now),
{
}

/// A walk that goes on from one key came from one key.
proof fn a_walk_goes_on_from_one_key(one: Seq<u8>, other: Seq<u8>)
    requires owner_step::next_key(one) == owner_step::next_key(other),
    ensures one == other,
{
    assert(one =~= owner_step::next_key(one).drop_last());
    assert(other =~= owner_step::next_key(other).drop_last());
}



/// One entry more costs its own bytes.
proof fn one_entry_adds_its_bytes(count: int, entry: int)
    ensures grouped_step::entries_bytes(count + 1, entry) == grouped_step::entries_bytes(count, entry) + entry,
{
    assert((count + 1) * entry == count * entry + entry) by (nonlinear_arith);
}

/// Each input changes the count of its group.
proof fn an_input_changes_the_count(count: i64)
    ensures grouped_step::count_after(count) != count, i64::MIN <= grouped_step::count_after(count) <= i64::MAX,
{
}

/// There is one specification of the current version.
proof fn the_current_specification_is_one(one: Seq<u8>, other: Seq<u8>)
    requires ordered_step::current(one), ordered_step::current(other),
    ensures one == other,
{
    assert(one =~= other);
}

/// A trouble that was long enough to be told is told as long as it lasts.
proof fn a_told_trouble_stays_told(says: refused_open_step::Says, early: u128, late: u128, within: u128)
    requires early <= late, refused_open_step::told(says, Some(early), within),
    ensures refused_open_step::told(says, Some(late), within),
{
}

}
