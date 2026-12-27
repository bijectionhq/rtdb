//! Composition laws for the decisions of data blocks, value records, keeper handovers and the family directory.

use vstd::prelude::*;

verus! {

/// Every length that a block states is read back, and the first byte says how many bytes state it.
proof fn a_length_is_read_as_it_was_written(length: int)
    requires 0 <= length < 16384,
    ensures
        match block_step::stored(length) {
            (low, None) => block_step::size_of(length) == 1 && block_step::short(low) == Some(length as usize),
            (low, Some(high)) => {
                &&& block_step::size_of(length) == 2
                &&& block_step::short(low) is None
                &&& block_step::long(low, high) == Some(length as usize)
            },
        },
{
    if length >= 128 {
        assert(0 <= length / 128 < 128);
        assert((128 + length % 128) % 128 == length % 128);
        assert(length % 128 + (length / 128) * 128 == length);
    }
}

/// No run is empty: the entry after the one that begins a run begins no other.
proof fn no_run_is_empty(count: int, interval: int)
    requires 0 <= count, 1 < interval, block_step::starts(count, interval),
    ensures !block_step::starts(count + 1, interval),
{
    vstd::arithmetic::div_mod::lemma_add_mod_noop(count, 1, interval);
    vstd::arithmetic::div_mod::lemma_small_mod(1, interval as nat);
}

/// A segment that grows keeps each record that lay in it.
proof fn a_longer_segment_keeps_its_records(offset: int, size: int, shorter: int, longer: int)
    requires shorter <= longer, record_step::within(offset, size, shorter),
    ensures record_step::within(offset, size, longer),
{
}


/// A directory hides a member exactly while the attach of its fork is open.
proof fn a_member_is_hidden_only_until_its_attach(attachment: Option<bool>)
    ensures family_w30_step::standing_of(attachment) is Reserved <==> attachment == Some(false),
{
}

/// The position of a cut settles whether it has a time, so two whole cuts at one position agree on it.
proof fn a_position_settles_whether_its_cut_is_timed(position: u64, one: bool, other: bool)
    requires
        family_w30_step::whole(position, one),
        family_w30_step::whole(position, other),
    ensures one == other,
{
}

/// A preparation can begin in exactly the milliseconds of which a stamp can state some microsecond.
proof fn a_stampable_start_holds_a_microsecond(millis: int)
    ensures
        family_w30_step::stampable(millis) <==>
            (i64::MIN <= millis * 1_000 + 999 && millis * 1_000 <= i64::MAX),
{
}

/// A parent that bore a retired birth is an ancestor that the directory can account for, after it retired as well.
proof fn a_parent_that_bore_is_a_known_ancestor(own: bool, same_root: bool, reserved: bool, closed: bool, live: bool)
    requires family_w30_step::bears(own, same_root, reserved, closed),
    ensures family_w30_step::known(live, same_root, closed),
{
}

}
