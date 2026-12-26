//! What a database gets of a node that others use too. Each law runs the shipped functions, one after the other.

use vstd::prelude::*;

use rtdb_value::{coord::DatabaseId, tally::a_key_leaves};

use crate::{fair_share::{Places, lacks, occupied, return_place, take_place}, shares::MemoryShares, slots::{RequestSlots, reserved}};

verus! {

/// A refusal or a grant followed by its return restores the count and the holder's membership.
pub(crate) fn a_place_comes_back(entry: Option<Places>, limit: usize) -> (out: (bool, Option<Places>))
    ensures
        out.0 <==> occupied(entry) < limit,
        occupied(out.1) == occupied(entry),
        out.1 is None <==> entry is None,
{
    match take_place(entry, limit) {
        None => (false, entry),
        Some(grant) => (true, return_place(grant)),
    }
}

// LAW FAIR-SHARES-1. While only the reserve is left, who has their share is refused and who lacks some of it gets the slot. A node
// that was full and got one slot back is such a node.
pub(crate) fn the_last_slot_goes_to_who_lacks_a_share(slots: &mut RequestSlots, rich: DatabaseId, poor: DatabaseId) -> (out: (bool, bool))
    requires
        old(slots).sound(),
        old(slots).taken() < old(slots).all() <= old(slots).taken() + reserved(old(slots).all()),
        !old(slots).below_share(rich),
        old(slots).below_share(poor),
    ensures
        out == (false, true),
        final(slots).holds(rich) == old(slots).holds(rich),
        final(slots).holds(poor) == old(slots).holds(poor) + 1,
{
    assert(slots.owes(rich) >= 0);
    let first = slots.take(rich).is_ok();
    let second = slots.take(poor).is_ok();
    (first, second)
}

// LAW FAIR-SHARES-2. A slot that is taken and given back leaves everyone with what they had.
pub(crate) fn a_slot_comes_back(slots: &mut RequestSlots, database: DatabaseId)
    requires old(slots).sound(),
    ensures
        final(slots).sound(),
        final(slots).taken() == old(slots).taken(),
        forall|other: DatabaseId| #[trigger] final(slots).holds(other) == old(slots).holds(other),
{
    if slots.take(database).is_ok() {
        slots.give_back(database);
    }
}

// LAW FAIR-SHARES-3. What a database takes above its share leaves every other open one the rest of its own: the next one gets up
// to its whole share, and both fit in the memory.
pub(crate) fn a_burst_leaves_the_others_their_shares(
    shares: &mut MemoryShares, busy: DatabaseId, other: DatabaseId, burst: u64, bytes: u64, limit: u64,
) -> (out: (bool, bool))
    requires
        old(shares).sound(),
        busy != other,
        old(shares).members().contains_key(other),
        burst > 0,
        old(shares).holds(busy) + burst > old(shares).part(limit),
        old(shares).holds(other) + bytes <= old(shares).part(limit),
    ensures
        out.0 ==> out.1 && final(shares).taken() <= limit,
{
    let ghost before = *shares;
    let first = shares.take(busy, burst, limit, 0);
    if !first { return (false, false); }
    proof {
        let short = lacks(before.members(), before.map(), busy, before.part(limit) as u64);
        a_key_leaves(short, other);
        assert(short.contains_key(other));
        assert(before.map().remove(busy).contains_key(other) == shares.map().remove(busy).contains_key(other));
        assert(before.map().contains_key(other) ==> before.map().remove(busy)[other] == before.map()[other]);
        assert(shares.map().contains_key(other) ==> shares.map().remove(busy)[other] == shares.map()[other]);
        assert(shares.holds(other) == before.holds(other));
    }
    let second = shares.take(other, bytes, limit, 0);
    (true, second)
}

// LAW FAIR-SHARES-4. Memory that is taken and given back leaves everyone with what they had.
pub(crate) fn memory_comes_back(shares: &mut MemoryShares, database: DatabaseId, bytes: u64, limit: u64, budget_used: u64)
    requires old(shares).sound(),
    ensures
        final(shares).sound(),
        final(shares).taken() == old(shares).taken(),
        final(shares).holds(database) == old(shares).holds(database),
        final(shares).moves_only(*old(shares), database),
{
    if shares.take(database, bytes, limit, budget_used) {
        shares.give_back(database, bytes);
    }
}

}
