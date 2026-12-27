// Who may ask another pool for dues, and how many (`rtdb_cell::maintenance::asked_step`): what `Seats::arm_asked_dues` and
// `AskedWindows::take` rely on. `RTDB.Erase.AskedDues` states what the queue keeps.
use crate::asked_step::{Asker, closes_hold, may_ask, take};
use vstd::prelude::*;

verus! {

/// The pool that a database left may ask for that database, and one that it never left may not while the database lives.
pub fn only_the_pool_it_left_asks_for_a_living_database(departed: bool) {
    let out = may_ask(Asker::Itself { departed, ended: false });
    assert(out == departed);
}

/// The writer of a fork asks as the fork: its pool holds the fork's head, and the fork is of the target's family.
pub fn the_writer_of_a_fork_asks_only_for_its_family(family: bool) {
    let out = may_ask(Asker::Relative { held: true, family });
    assert(out == family);
}

/// A birth asks as the parent. The child has no head, so a request made for the child is refused.
pub fn a_birth_asks_as_the_parent_and_never_as_the_child(family: bool) {
    let parent = may_ask(Asker::Relative { held: true, family: true });
    let child = may_ask(Asker::Relative { held: false, family });
    assert(parent && !child);
}

/// The issuer of a hold has another issuer's close armed only while that one's instance stands.
pub fn a_hold_is_closed_only_while_its_instance_stands(stands: bool) {
    let out = closes_hold(Asker::Relative { held: true, family: true }, stands);
    assert(out == stands);
}

/// Two requests in one window have at most the share between them.
pub fn two_requests_share_one_window(now: u64, first: u32, second: u32) {
    let one = take(None, now, first);
    if let Some(window) = one {
        assert(window.works == first);
        let two = take(Some(window), window.since, second);
        if let Some(both) = two {
            assert(both.works == first + second);
            assert(both.works <= 16_384);
        }
    }
}

}
