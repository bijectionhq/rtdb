//! What a state that is only changed by the fold of one record guarantees to the writer, a replay and a follower.

use crate::owed::{Erase, OwedErase, folded, follows, position};
use vstd::prelude::*;

verus! {

/// What the fold reads of one erase record and of the head before it.
pub struct Recorded<T> {
    pub at: u64,
    pub before: Option<u64>,
    pub what: T,
}

/// What is held once all of `records` are folded over `held`, in their order.
#[verifier::opaque]
pub open spec fn run<T>(held: Option<Erase<T>>, records: Seq<Recorded<T>>) -> Option<Erase<T>>
    decreases records.len(),
{
    if records.len() == 0 {
        held
    } else {
        let record = records.last();
        folded(run(held, records.drop_last()), record.at, record.before, record.what)
    }
}

/// A run folded in two parts is the run folded whole, so the size of the writer's groups and the place where a replay
/// stopped and went on do not show.
proof fn two_parts_are_the_whole<T>(held: Option<Erase<T>>, first: Seq<Recorded<T>>, rest: Seq<Recorded<T>>)
    ensures run(held, first + rest) == run(run(held, first), rest),
    decreases rest.len(),
{
    reveal(run);
    if rest.len() == 0 {
        assert(first + rest =~= first);
    } else {
        assert((first + rest).drop_last() =~= first + rest.drop_last());
        assert((first + rest).last() == rest.last());
        two_parts_are_the_whole(held, first, rest.drop_last());
    }
}

/// The same record a second time is refused and changes nothing.
fn a_record_is_folded_once<T>(owed: &mut OwedErase<T>, at: u64, before: Option<u64>, first: T, again: T) {
    owed.apply(at, before, first);
    let ghost held = owed.held();
    let taken = owed.apply(at, before, again);
    assert(!taken);
    assert(owed.held() == held);
}

/// Of two records in order, the second names the first, whatever the state held before.
fn the_next_erase_names_the_one_before<T>(owed: &mut OwedErase<T>, first: Recorded<T>, second: Recorded<T>)
    requires follows(old(owed).held(), first.at), first.at < second.at,
    ensures
        position(final(owed).held()) == Some(second.at),
        final(owed).held()->0.after == Some(first.at),
        final(owed).held()->0.before == second.before,
{
    owed.apply(first.at, first.before, first.what);
    owed.apply(second.at, second.before, second.what);
}

}
