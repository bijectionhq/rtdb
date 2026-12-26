//! What a waiting erase may rest on while the writer decides other members.

use crate::hold_step::*;
use vstd::prelude::*;

verus! {

/// The hold after a run of members.
pub(crate) open spec fn run(hold: EraseHold, seen: Seq<Seen>) -> EraseHold
    decreases seen.len(),
{
    if seen.len() == 0 { hold } else { next_spec(run(hold, seen.drop_last()), seen.last()) }
}

/// Whether the hold lasts at least `until`, or until an erase is decided where no time says it.
pub(crate) open spec fn lasts(hold: EraseHold, until: Option<i64>) -> bool {
    match hold {
        EraseHold::Open => false,
        EraseHold::Held { lapses_at } => until matches Some(until) && until <= lapses_at,
        EraseHold::UntilDecided => true,
    }
}

/// An erase that waits keeps its hold for its whole wait, whatever members and other waiting erases follow, until an erase
/// is decided.
proof fn no_later_member_shortens_the_hold(hold: EraseHold, until: Option<i64>, later: Seq<Seen>)
    requires forall|i: int| 0 <= i < later.len() ==> !(#[trigger] later[i] is Erased),
    ensures lasts(run(next_spec(hold, Seen::Pending { until }), later), until),
    decreases later.len(),
{
    let armed = next_spec(hold, Seen::Pending { until });
    if later.len() > 0 {
        let before = later.drop_last();
        assert forall|i: int| 0 <= i < before.len() implies !(#[trigger] before[i] is Erased) by {
            assert(before[i] == later[i]);
        }
        no_later_member_shortens_the_hold(hold, until, before);
        assert(run(armed, later) == next_spec(run(armed, before), later.last()));
        assert(!(later[later.len() - 1] is Erased));
    }
}

/// A decided erase opens the path again, so a hold that no time ends does not outlast it.
proof fn a_decided_erase_ends_every_hold(hold: EraseHold)
    ensures next_spec(hold, Seen::Erased) is Open,
{
}

/// No member closes the path by itself: without a waiting erase it stays open.
proof fn only_a_waiting_erase_holds(seen: Seen)
    ensures next_spec(EraseHold::Open, seen) is Open <==> !(seen is Pending),
{
}

}
