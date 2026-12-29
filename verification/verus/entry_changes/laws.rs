//! What an index holds of a version after its put and the later edits of its row.

use crate::entry_changes::{count, count_is_held, instant_of_time, net, Change};
use crate::valid_coverage::{held, separate};
use vstd::prelude::*;

verus! {

/// A version from its put on. `lives[n]` is what it shows after `n` edits, and `written[n]` is what the index was given then.
pub(crate) struct Life {
    pub lives: Seq<Seq<(i64, i64)>>,
    pub written: Seq<Seq<Change>>,
}

/// Each event writes what `put` and `edited` say for an index with one entry a slice, and an edit takes only what it covers
/// (`ENDED-SLICES-1`).
pub(crate) open spec fn lived(life: Life) -> bool {
    &&& life.lives.len() == life.written.len()
    &&& forall|n: int| 0 <= n < life.lives.len() ==> separate(#[trigger] life.lives[n])
    &&& forall|n: int, at: int| 0 <= n < life.lives.len() && instant_of_time(at) ==>
        #[trigger] net(life.written[n], at) == count(life.lives[n], at) - if n == 0 { 0 } else { count(life.lives[n - 1], at) }
    &&& forall|n: int, at: int| 0 < n < life.lives.len() && #[trigger] held(life.lives[n], at) ==> held(life.lives[n - 1], at)
}

/// What the first `events` events wrote, added up.
#[verifier::opaque]
pub(crate) open spec fn sum(life: Life, events: int, at: int) -> int
    decreases events,
{
    if events <= 0 { 0 } else { sum(life, events - 1, at) + net(life.written[events - 1], at) }
}

// LAW ENTRY-CHANGES-1. After each event the index has one entry of the version at an instant that the version still shows, and
// none elsewhere. So no instant is taken back more often than it was put in.
pub(crate) proof fn the_index_has_what_is_left(life: Life, events: int, at: int)
    requires lived(life), 0 < events <= life.lives.len(), instant_of_time(at),
    ensures sum(life, events, at) == (if held(life.lives[events - 1], at) { 1int } else { 0 }),
    decreases events,
{
    reveal(sum);
    assert(net(life.written[events - 1], at) == count(life.lives[events - 1], at)
        - if events == 1 { 0 } else { count(life.lives[events - 2], at) });
    count_is_held(life.lives[events - 1], at);
    if events == 1 {
        assert(sum(life, 0, at) == 0);
    } else {
        the_index_has_what_is_left(life, events - 1, at);
        count_is_held(life.lives[events - 2], at);
    }
}

// LAW ENTRY-CHANGES-2. What the index has of a version only shrinks after its put.
pub(crate) proof fn a_version_only_shrinks(life: Life, early: int, late: int, at: int)
    requires lived(life), 0 < early <= late <= life.lives.len(), instant_of_time(at),
    ensures sum(life, late, at) <= sum(life, early, at),
    decreases late - early,
{
    the_index_has_what_is_left(life, late, at);
    if early < late {
        the_index_has_what_is_left(life, late - 1, at);
        if held(life.lives[late - 1], at) { assert(held(life.lives[late - 2], at)); }
        a_version_only_shrinks(life, early, late - 1, at);
    }
}

}
