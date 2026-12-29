use crate::read_ahead::{total, PageAhead, ReadAhead};
use vstd::prelude::*;

verus! {

/// A scan with nothing in flight reads its next page, whatever memory has left. So a scan always goes on.
pub fn an_idle_scan_reads_on(ahead: &mut ReadAhead, window: usize, left: usize, bytes: usize) -> (out: Option<PageAhead>)
    requires old(ahead).holds(Seq::empty()), window > 0,
    ensures out is Some, final(ahead).holds(seq![bytes]),
{
    let place = ahead.start(window, left, bytes);
    assert(Seq::<usize>::empty().push(bytes) =~= seq![bytes]);
    place
}

/// Two pages are in flight only within both bounds, and once both ended nothing is held.
pub fn two_pages_fit_and_go(window: usize, most: usize, left: usize, first: usize, second: usize) -> (out: bool)
    ensures out ==> first + second <= most && first + second <= left,
{
    let mut ahead = ReadAhead::new(most);
    let Some(one) = ahead.start(window, left, first) else { return false; };
    assert(Seq::<usize>::empty().push(first) =~= seq![first]);
    assert(ahead.holds(seq![first]));
    let Some(two) = ahead.start(window, left, second) else { return false; };
    proof {
        reveal(total);
        assert(seq![first].drop_last() =~= Seq::<usize>::empty());
        assert(total(Seq::<usize>::empty()) == 0);
        assert(total(seq![first]) == first);
    }
    assert(seq![first].push(second) =~= seq![first, second]);
    assert(ahead.holds(seq![first, second]));
    ahead.end(one);
    assert(seq![first, second].drop_first() =~= seq![second]);
    assert(ahead.holds(seq![second]));
    ahead.end(two);
    assert(seq![second].drop_first() =~= Seq::<usize>::empty());
    assert(ahead.holds(Seq::empty()));
    true
}

}
