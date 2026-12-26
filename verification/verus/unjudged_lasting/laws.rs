// A trouble that lasts is told once, however often the page is read.
use crate::lasting_step::{Named, follow_name, named_again, prune_before_page, recent};
use vstd::prelude::*;

verus! {

/// Pruning a full table cannot erase a continuous trouble on the page where it first lasts.
fn pressure_preserves_the_first_report(named: Named, now: u64, incoming: usize)
    requires
        incoming > 0,
        !named.told,
        named.since + 600 <= now,
        now <= named.last + 600,
{
    let prune = prune_before_page(1024, incoming);
    let remains = recent(named.last, now);
    let update = follow_name(1024, remains);
    let another = follow_name(1024, false);
    let (_, told) = named_again(Some(named), now);
    assert(prune && remains && update && !another && told);
}

/// Two pages at the same moment tell an operator once.
fn a_trouble_is_told_once(before: Option<Named>, now: u64) {
    let (named, told) = named_again(before, now);
    let (_, again) = named_again(Some(named), now);
    assert(told ==> !again);
}

/// A database that is named for the first time is told to nobody.
fn a_moment_is_no_incident(now: u64) {
    let (named, told) = named_again(None, now);
    assert(!told && named.last == now);
}

}
