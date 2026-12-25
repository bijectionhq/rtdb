// What a reader of a conformed page relies on.

use crate::declared_places::placed;
use vstd::prelude::*;

verus! {

/// DECLARED-PLACES-1. No column of an accepted page is lost and none is shown twice: it stands in one declared column, and
/// that one has its name.
proof fn each_given_column_is_shown_once(places: Seq<Option<usize>>, given: nat, names: spec_fn(int, int) -> bool, s: usize) -> (d: int)
    requires placed(places, Seq::new(given, |s: int| true), names), s < given,
    ensures
        0 <= d < places.len(), places[d] == Some(s), names(d, s as int),
        forall|e: int| 0 <= e < places.len() && e != d ==> #[trigger] places[e] != Some(s),
{
    let taken = Seq::new(given, |s: int| true);
    assert(taken[s as int]);
    assert(places.contains(Some(s)));
    let d = choose|d: int| 0 <= d < places.len() && places[d] == Some(s);
    assert(places[d] == Some(s));
    assert forall|e: int| 0 <= e < places.len() && e != d implies #[trigger] places[e] != Some(s) by {
        if e < d { assert(places[e] is Some ==> places[e] != places[d]); } else { assert(places[d] != places[e]); }
    }
    d
}

}
