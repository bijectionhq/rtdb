//! What a proved ancestry says.

use crate::births_run::*;
use vstd::prelude::*;

verus! {

/// Who is proved to be an ancestor is named as the source by a signed birth. Nobody is an ancestor by a word of the head.
proof fn a_proved_ancestor_is_a_source<E>(sought: (u128, u128), end: Result<bool, Refusal<E>>)
    requires
        end matches Ok(led) && led,
        true_of(sought, end),
        sought.0 != sought.1,
    ensures
        exists|child: u128| #[trigger] born(child, sought.1),
{
    let way = choose|way: Seq<u128>|
        #[trigger] linked(way) && way.len() > 0 && way[0] == sought.0 && way[way.len() - 1] == sought.1;
    assert(way.len() > 1);
    let last = way.len() - 2;
    assert(born(way[last], way[last + 1]));
}

}
