//! Laws of the pages of a series read, over the functions that take them.

use crate::pages::{Reading, Then, begun, met, stands_at};
use crate::verdict::{Held, Run, first_end, last_end, of_run};
use std::cmp::Ordering;
use vstd::prelude::*;

verus! {

/// How many of the first `i` samples stand behind the cursor, or -1 where it is still to come.
pub open spec fn beyond(cursor: Option<usize>, i: int) -> int {
    match cursor { None => i, Some(at) => if i <= at { -1 } else { i - at - 1 } }
}

pub open spec fn first(cursor: Option<usize>) -> int { match cursor { None => 0, Some(at) => at + 1 } }

/// SERIES-PAGE-1: a page shows the samples right behind its cursor, each once and in their order, and says that more are left
/// exactly where one is. `stood` says how each sample that the reader sees stands to the cursor.
fn a_page_goes_on_where_the_last_one_ended(reading: Reading, stood: &Vec<Ordering>, cursor: Option<usize>, streams: bool) -> (out: (Vec<usize>, bool))
    requires
        !reading.replay,
        cursor matches Some(at) ==> at < stood@.len() && stood@[at as int] is Equal
            && forall|i: int| 0 <= i < at ==> #[trigger] stood@[i] is Less,
    ensures
        out.0@.len() == (if stood@.len() - first(cursor) < reading.room { stood@.len() - first(cursor) } else { reading.room as int }),
        forall|k: int| 0 <= k < out.0@.len() ==> #[trigger] out.0@[k] == first(cursor) + k,
        out.1 == (reading.room < stood@.len() - first(cursor)),
{
    let mut shown: Vec<usize> = Vec::new();
    let mut turn = begun(cursor.is_some());
    let mut ended = false;
    let mut i = 0usize;
    proof {
        assert(beyond(cursor, 0) <= 0);
        assert(stands_at(turn, reading.room, beyond(cursor, 0)));
    }
    while i < stood.len() && !ended
        invariant
            i <= stood@.len(),
            !reading.replay,
            cursor matches Some(at) ==> at < stood@.len() && stood@[at as int] is Equal
                && forall|i: int| 0 <= i < at ==> #[trigger] stood@[i] is Less,
            stands_at(turn, reading.room, beyond(cursor, i as int)),
            shown@.len() == turn.shown,
            forall|k: int| 0 <= k < shown@.len() ==> #[trigger] shown@[k] == first(cursor) + k,
            ended ==> turn.more,
        decreases stood@.len() - i,
    {
        let (next, shows, then) = met(reading, turn, stood[i], streams);
        if shows { shown.push(i); }
        turn = next;
        ended = match then { Then::PageEnds | Then::Refused => true, Then::NextProbe => !reading.point, Then::NextStart => false };
        i += 1;
    }
    (shown, turn.more)
}

/// SERIES-PAGE-2: a run that is put together of two holds what each of them held, so what it says of a reader is true of both.
fn a_run_holds_the_samples_of_its_parts(left: Run, right: Run, Ghost(sample): Ghost<Held>)
    requires of_run(left, sample) || of_run(right, sample),
{
    let joined = Run {
        admitted: None, closed: None, earliest: first_end(left.earliest, right.earliest), latest: last_end(left.latest, right.latest),
    };
    assert(of_run(joined, sample));
}

}
