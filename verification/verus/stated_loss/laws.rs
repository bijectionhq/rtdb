//! A firing passes changes that its caller never saw only over a loss that the line confirms.

use crate::{judged_step::Judged, named_step::{Line, Unnamed}};
use vstd::prelude::*;

verus! {

/// STATED-LOSS-1: whatever the caller states, a range that passes gives up exactly the versions that the line cannot name. No
/// version that it can name is passed unjudged, and none that it cannot is taken for one without a change.
fn a_firing_gives_up_what_nobody_can_name_and_nothing_else(line: Line, first: u64, through: u64, stated: Option<(u64, Unnamed)>, at: u64)
    requires first <= at <= through,
{
    match line.judged(first, through, stated) {
        Judged::Whole => { assert(line.names(at as int)); }
        Judged::After(last) => {
            assert(at <= last ==> !line.names(at as int));
            assert(last < at ==> line.names(at as int));
        }
        _ => {}
    }
}

/// STATED-LOSS-2: a range has one statement that passes. A caller cannot choose how much it gives up, or why.
fn one_statement_passes(line: Line, first: u64, through: u64, one: Option<(u64, Unnamed)>, other: Option<(u64, Unnamed)>)
{
    let with_one = line.judged(first, through, one);
    let with_other = line.judged(first, through, other);
    if let (Judged::After(last), Judged::After(end)) = (with_one, with_other) {
        assert(!line.names(last as int) && !line.names(end as int));
        assert(one == other);
    }
    if let (Judged::Whole, Judged::After(end)) = (with_one, with_other) {
        assert(line.names(end as int));
        assert(false);
    }
}

/// STATED-LOSS-3: a refused caller is told the way on, and it passes: the loss that was named, or none where nothing is lost.
fn what_the_refusal_names_passes(line: Line, first: u64, through: u64, stated: Option<(u64, Unnamed)>)
{
    match line.judged(first, through, stated) {
        Judged::Owed(last, why) => {
            let again = line.judged(first, through, Some((last, why)));
            assert(!line.names(last as int));
            match again {
                Judged::Owed(end, _) => { assert(!line.names(end as int)); }
                Judged::After(_) => {}
                _ => { assert(line.names(last as int)); }
            }
            assert(again == Judged::After(last));
        }
        Judged::NothingLost => {
            let again = line.judged(first, through, None);
            match again {
                Judged::Owed(end, _) => { assert(line.names(end as int)); }
                _ => {}
            }
            assert(again == Judged::Whole);
        }
        _ => {}
    }
}

}
