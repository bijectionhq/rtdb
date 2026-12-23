// What the owners of a line rest on: the custody dependency (`history/custody_edep.rs`) and the generations of a named
// global (`history/global_generations.rs`).
use crate::coord::Version;
use crate::value_line::{kept_reads, standing, Rise, ValueLine};
use vstd::prelude::*;

verus! {

/// A cut at the floor answers after a trim as before it.
pub fn the_value_at_the_floor_stays(line: &mut ValueLine<u64>, floor: Version)
    requires old(line).wf(),
    ensures final(line).wf(), standing(final(line).view(), floor.0) == standing(old(line).view(), floor.0),
{
    proof { kept_reads(line.view(), floor.0, floor.0); }
    line.trim_below(floor);
}

/// A restore to `cap` leaves no value that a version above it set.
pub fn an_undone_value_is_gone(line: &mut ValueLine<u64>, cap: Version, through: Version)
    requires old(line).wf(), cap.0 <= through.0,
    ensures standing(final(line).view(), through.0) == standing(old(line).view(), cap.0),
{
    line.rewind(cap);
}

/// A value that rises enters, and the head then reads it.
pub fn a_higher_value_enters(line: &mut ValueLine<u64>, at: Version, value: u64) -> (out: bool)
    requires old(line).wf(),
    ensures
        final(line).wf(),
        out ==> standing(final(line).view(), at.0) == Some((at, value)),
        !out ==> final(line).view() == old(line).view(),
{
    match line.rise(at, value) {
        Rise::Higher => {
            let entered = line.enter(at, value);
            assert(entered);
            assert(line.view().last() == (at, value));
            true
        },
        _ => false,
    }
}

}
