// What the owners of a line rest on: the custody dependency (`history/custody_edep.rs`) and the generations of a named
// global (`history/global_generations.rs`).
use crate::coord::Version;
use crate::value_line::{kept_reads, standing, Rise, ValueLine};
use vstd::prelude::*;

#[path = "../../../rust/crates/fold-persisted/src/history/custody_edep/stamp.rs"]
mod stamp;
use stamp::{AtBirth, Refused, at_birth, enters};

verus! {

/// A birth at the inherited cut can raise exactly what an ordinary stamp there cannot.
/// A retry then needs no further raise, and every earlier cut keeps its own answer.
fn inherited_stamp_at_birth(line: &mut ValueLine<u64>, at: Version, offered: u64, earlier: Version)
    requires
        old(line).wf(), earlier.0 < at.0,
        old(line).view().len() > 0, old(line).view().last().0 == at,
    ensures
        final(line).wf(),
        standing(final(line).view(), earlier.0) == standing(old(line).view(), earlier.0),
        standing(final(line).view(), at.0) == Some((at,
            if old(line).view().last().1 < offered { offered } else { old(line).view().last().1 })),
{
    let ghost before = line.view();
    let ordinary = enters(line, at, offered);
    match at_birth(line, at, offered) {
        AtBirth::Raises => {
            assert(ordinary == Err(Refused::Twice));
            line.restate_last(offered);
            assert(line.view().last() == (at, offered));
            assert(line.view().drop_last() =~= before.drop_last());
        },
        AtBirth::Covered => { assert(ordinary == Ok(false)); },
        AtBirth::Joins => { assert(false); },
    }
    let retry = at_birth(line, at, offered);
    assert(retry is Covered);
}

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
