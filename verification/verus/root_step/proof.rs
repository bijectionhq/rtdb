#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/writer/src/pipeline/flush/root_step.rs"]
mod root_step;

use vstd::prelude::*;

verus! {

/// A roll changes the generation bound independently of the serving writer.
fn a_roll_keeps_the_current_and_earlier_prefixes(writer: u64, generation: u64, prefix: u64) {
    let held = root_step::holds_prefix(writer, writer, generation, prefix);
    assert(held <==> prefix <= generation);
}

/// Model the authority checks in settled_for_flush on a live seat with a settled prefix.
fn a_cut_requires_the_seated_writer(writer: u64, seat: u64, generation: u64, asked: u64) {
    let held = root_step::holds_prefix(writer, seat, generation, generation);
    if held {
        let cut = root_step::may_cut(Some(writer), asked);
        proof {
            match cut {
                Some(true) => {},
                Some(false) => {},
                None => {},
            }
        }
        assert(seat == writer && cut == (if asked == seat { Some(true) } else { None }));
    }
}

/// An unsettled prefix defers the cut without reporting a change of writer.
fn an_unsettled_cut_can_wait(asked: u64) {
    let cut = root_step::may_cut(None, asked);
    assert(cut == Some(false));
}

fn parking_requires_a_covered_root(unrooted: bool, sketches: bool, withheld: bool) {
    let jobs = root_step::owes_jobs(unrooted, sketches);
    let park = root_step::parks_as_it_is(unrooted, sketches, withheld);
    assert((jobs <==> unrooted || sketches) && (park <==> !jobs && !withheld));
}

}

fn main() {}
