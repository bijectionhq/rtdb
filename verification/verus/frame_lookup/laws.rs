//! What an unanswered read of an acknowledged frame may lead to.

use crate::frame_step::*;
use vstd::prelude::*;

verus! {

/// An accepted cold nomination cannot use a later cut or a different genesis.
fn cold_answer(sealed: bool, same_header: bool, through: u64, cut: u64, at: u64, allowed: u64) {
    let source = sealed_cut(sealed, same_header, through, cut);
    let covers = closed_over(at, through, allowed);
    assert((source && covers) <==> sealed && same_header && through == cut && at <= cut <= allowed);
}

/// A position under a trim never comes back, so nobody waits for it. A frame that is only late is asked for again.
pub fn a_trimmed_frame_is_not_waited_for(ended: bool, base: u64, at: u64) -> (waits: bool)
    ensures
        at < base ==> !waits,
        !ended && base <= at ==> waits,
{
    asks_again(ended, Withheld::Trimmed(base), at)
}

/// A reader that can't open frames never stops the writer over one.
pub fn a_reader_without_protection_blames_no_writer(place: Place) -> (blamed: bool)
    ensures !blamed,
{
    match opens(false, place) {
        Opens::Fault => true,
        _ => false,
    }
}

}
