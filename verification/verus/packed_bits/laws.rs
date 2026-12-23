// What an owner of packed bits relies on.

use crate::packed_bits::PackedBits;
use vstd::prelude::*;

verus! {

/// A marked bit is found, and a bit nobody marked is not.
fn a_mark_is_found(len: usize, at: usize, other: usize)
    requires at < len, other < len, at != other,
{
    let mut bits = PackedBits::new(len);
    bits.mark(at);
    let found = bits.holds(at);
    let stray = bits.holds(other);
    assert(found && !stray);
}

/// A place past the end is never held, whatever was marked.
fn nothing_is_held_past_the_end(len: usize, at: usize)
    requires at >= len,
{
    let mut bits = PackedBits::new(len);
    bits.mark(at);
    let held = bits.holds(at);
    assert(!held && bits.size() == len);
}

}
