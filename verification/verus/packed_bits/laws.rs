// What an owner of packed bits relies on.

use crate::packed_bits::PackedBits;
use crate::filter_step::{admits_entry, mark_entry};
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

/// An IID that was put in a filter is admitted, whatever is put there after it. IIDs are given by their halves.
fn a_filter_never_denies_what_it_was_built_from(size: usize, first: (u64, u64), second: (u64, u64))
    requires size > 0,
{
    let mut marks = PackedBits::new(size);
    mark_entry(&mut marks, first.0, first.1);
    mark_entry(&mut marks, second.0, second.1);
    let early = admits_entry(&marks, first.0, first.1);
    let late = admits_entry(&marks, second.0, second.1);
    assert(early && late);
}

}
