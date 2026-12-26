//! Composition laws for the widths of place blocks and the words of a cleanup.

use crate::{prefix_step, process_runtime_step::{self, Cleanup}};
use vstd::prelude::*;

verus! {

/// Each step of the walk up the widths grows the block and stays inside the range and the 32 bits of a place.
proof fn a_wider_block_stays_in_the_range(start: u64, end: u64, places: u64, suffix_bits: u32)
    requires 1 <= places, suffix_bits % 4 == 0, prefix_step::may_widen(start, end, places, suffix_bits),
    ensures places < places * 16, start + places * 16 <= end, suffix_bits + 4 <= 32,
{
}

/// The block of all places never grows.
proof fn the_widest_block_stops(start: u64, end: u64, places: u64)
    ensures !prefix_step::may_widen(start, end, places, 32),
{
}

/// Only a cleanup that found nothing is silent, so no failure is hidden.
proof fn only_an_empty_cleanup_is_silent<E>(swept: Result<usize, E>)
    ensures process_runtime_step::cleaned(swept) == Cleanup::<E>::Quiet <==> swept == Ok::<usize, E>(0),
{
}

}
