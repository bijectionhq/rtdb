use crate::floor::SwapFloor;
use vstd::prelude::*;

verus! {

/// After a ring committed at a generation, the job leases only later ones, whatever the clock says and however many other
/// rings answer in between.
fn no_swap_falls_at_a_landed_generation(floor: SwapFloor, landed: u64, closed: u64, retries: usize, natural: u64)
    requires landed < i64::MAX,
{
    let mut floor = floor;
    floor.observe_landed(landed);
    let _ = floor.raise(closed, retries);
    let generation = floor.lease(natural);
    assert(generation > landed);
}

/// A retry after a refusal goes past the generation that refused it.
fn a_retry_passes_the_closed_generation(floor: SwapFloor, closed: u64, retries: usize, natural: u64) {
    let mut floor = floor;
    if floor.raise(closed, retries) {
        let generation = floor.lease(natural);
        assert(generation > closed);
    }
}

}
