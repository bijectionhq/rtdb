//! The lowest generation at which an erase job may still swap.
//!
//! A ring that swapped at a generation accepts none at or below it. One job visits the erases of an issuer in turn and spans
//! many rings, so the floor only rises: a lease at a generation that one ring closed would commit in the others first.
//!
//! Verus area `swap_floor`.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// How many times a pass rebuilds an erase whose keyring swap another erase's successor refused, before it leaves the
/// erase to its next pass.
pub(crate) const MOVED_REBUILDS: usize = 3;

/// One job visits erase positions sequentially. Only the retry counters
/// reset between positions, never the minimum lease generation.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct SwapFloor(u64);

#[cfg(verus_keep_ghost)]
verus! {

impl SwapFloor {
    pub(crate) closed spec fn lowest(self) -> u64 { self.0 }
}

/// The floor after the generation `closed` is spent.
pub(crate) open spec fn past(floor: u64, closed: u64) -> int { if closed >= floor { closed + 1 } else { floor as int } }

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Default for SwapFloor {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.lowest() == 0))]
    fn default() -> Self { Self(0) }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl SwapFloor {
    /// The generation to swap at: the `natural` one, or the floor where that is higher.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out >= natural && out >= self.lowest(),
            out == natural || out == self.lowest(),
    ))]
    pub(super) fn lease(&self, natural: u64) -> u64 {
        if natural < self.0 { self.0 } else { natural }
    }

    /// Lifts the floor over a generation that a ring `closed`, for the retry after `retries` others. `false` leaves it where it
    /// is: the retries are spent, or no generation is left above.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out == (retries < MOVED_REBUILDS && closed < i64::MAX),
            final(self).lowest() == (if out { past(old(self).lowest(), closed) } else { old(self).lowest() as int }),
    ))]
    pub(super) fn raise(&mut self, closed: u64, retries: usize) -> bool {
        if retries >= MOVED_REBUILDS || closed >= i64::MAX as u64 { return false; }
        if closed >= self.0 { self.0 = closed + 1; }
        true
    }

    /// A ring that committed at `generation` closed its swap floor through `generation`; advance
    /// the job-wide floor strictly past it so a later erase (or retry) spanning both that ring and
    /// another ring never commits one ring at `generation` before hitting `SwapGenerationClosed` on
    /// the already-closed ring.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        ensures final(self).lowest() == (if generation < i64::MAX { past(old(self).lowest(), generation) } else { old(self).lowest() as int }),
    ))]
    pub(super) fn observe_landed(&mut self, generation: u64) {
        if generation < i64::MAX as u64 && generation >= self.0 {
            self.0 = generation + 1;
        }
    }
}
