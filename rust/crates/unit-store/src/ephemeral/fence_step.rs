//! The fence of the held answers of one database: which answers may still be recorded, and what a change makes of it.
//!
//! An answer is deleted only after the fence refuses its position, or after a purge made another generation. Neither coordinate
//! ever goes back, so what the fence refused once stays refused. `verification/verus/witness_fence` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The one durable register controlling publication and lapse. Neither coordinate may roll back.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct WitnessFence {
    pub floor: u64,
    pub generation: u64,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Default for WitnessFence {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.floor == 0, out.generation == 0))]
    fn default() -> Self {
        Self { floor: 0, generation: 0 }
    }
}

/// Only the durable store can advance the fence. No transition can reset either coordinate.
#[derive(Clone, Copy)]
pub enum WitnessChange {
    Raise(u64),
    Purge,
}

/// What a change asks of the register.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Changed {
    /// The fence stands where the change wants it.
    Stands,
    Write(WitnessFence),
    /// No generation is left.
    Exhausted,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl WitnessFence {
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            (out is Stands) == (change matches WitnessChange::Raise(floor) && floor <= self.floor),
            (out is Exhausted) == (change is Purge && self.generation == u64::MAX),
            out matches Changed::Write(next) ==> match change {
                WitnessChange::Raise(floor) => next.floor == floor && next.generation == self.generation,
                WitnessChange::Purge => next.floor == self.floor && next.generation == self.generation + 1,
            },
    ))]
    pub fn changed(self, change: WitnessChange) -> Changed {
        match change {
            WitnessChange::Raise(floor) => {
                if floor <= self.floor { return Changed::Stands; }
                Changed::Write(Self { floor, generation: self.generation })
            }
            WitnessChange::Purge => match self.generation.checked_add(1) {
                Some(generation) => Changed::Write(Self { floor: self.floor, generation }),
                None => Changed::Exhausted,
            },
        }
    }

    /// Whether answers from the position `minimum` on may still be recorded by a read that began under the fence `admitted`.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out == (self.generation == admitted.generation && minimum >= self.floor)))]
    pub fn admits(self, admitted: WitnessFence, minimum: u64) -> bool {
        self.generation == admitted.generation && minimum >= self.floor
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_fence_only_advances() {
        let fence = WitnessFence { floor: 7, generation: 2 };
        assert_eq!(fence.changed(WitnessChange::Raise(7)), Changed::Stands);
        assert_eq!(fence.changed(WitnessChange::Raise(8)), Changed::Write(WitnessFence { floor: 8, generation: 2 }));
        assert_eq!(fence.changed(WitnessChange::Purge), Changed::Write(WitnessFence { floor: 7, generation: 3 }));
        assert_eq!(WitnessFence { floor: 7, generation: u64::MAX }.changed(WitnessChange::Purge), Changed::Exhausted);
        assert!(fence.admits(fence, 7));
        assert!(!fence.admits(fence, 6));
        assert!(!fence.admits(WitnessFence { floor: 7, generation: 1 }, 7));
    }
}
