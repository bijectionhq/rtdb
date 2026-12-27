//! The name of one binding incarnation, and when two names are one.
//!
//! `verification/verus/binding_probe` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A dated unit for one binding incarnation.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, Ord, PartialEq, PartialOrd))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct BoundUnit {
    pub(super) cell: u64,
    pub(super) mint_ms: [u8; 6],
    pub(super) random10: [u8; 10],
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl BoundUnit {
    /// Whether both name one incarnation.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (self == other)))]
    pub fn same(self, other: Self) -> bool {
        let minted = self.mint_ms == other.mint_ms;
        let drawn = self.random10 == other.random10;
        #[cfg(verus_keep_ghost)]
        proof! {
            if minted { assert(self.mint_ms =~= other.mint_ms); }
            if drawn { assert(self.random10 =~= other.random10); }
        }
        self.cell == other.cell && minted && drawn
    }
}
