//! How deeply the messages of a record may nest.
//!
//! The protobuf decoder refuses a message more than [`DEEPEST`] levels below the one it opens, and the encoder writes one
//! at any depth. A record written deeper is acknowledged and then never read, so its database cannot open. What a client
//! nests is therefore measured before it is encoded, with a [`Room`] that only its own steps move.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Prost's recursion limit.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) const DEEPEST: u32 = 100;

/// A message at a level the decoder still reads.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Copy, Debug))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) struct Room {
    left: u32,
}

#[cfg(verus_keep_ghost)]
verus! {

impl Room {
    pub(crate) closed spec fn level(self) -> int { DEEPEST - self.left }
}

} // verus!

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Room {
    /// The room of a message `level` levels below the one a decoder opens.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out is Some <==> level <= DEEPEST,
            out matches Some(room) ==> room.level() == level,
    ))]
    pub(crate) const fn at(level: u32) -> Option<Self> {
        if level <= DEEPEST { Some(Self { left: DEEPEST - level }) } else { None }
    }

    /// The room of a message `levels` further down.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out is Some <==> self.level() + levels <= DEEPEST,
            out matches Some(room) ==> room.level() == self.level() + levels,
    ))]
    pub(crate) const fn below(&self, levels: u32) -> Option<Self> {
        if levels <= self.left { Some(Self { left: self.left - levels }) } else { None }
    }
}
