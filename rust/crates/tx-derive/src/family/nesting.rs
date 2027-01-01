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
pub const DEEPEST: u32 = 100;

/// A message at a level the decoder still reads.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug)]
pub struct Room {
    left: u32,
}

#[cfg(verus_keep_ghost)]
verus! {

impl Room {
    pub closed spec fn level(self) -> int { DEEPEST - self.left }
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
    pub const fn at(level: u32) -> Option<Self> {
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

    /// Whether the items of a list fit in this room without a look at each. Only a packed list bounds the levels that
    /// its items take.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out <==> packed && self.level() + levels <= DEEPEST,
    ))]
    pub(crate) const fn fits_packed(&self, packed: bool, levels: u32) -> bool {
        packed && levels <= self.left
    }
}
