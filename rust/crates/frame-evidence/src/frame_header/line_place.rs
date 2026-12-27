//! What a birth judges of the coordinates of its first frame. The Verus area is `signed_header`.

#![allow(unexpected_cfgs)]

use rtdb_history::lineage::LinePlace;

use super::coordinates::{FrameCoordinates, FrameStream};

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

impl FrameCoordinates {
    /// Where these coordinates put a frame on the version line.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.home == (self.stream is Home), out.offset == self.offset, out.ordinal == self.ordinal,
        out.one_line() == self.one_line(),
    ))]
    pub fn place(self) -> LinePlace {
        LinePlace { home: matches!(self.stream, FrameStream::Home), offset: self.offset, ordinal: self.ordinal }
    }
}
