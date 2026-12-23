//! Which settled blocks of a series are packed into one.
//!
//! A read decodes a block as a whole, so a packed block stays within [`MOST_ROWS`] and [`MOST_BYTES`]. A block that is larger
//! by itself stands alone. The Verus area `settled_run` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

const MOST_ROWS: usize = 16384;
const MOST_BYTES: u64 = 8 * 1024 * 1024;

/// The rows of some blocks, and the bytes that decoding them takes.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
pub(super) struct Load { pub(super) rows: usize, pub(super) bytes: u64 }

/// Where the next block of a series goes.
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
pub(super) enum Place {
    /// It is packed with the blocks before it.
    Joins,
    /// It is the first block of another run.
    Opens,
    /// It is kept as it is.
    Alone,
}

#[cfg(verus_keep_ghost)]
verus! {

/// One block may hold `rows` rows that take `bytes` to decode.
pub(super) closed spec fn packs(rows: int, bytes: int) -> bool { rows <= MOST_ROWS && bytes <= MOST_BYTES }

impl Load {
    pub(super) open spec fn packed(self) -> bool { packs(self.rows as int, self.bytes as int) }

    pub(super) open spec fn packed_with(self, block: Load) -> bool { packs(self.rows + block.rows, self.bytes + block.bytes) }
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Load {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.rows == 0, out.bytes == 0, out.packed()))]
    pub(super) fn none() -> Self { Self { rows: 0, bytes: 0 } }

    /// Where `block` goes behind a run that holds `self`.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        match out {
            Place::Joins => self.packed_with(block),
            Place::Opens => block.packed() && !self.packed_with(block),
            Place::Alone => !block.packed(),
        },
    ))]
    pub(super) fn place(self, block: Load) -> Place {
        if block.rows > MOST_ROWS || block.bytes > MOST_BYTES { return Place::Alone; }
        if self.rows > MOST_ROWS - block.rows || self.bytes > MOST_BYTES - block.bytes { return Place::Opens; }
        Place::Joins
    }

    /// The run after `block` joined it.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        self.packed_with(block) ==> out.rows == self.rows + block.rows && out.bytes == self.bytes + block.bytes && out.packed(),
    ))]
    pub(super) fn with(self, block: Load) -> Self {
        Self { rows: self.rows.saturating_add(block.rows), bytes: self.bytes.saturating_add(block.bytes) }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_run_takes_blocks_up_to_both_limits() {
        let load = |rows, bytes| Load { rows, bytes };
        let run = load(MOST_ROWS - 2, MOST_BYTES - 2);
        assert_eq!(run.place(load(2, 2)), Place::Joins);
        assert_eq!(run.with(load(2, 2)), load(MOST_ROWS, MOST_BYTES));
        assert_eq!(run.place(load(3, 0)), Place::Opens);
        assert_eq!(run.place(load(0, 3)), Place::Opens);
        assert_eq!(Load::none().place(load(MOST_ROWS, MOST_BYTES)), Place::Joins);
        assert_eq!(Load::none().place(load(MOST_ROWS + 1, 0)), Place::Alone);
        assert_eq!(Load::none().place(load(0, u64::MAX)), Place::Alone);
    }
}
