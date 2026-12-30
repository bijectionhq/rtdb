//! The cells that a placed range holds. The Verus area is `settled_values`.

#![allow(unexpected_cfgs)]

use rtdb_domain::cell::Cell;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The number of cells in one place.
#[cfg_attr(verus_keep_ghost, verus_verify)]
const PLACE: u64 = 0x1_0000_0000;
/// The number of all cells.
#[cfg_attr(verus_keep_ghost, verus_verify)]
const TOP: u128 = 0x1_0000_0000_0000_0000;

/// A place range as the placement map keeps it: `Home`, the four-byte iid prefixes `[start, end)` read big-endian (`end`
/// `None` reaching the top of the prefix space), or the 64-bit cells `[start, end)` (`end` `None` reaching the top of the
/// cell space), the only range that names a boundary inside a place (SHARD-v2 R57 §1, §2).
///
/// **Granularity.** The unit of ownership is a cell, `iid[0..8]`; a `Prefixes { s, e }` range is the cells
/// `[s << 32, e << 32)` and nothing else, so a record written before cells existed folds as it always did. The `Place`
/// fold carves the map, an interval map over the cell space, at the `start` and `end` the record
/// names, and a place is split exactly where a boundary falls inside it.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub enum PlacedRange {
    Home,
    Prefixes { start: u32, end: Option<u32> },
    /// SHARD-v2 R57, additive. A hint or a record that names one is refused by a node that predates it.
    Cells { start: u64, end: Option<u64> },
}

#[cfg(verus_keep_ghost)]
verus! {
impl PlacedRange {
    /// The first cell of the range and the cell after its last.
    pub open spec fn edges(self) -> Option<(int, int)> {
        match self {
            Self::Home => None,
            Self::Prefixes { start, end } => Some((start * 0x1_0000_0000,
                match end { Some(end) => end * 0x1_0000_0000, None => 0x1_0000_0000_0000_0000 })),
            Self::Cells { start, end } => Some((start as int, match end { Some(end) => end as int, None => 0x1_0000_0000_0000_0000 })),
        }
    }
}
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl PlacedRange {
    /// The cells `[start, end)` this range holds, `end` up to `2^64`; `None` for `Home`, which holds none. An empty or
    /// inverted range has `end <= start`, which a fold refuses.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out is Some <==> self.edges() is Some,
        out matches Some((start, end)) ==> self.edges() == Some((start as int, end as int)),
    ))]
    pub fn bounds(&self) -> Option<(u64, u128)> {
        match *self {
            Self::Home => None,
            Self::Prefixes { start, end } => {
                let end = match end { Some(end) => (end as u64 * PLACE) as u128, None => TOP };
                Some((start as u64 * PLACE, end))
            }
            Self::Cells { start, end } => Some((start, match end { Some(end) => end as u128, None => TOP })),
        }
    }

    /// Whether the cell `cell` falls in this range: `Home` holds only the `Home` cell, a cell range its cells.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == match (self.edges(), cell) {
        (None, Cell::Home) => true,
        (Some((start, end)), Cell::At(cell)) => start <= cell < end,
        _ => false,
    }))]
    pub fn holds(&self, cell: Cell) -> bool {
        match (self.bounds(), cell) {
            (None, Cell::Home) => true,
            (Some((start, end)), Cell::At(cell)) => start <= cell && (cell as u128) < end,
            _ => false,
        }
    }
}
