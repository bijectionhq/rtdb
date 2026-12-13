//! Ownership coordinates exchanged across the head decision and erasure ports.

use std::collections::BTreeSet;

use rtdb_format::log_record::shard::{PlaceRange, ShardId};
use rtdb_value::cell::{Cell, CellRange};
use serde::{Deserialize, Serialize};

const TOP: u128 = 1 << 64;

/// A place range as the placement map keeps it: `Home`, the four-byte iid prefixes `[start, end)` read big-endian (`end`
/// `None` reaching the top of the prefix space), or the 64-bit cells `[start, end)` (`end` `None` reaching the top of the
/// cell space), the only range that names a boundary inside a place (SHARD-v2 R57 §1, §2).
///
/// **Granularity.** The unit of ownership is a cell, `iid[0..8]`; a `Prefixes { s, e }` range is the cells
/// `[s << 32, e << 32)` and nothing else, so a record written before cells existed folds as it always did. The `Place`
/// fold carves the map, an interval map over the cell space, at the `start` and `end` the record
/// names, and a place is split exactly where a boundary falls inside it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum PlacedRange {
    Home,
    Prefixes { start: u32, end: Option<u32> },
    /// SHARD-v2 R57, additive. A hint or a record that names one is refused by a node that predates it.
    Cells { start: u64, end: Option<u64> },
}

impl From<&PlaceRange> for PlacedRange {
    fn from(range: &PlaceRange) -> Self {
        match range {
            PlaceRange::Home => Self::Home,
            PlaceRange::Prefixes { start, end } => Self::Prefixes {
                start: u32::from_be_bytes(*start),
                end: end.map(u32::from_be_bytes),
            },
            PlaceRange::Cells { start, end } => Self::Cells {
                start: u64::from_be_bytes(*start),
                end: end.map(u64::from_be_bytes),
            },
        }
    }
}

impl PlacedRange {
    /// The range of the cells `[start, end)` (`end` up to `2^64`) in its one canonical form: `Prefixes` where both bounds lie
    /// on place boundaries, `Cells` otherwise, so two ranges over the same cells are equal as values.
    pub fn of_cells(start: u64, end: u128) -> Self {
        match PlaceRange::of_cells(start, end) {
            PlaceRange::Prefixes { start, end } => Self::Prefixes { start: u32::from_be_bytes(start), end: end.map(u32::from_be_bytes) },
            PlaceRange::Cells { start, end } => Self::Cells { start: u64::from_be_bytes(start), end: end.map(u64::from_be_bytes) },
            PlaceRange::Home => Self::Home,
        }
    }

    /// The cells `[start, end)` this range holds, `end` up to `2^64`; `None` for `Home`, which holds none. An empty or
    /// inverted range has `end <= start`, which a fold refuses.
    pub fn bounds(&self) -> Option<(u64, u128)> {
        match *self {
            Self::Home => None,
            Self::Prefixes { start, end } => Some((u64::from(start) << 32, end.map_or(TOP, |end| u128::from(end) << 32))),
            Self::Cells { start, end } => Some((start, end.map_or(TOP, u128::from))),
        }
    }

    /// The cells of this range as a [`CellRange`], `None` for `Home` and for an empty range.
    pub fn cells(&self) -> Option<CellRange> { self.bounds().and_then(|(start, end)| CellRange::wide(u128::from(start), end)) }

    /// Whether the cell `cell` falls in this range: `Home` holds only the `Home` cell, a cell range its cells.
    pub fn holds(&self, cell: Cell) -> bool {
        match (self, cell) {
            (Self::Home, Cell::Home) => true,
            (Self::Home, Cell::At(_)) | (_, Cell::Home) => false,
            (range, Cell::At(cell)) => range.bounds().is_some_and(|(start, end)| start <= cell && u128::from(cell) < end),
        }
    }

    /// The ranges `ranges` hold, coalesced into maximal runs in cell order, each in its canonical form: what two sets of
    /// ranges are compared by (SHARD-v2 R57 §2), so a range written as `Prefixes` and the same cells written as `Cells`, or two
    /// adjacent ranges and the one they make, are equal. `Home` holds no cell and is dropped.
    pub fn coalesced(ranges: &[Self]) -> Vec<Self> {
        let cells = ranges.iter().filter_map(Self::cells).collect::<Vec<_>>();
        CellRange::coalesce(cells).into_iter().map(|run| Self::of_cells(run.start, run.end_wide())).collect()
    }

    /// Whether some cell lies in both `left` and `right`.
    pub fn overlaps(&self, other: &Self) -> bool {
        matches!((self.cells(), other.cells()), (Some(left), Some(right)) if left.overlaps(&right))
    }
}

/// The shard that owns a place, under the epoch the placement map names for it. Home's epoch is its writer epoch,
/// which the map never holds, so it is `None` there.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PlaceOwner {
    pub shard: ShardId,
    pub epoch: Option<u64>,
}

/// The databases of a placed database's owners, as its durable placement names them (SHARD-v2 R53): `current`, each holding an owner's own stream now, and `retired`, each having held
/// one and not yet collected. A database is in one of the two at most.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct OwnerDatabases {
    pub current: BTreeSet<uuid::Uuid>,
    pub retired: BTreeSet<uuid::Uuid>,
}

impl OwnerDatabases {
    /// The inventory of a whole fork family: `other`'s owners joined with these; a database current in either is current.
    pub fn extend(&mut self, other: &Self) {
        self.current.extend(other.current.iter().copied());
        self.retired.extend(other.retired.iter().copied());
        let current = &self.current;
        self.retired.retain(|database| !current.contains(database));
    }
}

