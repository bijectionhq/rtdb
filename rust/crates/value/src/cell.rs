//! The cell coordinate encoded by a row identity.

use serde::{Deserialize, Serialize};

use crate::{id::{Iid, Place}, unit_digest::HOME_UNIT_PREFIX};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod number;

/// The row's ownership key: `Home` for a row of a table no placement places, otherwise the 64-bit cell its iid starts with.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub enum Cell {
    Home,
    At(u64),
}

impl Cell {
    /// The cell of the row with `iid` at `place`: `Home` at `Home` (a home iid is a whole 16-byte digest, which names no
    /// cell), otherwise `iid[0..8]`. A placed iid starts with its place's four bytes.
    pub fn of(place: Place, iid: &Iid) -> Self {
        match place {
            Place::Home => Self::Home,
            Place::At(prefix) => {
                debug_assert_eq!(iid.0[..4], prefix, "a placed iid starts with its place");
                Self::At(iid.cell())
            }
        }
    }

    /// The cell at coordinate `coordinate` of `place`; `Home` at `Home`.
    pub fn in_place(place: Place, coordinate: u32) -> Self {
        match place {
            Place::Home => Self::Home,
            Place::At(prefix) => Self::At(number::joined(prefix, coordinate)),
        }
    }

    /// The place this cell lies in.
    pub fn place(self) -> Place {
        match self {
            Self::Home => Place::Home,
            Self::At(cell) => Place::At(number::place(cell)),
        }
    }

    /// The coordinate within its place, `None` at `Home`.
    pub fn coordinate(self) -> Option<u32> {
        match self {
            Self::Home => None,
            Self::At(cell) => Some(number::coordinate(cell)),
        }
    }

    /// The 64-bit cell number, `None` at `Home`.
    pub fn number(self) -> Option<u64> {
        match self {
            Self::Home => None,
            Self::At(cell) => Some(cell),
        }
    }

    /// The first eight bytes a unit minter writes, as a big-endian number.
    pub fn unit_prefix(self) -> u64 {
        match self {
            Self::Home => HOME_UNIT_PREFIX,
            Self::At(cell) => cell,
        }
    }

    pub fn is_home(self) -> bool { matches!(self, Self::Home) }
}

impl Iid {
    /// The 64-bit cell number a placed iid starts with (`iid[0..8]`, big-endian): its place, then its coordinate.
    pub fn cell(&self) -> u64 {
        let mut bytes = [0; 8];
        bytes.copy_from_slice(&self.0[..8]);
        u64::from_be_bytes(bytes)
    }

    /// The iid of a row derived from a base row that has its own iid (a held copy, a witness row): the base row's cell
    /// `iid[0..8]`, then eight bytes of the derived row's own digest, so routing the iid by its cell reaches the base
    /// row's owner.
    ///
    /// **Uniqueness.** Within a place the iid carries 96 bits of identity, as a base row's does: the 32 bits of coordinate
    /// the row shares with its base row, and 64 bits of its own digest. Two derived rows can collide only if their base rows
    /// share a coordinate (probability `2^-32` per pair) and their own digests agree on all 64 bits (`2^-64` per pair), so a
    /// pair collides with probability `2^-96`, the odds of two base rows of one place colliding on their 96 bits; the
    /// derived rows of one base row share the cell and are told apart by the 64 bits alone, of which a base row has a handful.
    #[allow(clippy::indexing_slicing, reason = "A digest of fewer than eight bytes must not become an identity.")]
    pub fn derived(base: &Iid, digest: &[u8]) -> Self {
        let mut bytes = [0; 16];
        bytes[..8].copy_from_slice(&base.0[..8]);
        bytes[8..].copy_from_slice(&digest[..8]);
        Self(bytes)
    }
}

impl Place {
    /// The cell a request anchored at this place is routed and receipted by: the first of its cells, `Cell::Home` at `Home`
    /// (SHARD-v2 R57 §3). The anchor names the coordinator only, and a request's rows decide its participants by their own
    /// cells, so a request anchored at a split place is coordinated by the owner of its first cell and is an Xact where its
    /// rows lie with other owners.
    pub fn anchor_cell(self) -> Cell { Cell::in_place(self, 0) }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn iid(prefix: [u8; 4], coordinate: [u8; 4]) -> Iid {
        let mut bytes = [0xee; 16];
        bytes[..4].copy_from_slice(&prefix);
        bytes[4..8].copy_from_slice(&coordinate);
        Iid(bytes)
    }

    #[test]
    fn a_placed_row_s_cell_is_its_first_eight_iid_bytes_and_a_home_row_has_none() {
        let row = iid([0, 0, 0, 7], [0x80, 0, 0, 1]);
        assert_eq!(Cell::of(Place::At([0, 0, 0, 7]), &row), Cell::At(7 << 32 | 0x8000_0001));
        assert_eq!(row.cell(), 7 << 32 | 0x8000_0001);
        assert_eq!(Cell::of(Place::Home, &row), Cell::Home);
        let cell = Cell::At(7 << 32 | 0x8000_0001);
        assert_eq!(cell.place(), Place::At([0, 0, 0, 7]));
        assert_eq!(cell.coordinate(), Some(0x8000_0001));
        assert_eq!(Cell::in_place(Place::At([0, 0, 0, 7]), 0x8000_0001), cell);
        assert_eq!(Cell::Home.place(), Place::Home);
    }

    #[test]
    fn a_derived_iid_takes_its_base_row_s_cell_and_eight_bytes_of_its_own_digest() {
        let base = iid([1, 2, 3, 4], [5, 6, 7, 8]);
        let derived = Iid::derived(&base, &[9; 12]);
        assert_eq!(derived.cell(), base.cell());
        assert_eq!(derived.0[8..], [9; 8]);
    }
}
