//! The cell coordinate encoded by a row identity.

use crate::{id::{Iid, Place}, unit_digest::HOME_UNIT_PREFIX};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod number;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod routing;
pub use routing::Cell;

#[path = "cell_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod cell_step;

impl Cell {
    /// The cell of the row with `iid` at `place`: `Home` at `Home` (a home iid is a whole 16-byte digest, which names no
    /// cell), otherwise `iid[0..8]`. A placed iid starts with its place's four bytes.
    pub fn of(place: Place, iid: &Iid) -> Self {
        debug_assert!(cell_step::at_place(&iid.0, place), "a placed iid starts with its place");
        cell_step::cell_of(place, iid.cell())
    }

    /// The first eight bytes a unit minter writes, as a big-endian number.
    pub fn unit_prefix(self) -> u64 {
        match self {
            Self::Home => HOME_UNIT_PREFIX,
            Self::At(cell) => cell,
        }
    }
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
    fn home_and_the_last_place_route_at_both_ends() {
        let last = Place::At([0xff; 4]);
        assert_eq!(Place::Home.anchor_cell(), Cell::Home);
        assert!(Cell::in_place(Place::Home, u32::MAX).is_home());
        assert_eq!(Cell::Home.coordinate(), None);
        assert_eq!(Cell::Home.number(), None);
        assert_eq!(last.anchor_cell().coordinate(), Some(0));
        let end = Cell::in_place(last, u32::MAX);
        assert!(!end.is_home());
        assert_eq!(end.number(), Some(u64::MAX));
        assert_eq!(end.place(), last);
        assert_eq!(end.coordinate(), Some(u32::MAX));
    }

    #[test]
    fn a_derived_iid_takes_its_base_row_s_cell_and_eight_bytes_of_its_own_digest() {
        let base = iid([1, 2, 3, 4], [5, 6, 7, 8]);
        let derived = Iid::derived(&base, &[9; 12]);
        assert_eq!(derived.cell(), base.cell());
        assert_eq!(derived.0[8..], [9; 8]);
    }
}
