//! Placement coordinates and erasure timing vocabulary.

use std::time::Duration;

use rtdb_value::{coord::Version, timestamp::Timestamp};

/// X8 bounds a coordinator's wait for participant answers.
pub const SLOT_WINDOW_MAX: Duration = Duration::from_secs(5);

/// The maximum duration of a scoped erase turn (§2.10-E).
pub const TURN_CAP: Duration = SLOT_WINDOW_MAX.saturating_mul(2);

/// A shard of one database: a serial writer and its version-monotone stream.
/// Home, whose head is the database's identity, is shard 0, the stream tag a frame elides.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, serde::Serialize, serde::Deserialize)]
pub struct ShardId(pub u32);

impl ShardId {
    pub const HOME: Self = Self(0);
}

/// The coordinator's identity and durable head when it starts a scoped erase attempt.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, serde::Serialize, serde::Deserialize)]
pub struct FreezeAttempt {
    pub coordinator: ShardId,
    pub epoch: u64,
    pub h: u64,
}

impl FreezeAttempt {
    pub fn supersedes(self, old: Self) -> bool {
        self.coordinator == old.coordinator && self > old
    }
}

/// A unit of ownership: the 4-byte iid prefixes of the placed tables in `[start, end)`, `end` `None` reaching the top
/// of the prefix space, a range of 64-bit cells (SHARD-v2 R57), or `Home`, which owns every row of an undeclared table.
///
/// A cell is a row's `iid[0..8]`, read big-endian: its place, then a coordinate within it. `Prefixes { s, e }` is the
/// cells `[s ‖ 0x00000000, e ‖ 0x00000000)` and folds as exactly those, so a record written before cells existed means what
/// it always meant. `Cells` is the only way to name a boundary inside a place; its `end` is canonical, `(p, 2^32)` written
/// `(p + 1, 0)`, and `None` reaches the top of the cell space.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PlaceRange {
    Home,
    Prefixes { start: [u8; 4], end: Option<[u8; 4]> },
    Cells { start: [u8; 8], end: Option<[u8; 8]> },
}

impl PlaceRange {
    /// The cells `[start, end)` of this range as 64-bit numbers, `end` up to `2^64`; `None` for `Home`, which holds none.
    /// A range that is empty or inverted is `Some((start, end))` with `end <= start`, which a fold refuses.
    pub fn cell_bounds(&self) -> Option<(u64, u128)> {
        match self {
            Self::Home => None,
            Self::Prefixes { start, end } => Some((
                u64::from(u32::from_be_bytes(*start)) << 32,
                end.map_or(1u128 << 64, |end| u128::from(u32::from_be_bytes(end)) << 32),
            )),
            Self::Cells { start, end } => Some((u64::from_be_bytes(*start), end.map_or(1u128 << 64, |end| u128::from(u64::from_be_bytes(end))))),
        }
    }

    /// The range of the cells `[start, end)`, written as `Prefixes` where both bounds lie on place boundaries (so a range
    /// that moves whole places is the record it always was) and as `Cells` otherwise. `end` is `2^64` for the top.
    pub fn of_cells(start: u64, end: u128) -> Self {
        let top = end >= 1u128 << 64;
        if start as u32 == 0 && (top || end as u32 == 0) {
            Self::Prefixes { start: ((start >> 32) as u32).to_be_bytes(), end: (!top).then(|| ((end >> 32) as u32).to_be_bytes()) }
        } else {
            Self::Cells { start: start.to_be_bytes(), end: (!top).then(|| (end as u64).to_be_bytes()) }
        }
    }

    /// The trie partition every placed iid of the range falls in (SHARD-v1 §8, §11 F7): the longest base-four path, two
    /// bits a level from the most significant, that every cell in `[start, end)` starts with: up to sixteen levels for the
    /// four-byte prefix a `Prefixes` range names, up to thirty-two for the eight-byte cell a `Cells` range names. `Home`'s,
    /// and an empty range's, is empty.
    pub fn part(&self) -> Vec<u8> {
        let Some((first, end)) = self.cell_bounds() else { return Vec::new() };
        let levels = if matches!(self, Self::Cells { .. }) { 32 } else { 16 };
        let Some(last) = end.checked_sub(1).filter(|&last| last >= u128::from(first)).map(|last| last as u64) else { return Vec::new() };
        let digit = |cell: u64, level: u32| ((cell >> (62 - 2 * level)) & 3) as u8;
        (0..levels).map(|level| (digit(first, level), digit(last, level))).take_while(|(low, high)| low == high).map(|(low, _)| low).collect()
    }
}

/// The trie partition a shard owning `places` flushes its placed tables' level-0 files under: the longest path every
/// range's [`PlaceRange::part`] starts with. A shard owning `Home` or nothing flushes under the empty path, as the one
/// shard of a database of one shard does.
pub fn places_part(places: &[PlaceRange]) -> Vec<u8> {
    let mut parts = places.iter().map(PlaceRange::part);
    let Some(mut common) = parts.next() else { return Vec::new() };
    for part in parts {
        let shared = common.iter().zip(&part).take_while(|(left, right)| left == right).count();
        common.truncate(shared);
    }
    common
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_place_range_s_part_is_the_base_four_path_every_prefix_in_it_shares() {
        assert!(PlaceRange::Home.part().is_empty());
        let quarter = PlaceRange::Prefixes { start: [0x40, 0, 0, 0], end: Some([0x80, 0, 0, 0]) };
        assert_eq!(quarter.part(), vec![1]);
        let sixteenth = PlaceRange::Prefixes { start: [0x40, 0, 0, 0], end: Some([0x50, 0, 0, 0]) };
        assert_eq!(sixteenth.part(), vec![1, 0]);
        let one = PlaceRange::Prefixes { start: [0x1b, 0, 0, 0xe4], end: Some([0x1b, 0, 0, 0xe5]) };
        assert_eq!(one.part(), vec![0, 1, 2, 3, 0, 0, 0, 0, 0, 0, 0, 0, 3, 2, 1, 0], "one place is its whole prefix");
        let top = PlaceRange::Prefixes { start: [0xc0, 0, 0, 0], end: None };
        assert_eq!(top.part(), vec![3]);
        let straddling = PlaceRange::Prefixes { start: [0x3f, 0, 0, 0], end: Some([0x41, 0, 0, 0]) };
        assert!(straddling.part().is_empty());
        assert!(PlaceRange::Prefixes { start: [1, 0, 0, 0], end: Some([1, 0, 0, 0]) }.part().is_empty(), "an empty range");

        assert!(places_part(&[]).is_empty());
        assert_eq!(places_part(&[sixteenth.clone()]), vec![1, 0]);
        assert_eq!(places_part(&[sixteenth, quarter.clone()]), vec![1]);
        assert!(places_part(&[quarter, PlaceRange::Home]).is_empty());
    }

    #[test]
    fn a_cells_range_means_the_cells_a_prefixes_range_means_and_shares_its_partition() {
        let prefixes = PlaceRange::Prefixes { start: [0x40, 0, 0, 0], end: Some([0x50, 0, 0, 0]) };
        let cells = PlaceRange::Cells { start: [0x40, 0, 0, 0, 0, 0, 0, 0], end: Some([0x50, 0, 0, 0, 0, 0, 0, 0]) };
        assert_eq!(prefixes.cell_bounds(), cells.cell_bounds());
        assert_eq!(prefixes.cell_bounds(), Some((0x40 << 56, 0x50 << 56)));
        assert_eq!(cells.part(), prefixes.part(), "a whole-place range partitions as the prefixes it spans");
        let top = PlaceRange::Prefixes { start: [0xc0, 0, 0, 0], end: None };
        assert_eq!(top.cell_bounds(), Some((0xc0 << 56, 1 << 64)));
        assert_eq!(PlaceRange::Home.cell_bounds(), None);
        let one = PlaceRange::Cells { start: [0, 0, 0, 7, 0, 0, 0, 0], end: Some([0, 0, 0, 8, 0, 0, 0, 0]) };
        assert_eq!(one.part(), PlaceRange::Prefixes { start: [0, 0, 0, 7], end: Some([0, 0, 0, 8]) }.part());
    }

    #[test]
    fn a_range_inside_a_place_partitions_below_the_place_s_sixteen_levels() {
        let quarter = PlaceRange::Cells { start: [0, 0, 0, 7, 0, 0, 0, 0], end: Some([0, 0, 0, 7, 0x40, 0, 0, 0]) };
        let place = PlaceRange::Prefixes { start: [0, 0, 0, 7], end: Some([0, 0, 0, 8]) };
        assert_eq!(quarter.part().len(), 16 + 1);
        assert_eq!(&quarter.part()[..16], &place.part()[..], "the slice's partition lies under its place's");
        assert_eq!(quarter.part()[16], 0);
        assert_eq!(places_part(&[quarter, place.clone()]), place.part());
        let sliver = PlaceRange::Cells { start: [0, 0, 0, 7, 0, 0, 0, 5], end: Some([0, 0, 0, 7, 0, 0, 0, 6]) };
        assert_eq!(sliver.part().len(), 32, "one cell is its whole eight-byte path");
        assert!(PlaceRange::Cells { start: [0, 0, 0, 7, 0, 0, 0, 5], end: Some([0, 0, 0, 7, 0, 0, 0, 5]) }.part().is_empty(), "an empty range");
    }

    #[test]
    fn a_range_is_written_as_prefixes_where_it_moves_whole_places_and_as_cells_otherwise() {
        assert_eq!(PlaceRange::of_cells(7 << 32, 8 << 32), PlaceRange::Prefixes { start: [0, 0, 0, 7], end: Some([0, 0, 0, 8]) });
        assert_eq!(PlaceRange::of_cells(0xc0 << 56, 1 << 64), PlaceRange::Prefixes { start: [0xc0, 0, 0, 0], end: None });
        assert_eq!(PlaceRange::of_cells(7 << 32 | 9, 8 << 32), PlaceRange::Cells { start: (7u64 << 32 | 9).to_be_bytes(), end: Some((8u64 << 32).to_be_bytes()) });
        assert_eq!(PlaceRange::of_cells(7 << 32, 1 << 64), PlaceRange::Prefixes { start: [0, 0, 0, 7], end: None });
        assert_eq!(PlaceRange::of_cells(7 << 32 | 9, 1 << 64), PlaceRange::Cells { start: (7u64 << 32 | 9).to_be_bytes(), end: None });
    }

    #[test]
    fn a_level_0_key_names_its_places_partition_and_home_s_is_today_s() {
        use crate::table_keys::TrieKey;
        use rtdb_value::coord::Version;
        let sixteenth = PlaceRange::Prefixes { start: [0x40, 0, 0, 0], end: Some([0x50, 0, 0, 0]) };
        let key = TrieKey::l0_in(sixteenth.part(), Version(5)).unwrap();
        assert_eq!(key.part(), &[1, 0][..]);
        assert_eq!(key.level(), 0);
        assert_eq!(key.to_string().parse::<TrieKey>().unwrap(), key);
        assert_eq!(TrieKey::l0_in(PlaceRange::Home.part(), Version(5)).unwrap(), TrieKey::l0(Version(5)).unwrap());
    }
}
