//! The versioned placement map of a database of more than one shard (SHARD-v1 §1, V3, V9): the shard that owns each
//! place, and each shard's current epoch.
//! Only the reserved `Place` record writes it. A database of one shard folds none, and its fold metadata encodes no byte
//! of it.

use std::collections::BTreeMap;

use rtdb_format::log_record::shard::{PlaceRange, ShardId};
use rtdb_value::{error::{Anomaly, Result}, id::Place};
use serde::{Deserialize, Serialize};

/// The refusal of a `Place` record that the placement map cannot fold: an empty prefix range, `Home` given to a shard
/// other than home, or an epoch below the shard's current one.
pub const PLACEMENT_INVALID: &str = "rtdb.shard/placement-invalid";

/// The top of the four-byte prefix space, the exclusive end of a range that reaches it.
const TOP: u64 = 1 << 32;

/// A place range as the placement map keeps it: `Home`, or the four-byte iid prefixes `[start, end)` read big-endian,
/// `end` `None` reaching the top of the prefix space.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum PlacedRange {
    Home,
    Prefixes { start: u32, end: Option<u32> },
}

impl From<&PlaceRange> for PlacedRange {
    fn from(range: &PlaceRange) -> Self {
        match range {
            PlaceRange::Home => Self::Home,
            PlaceRange::Prefixes { start, end } => Self::Prefixes {
                start: u32::from_be_bytes(*start),
                end: end.map(u32::from_be_bytes),
            },
        }
    }
}

impl PlacedRange {
    /// Whether `place` falls in this range.
    pub fn holds(&self, place: Place) -> bool {
        match (self, place) {
            (Self::Home, Place::Home) => true,
            (Self::Prefixes { start, end }, Place::At(prefix)) => {
                let prefix = u64::from(u32::from_be_bytes(prefix));
                u64::from(*start) <= prefix && prefix < end.map_or(TOP, u64::from)
            }
            _ => false,
        }
    }
}

/// The shard that owns a place, under the epoch the placement map names for it. Home's epoch is its writer epoch,
/// which the map never holds, so it is `None` there.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Owner {
    pub shard: ShardId,
    pub epoch: Option<u64>,
}

/// The placement map: disjoint prefix ranges, each owned by a shard other than home, and each such shard's current
/// epoch. Home owns `Home` and every prefix no range covers.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ShardPlacement {
    /// The version of the last `Place` folded, 0 while none has.
    version: u64,
    /// By the range's first prefix: its exclusive end, up to `2^32`, and the shard that owns it.
    ranges: BTreeMap<u32, (u64, u32)>,
    /// Each shard's current epoch, by shard number. Home has none here.
    epochs: BTreeMap<u32, u64>,
}

impl ShardPlacement {
    /// A database of one shard has folded no `Place`.
    pub fn is_absent(&self) -> bool {
        self.version == 0 && self.ranges.is_empty() && self.epochs.is_empty()
    }

    /// The version of the last `Place` folded: the map's version, which a `Moved` refusal names.
    pub fn version(&self) -> u64 { self.version }

    /// The shard that owns `place`, and its epoch.
    pub fn owner(&self, place: Place) -> Owner {
        let Place::At(prefix) = place else { return self.home() };
        let prefix = u32::from_be_bytes(prefix);
        match self.ranges.range(..=prefix).next_back() {
            Some((_, &(end, shard))) if u64::from(prefix) < end => {
                let shard = ShardId(shard);
                Owner { shard, epoch: self.epoch(shard) }
            }
            _ => self.home(),
        }
    }

    /// The current epoch of `shard`, `None` for home and for a shard no `Place` named.
    pub fn epoch(&self, shard: ShardId) -> Option<u64> {
        if shard == ShardId::HOME { None } else { self.epochs.get(&shard.0).copied() }
    }

    /// Every shard other than home that a `Place` named, in shard order.
    pub fn shards(&self) -> impl Iterator<Item = ShardId> + '_ { self.epochs.keys().map(|&shard| ShardId(shard)) }

    /// The prefix ranges `shard` owns, in prefix order; home's are every prefix no other shard's range covers.
    pub fn ranges_of(&self, shard: ShardId) -> Vec<PlacedRange> {
        self.ranges.iter().filter(|(_, (_, owner))| *owner == shard.0)
            .map(|(&start, &(end, _))| PlacedRange::Prefixes { start, end: u32::try_from(end).ok() })
            .collect()
    }

    /// Folds the `Place` at version `at`: from it, `places` belong to `shard` under `epoch`.
    /// A range given back to home leaves the map; every other range is carved out of the ranges it overlaps.
    /// A refusal leaves the map as it was.
    pub(super) fn place(&mut self, places: &[PlacedRange], shard: ShardId, epoch: u64, at: u64) -> Result<()> {
        if at <= self.version {
            return Err(Anomaly::fault("rtdb/transaction-order", "A Place folds above the placement map's version"));
        }
        let invalid = |message: &str| Anomaly::incorrect(PLACEMENT_INVALID, message.to_owned());
        if shard != ShardId::HOME && self.epochs.get(&shard.0).is_some_and(|current| epoch < *current) {
            return Err(invalid("A Place names an epoch below the shard's current one"));
        }
        let mut next = self.ranges.clone();
        for range in places {
            let (start, end) = match *range {
                PlacedRange::Home if shard == ShardId::HOME => continue,
                PlacedRange::Home => return Err(invalid("Home stays with home")),
                PlacedRange::Prefixes { start, end } => (start, end.map_or(TOP, u64::from)),
            };
            if u64::from(start) >= end {
                return Err(invalid("A Place names an empty prefix range"));
            }
            carve(&mut next, start, end);
            if shard != ShardId::HOME {
                next.insert(start, (end, shard.0));
            }
        }
        self.ranges = next;
        if shard != ShardId::HOME {
            self.epochs.insert(shard.0, epoch);
        }
        self.version = at;
        Ok(())
    }

    fn home(&self) -> Owner { Owner { shard: ShardId::HOME, epoch: None } }
}

/// The fold of the `Place` record at version `at` that gives `places` to `shard` under `epoch`.
pub fn place_effect(places: &[PlaceRange], shard: ShardId, epoch: u64, at: u64) -> super::FoldMetaEffect {
    super::FoldMetaEffect::PlaceShard { places: places.iter().map(PlacedRange::from).collect(), shard: shard.0, epoch, at }
}

/// Removes `[start, end)` from `ranges`, keeping the parts of each overlapped range outside it.
fn carve(ranges: &mut BTreeMap<u32, (u64, u32)>, start: u32, end: u64) {
    let overlapped: Vec<(u32, u64, u32)> = ranges.range(..)
        .filter(|(&first, &(last, _))| u64::from(first) < end && u64::from(start) < last)
        .map(|(&first, &(last, shard))| (first, last, shard))
        .collect();
    for (first, last, shard) in overlapped {
        ranges.remove(&first);
        if first < start {
            ranges.insert(first, (u64::from(start), shard));
        }
        if end < last {
            // `end < last <= 2^32`, so `end` is a prefix.
            ranges.insert(end as u32, (last, shard));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn prefixes(start: u32, end: Option<u32>) -> PlacedRange { PlacedRange::Prefixes { start, end } }

    fn at(prefix: u32) -> Place { Place::At(prefix.to_be_bytes()) }

    #[test]
    fn an_unplaced_database_has_no_placement_and_everything_is_home_s() {
        let placement = ShardPlacement::default();
        assert!(placement.is_absent());
        assert_eq!(placement.owner(Place::Home), Owner { shard: ShardId::HOME, epoch: None });
        assert_eq!(placement.owner(at(7)).shard, ShardId::HOME);
    }

    #[test]
    fn a_place_moves_its_ranges_and_sets_the_shard_s_epoch() {
        let mut placement = ShardPlacement::default();
        placement.place(&[prefixes(0x4000_0000, Some(0x8000_0000))], ShardId(1), 3, 10).unwrap();
        assert_eq!(placement.version(), 10);
        assert_eq!(placement.owner(at(0x4000_0000)), Owner { shard: ShardId(1), epoch: Some(3) });
        assert_eq!(placement.owner(at(0x7fff_ffff)).shard, ShardId(1));
        assert_eq!(placement.owner(at(0x8000_0000)).shard, ShardId::HOME, "the end is exclusive");
        assert_eq!(placement.owner(at(0x3fff_ffff)).shard, ShardId::HOME);

        // A split carves a range out of shard 1's.
        placement.place(&[prefixes(0x5000_0000, Some(0x6000_0000))], ShardId(2), 1, 12).unwrap();
        assert_eq!(placement.owner(at(0x4fff_ffff)).shard, ShardId(1));
        assert_eq!(placement.owner(at(0x5000_0000)), Owner { shard: ShardId(2), epoch: Some(1) });
        assert_eq!(placement.owner(at(0x6000_0000)).shard, ShardId(1));
        assert_eq!(placement.ranges_of(ShardId(1)), vec![prefixes(0x4000_0000, Some(0x5000_0000)), prefixes(0x6000_0000, Some(0x8000_0000))]);

        // A merge gives shard 2's range back to home.
        placement.place(&[prefixes(0x5000_0000, Some(0x6000_0000))], ShardId::HOME, 0, 14).unwrap();
        assert_eq!(placement.owner(at(0x5000_0000)).shard, ShardId::HOME);

        // A range reaching the top of the prefix space.
        placement.place(&[prefixes(0xc000_0000, None)], ShardId(3), 1, 15).unwrap();
        assert_eq!(placement.owner(at(u32::MAX)).shard, ShardId(3));
    }

    #[test]
    fn a_failover_place_bumps_the_epoch_and_an_older_epoch_is_refused() {
        let mut placement = ShardPlacement::default();
        let range = [prefixes(0, Some(0x1000))];
        placement.place(&range, ShardId(1), 1, 5).unwrap();
        placement.place(&range, ShardId(1), 2, 6).unwrap();
        assert_eq!(placement.owner(at(1)).epoch, Some(2));
        let before = placement.clone();
        let refused = placement.place(&range, ShardId(1), 1, 7).unwrap_err();
        assert_eq!(refused.code, PLACEMENT_INVALID);
        assert_eq!(placement, before, "a refusal leaves the map as it was");
    }

    #[test]
    fn a_place_refuses_home_for_another_shard_an_empty_range_and_a_version_that_does_not_advance() {
        let mut placement = ShardPlacement::default();
        assert_eq!(placement.place(&[PlacedRange::Home], ShardId(1), 1, 3).unwrap_err().code, PLACEMENT_INVALID);
        assert_eq!(placement.place(&[prefixes(5, Some(5))], ShardId(1), 1, 3).unwrap_err().code, PLACEMENT_INVALID);
        placement.place(&[prefixes(5, Some(9))], ShardId(1), 1, 3).unwrap();
        assert_eq!(placement.place(&[prefixes(9, Some(12))], ShardId(1), 1, 3).unwrap_err().code, "rtdb/transaction-order");
        placement.place(&[PlacedRange::Home], ShardId::HOME, 0, 4).unwrap();
    }

    #[test]
    fn fold_metadata_encodes_no_placement_until_a_place_folds_and_round_trips_one() {
        use super::super::{FoldMeta, FoldMetaEffect};
        let meta = FoldMeta::new([1; 16]);
        let mut bytes = Vec::new();
        ciborium::into_writer(&meta, &mut bytes).unwrap();
        let wire: ciborium::Value = ciborium::from_reader(bytes.as_slice()).unwrap();
        let ciborium::Value::Map(fields) = &wire else { panic!("fold metadata encodes a map") };
        assert!(fields.iter().all(|(key, _)| key.as_text() != Some("shard_placement")), "N = 1 writes no placement byte");
        let placed = meta.apply(FoldMetaEffect::PlaceShard { places: vec![prefixes(1, Some(9))], shard: 1, epoch: 1, at: 4 }).unwrap();
        bytes.clear();
        ciborium::into_writer(&placed, &mut bytes).unwrap();
        let decoded: FoldMeta = ciborium::from_reader(bytes.as_slice()).unwrap();
        assert_eq!(decoded.shard_placement(), placed.shard_placement());
        assert_eq!(decoded.shard_placement().owner(at(3)), Owner { shard: ShardId(1), epoch: Some(1) });
    }

    #[test]
    fn a_place_range_converts_from_the_record_s_big_endian_prefixes() {
        let range = PlaceRange::Prefixes { start: [0x40, 0, 0, 1], end: None };
        assert_eq!(PlacedRange::from(&range), prefixes(0x4000_0001, None));
        assert_eq!(PlacedRange::from(&PlaceRange::Home), PlacedRange::Home);
        assert!(prefixes(0x4000_0001, None).holds(at(u32::MAX)));
        assert!(!prefixes(0x4000_0001, None).holds(Place::Home));
        assert!(PlacedRange::Home.holds(Place::Home));
    }
}
