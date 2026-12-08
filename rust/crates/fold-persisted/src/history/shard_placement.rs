//! The versioned placement map of a database of more than one shard (SHARD-v1 §1, V3, V9): the shard that owns each
//! place, and each shard's current epoch.
//! Only the reserved `Place` record writes it. A database of one shard folds none, and its fold metadata encodes no byte
//! of it.
//!
//! Stage 2 (SHARD-v1 §9 "Moving a shard to stage 2", V7) adds three of home's global records to it: `Prepare`, the
//! database home is about to create for a shard; `Stream`, the database whose log holds a shard's versions above the
//! record's; and `VersionLease`, the bound below which home grants versions and times to a shard that writes its own
//! log. A database that never moved a shard to stage 2 folds none of them, and encodes no byte of them.

use std::collections::BTreeMap;

use prost::Message;
use rtdb_format::{log_record::shard::{PlaceRange, ShardId, ShardRecord}, schema::{Framed, Schema, SchemaId}};
use rtdb_history::{Register, Section};
use rtdb_value::{error::{Anomaly, Result}, id::Place};
use serde::{Deserialize, Serialize};

use crate::{proto, schemas::{SHARD_PLACEMENT_SNAPSHOT_ID, SHARD_PLACEMENT_SNAPSHOT_NAME}};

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
    /// Each shard whose stream lives in its own database (stage 2), by shard number.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    streams: BTreeMap<u32, OwnStream>,
    /// Each database home prepared for a shard (`Prepare`) and named in no `Stream` yet, by shard number: a new home
    /// disposes of one whose shard no `Place` names (SHARD-v1 §9 step 1).
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    prepared: BTreeMap<u32, OwnStream>,
    /// The newest durable `VersionLease` (V7).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    lease: Option<VersionLease>,
}

/// A shard's own database (SHARD-v1 §9, stage 2): its Logkeeper database id, and the version of home's record that
/// named it, above which the shard's versions lie in that database.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct OwnStream {
    pub database: [u8; 16],
    pub since: u64,
}

impl OwnStream {
    pub fn database(&self) -> uuid::Uuid { uuid::Uuid::from_bytes(self.database) }
}

/// V7: home grants no version above `through_version` and no system time above `through_micros` to a shard that writes
/// its own log until a later lease is durable on home's log.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct VersionLease {
    pub through_version: u64,
    pub through_micros: i64,
}

impl ShardPlacement {
    /// A database of one shard has folded no `Place`.
    pub fn is_absent(&self) -> bool {
        self.version == 0 && self.ranges.is_empty() && self.epochs.is_empty() && self.streams.is_empty() && self.prepared.is_empty()
            && self.lease.is_none()
    }

    /// `shard`'s own database, where its stream lives in stage 2; `None` for a shard whose stream is in home's log.
    pub fn stream_of(&self, shard: ShardId) -> Option<OwnStream> { self.streams.get(&shard.0).copied() }

    /// Every shard whose stream lives in its own database, in shard order.
    pub fn own_streams(&self) -> impl Iterator<Item = (ShardId, OwnStream)> + '_ {
        self.streams.iter().map(|(&shard, &stream)| (ShardId(shard), stream))
    }

    /// Every database home prepared and has not named in a `Stream`, by shard.
    pub fn prepared(&self) -> impl Iterator<Item = (ShardId, OwnStream)> + '_ {
        self.prepared.iter().map(|(&shard, &stream)| (ShardId(shard), stream))
    }

    /// The newest durable version lease (V7), `None` before the first.
    pub fn lease(&self) -> Option<VersionLease> { self.lease }

    /// Folds the `Prepare` at version `at`: home is about to create `database` for `shard`. Home's own stream is its
    /// database's log, so home is never prepared.
    pub(crate) fn prepare(&mut self, shard: ShardId, database: [u8; 16], at: u64) -> Result<()> {
        if shard == ShardId::HOME {
            return Err(Anomaly::incorrect(PLACEMENT_INVALID, "Home's stream is its own database's log"));
        }
        self.prepared.insert(shard.0, OwnStream { database, since: at });
        Ok(())
    }

    /// Folds the `Stream` at version `at`: above it, `shard`'s versions lie in `database`. The nil id gives the stream
    /// back to home's log, as a shard that merged back into home leaves it.
    pub(crate) fn stream(&mut self, shard: ShardId, database: [u8; 16], at: u64) -> Result<()> {
        if shard == ShardId::HOME {
            return Err(Anomaly::incorrect(PLACEMENT_INVALID, "Home's stream is its own database's log"));
        }
        if self.streams.get(&shard.0).is_some_and(|current| at <= current.since) {
            return Err(Anomaly::fault("rtdb/transaction-order", "A Stream folds above the shard's last one"));
        }
        self.prepared.remove(&shard.0);
        if database == [0; 16] {
            self.streams.remove(&shard.0);
        } else {
            self.streams.insert(shard.0, OwnStream { database, since: at });
        }
        Ok(())
    }

    /// Folds a `VersionLease`: a lease never shrinks, so an older one folded late changes nothing.
    pub(crate) fn leased(&mut self, lease: VersionLease) {
        self.lease = Some(match self.lease {
            Some(current) => VersionLease {
                through_version: current.through_version.max(lease.through_version),
                through_micros: current.through_micros.max(lease.through_micros),
            },
            None => lease,
        });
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
    pub(crate) fn place(&mut self, places: &[PlacedRange], shard: ShardId, epoch: u64, at: u64) -> Result<()> {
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

impl ShardPlacement {
    /// Folds the SHARD-v1 record of the frame at version `at` (Pass B §3.4, SHARD-v1 §9, V7): a `Place`, `Prepare`,
    /// `Stream` or `VersionLease` changes the map, and every other shard record leaves it as it was. A refusal leaves
    /// the map as it was.
    pub fn fold_record(&self, record: &ShardRecord, at: u64) -> Result<Self> {
        let mut next = self.clone();
        match record {
            ShardRecord::Place { places, shard, epoch } => {
                next.place(&places.iter().map(PlacedRange::from).collect::<Vec<_>>(), *shard, *epoch, at)?;
            }
            ShardRecord::Prepare { shard, database } => next.prepare(*shard, database.into_bytes(), at)?,
            ShardRecord::Stream { shard, database } => next.stream(*shard, database.into_bytes(), at)?,
            ShardRecord::VersionLease { through_version, through_micros } => {
                next.leased(VersionLease { through_version: *through_version, through_micros: *through_micros });
            }
            ShardRecord::Slot { .. } | ShardRecord::Settle { .. } | ShardRecord::Apply { .. } | ShardRecord::Void { .. }
            | ShardRecord::Adopted { .. } => {}
        }
        Ok(next)
    }
}

/// The host register of the placement map (Pass B §3.4): it claims no section family, since SHARD-v1's records stay
/// the frame's `Record::Shard`, which the host head folds through [`ShardPlacement::fold_record`].
impl Register<crate::history::IndexHead> for ShardPlacement {
    const FAMILIES: &'static [&'static str] = &[];
    const SNAPSHOT: &'static str = SHARD_PLACEMENT_SNAPSHOT_NAME;

    fn fold(&self, section: &Section, _: &crate::history::IndexHead) -> Result<Self> {
        Err(Anomaly::incorrect("rtdb.history/invalid-fold", format!("The placement map claims no section family {}", section.family())))
    }

    fn snapshot(&self, _: &crate::history::IndexHead) -> Result<Section> { Ok(Framed::encode(self)?.into_untyped()) }

    fn restore(snapshot: &Section, _: &crate::history::IndexHead) -> Result<Self> { snapshot.decode() }
}

impl Schema for ShardPlacement {
    const NAME: &'static str = SHARD_PLACEMENT_SNAPSHOT_NAME;
    const ID: SchemaId = SHARD_PLACEMENT_SNAPSHOT_ID;

    fn encode(&self) -> Result<Vec<u8>> {
        let stream = |(&shard, stream): (&u32, &OwnStream)| proto::OwnStreamEntry {
            shard: Some(shard), database: Some(stream.database.to_vec()), since: Some(stream.since),
        };
        Ok(proto::ShardPlacementSnapshot {
            version: Some(self.version),
            ranges: self.ranges.iter().map(|(&start, &(end, shard))| proto::PlacedRangeEntry {
                start: Some(start), end: Some(end), shard: Some(shard),
            }).collect(),
            epochs: self.epochs.iter().map(|(&shard, &epoch)| proto::ShardEpochEntry { shard: Some(shard), epoch: Some(epoch) }).collect(),
            streams: self.streams.iter().map(stream).collect(),
            prepared: self.prepared.iter().map(stream).collect(),
            lease: self.lease.map(|lease| proto::VersionLeaseEntry {
                through_version: Some(lease.through_version), through_micros: Some(lease.through_micros),
            }),
        }.encode_to_vec())
    }

    /// Refuses any absent field, a range that is empty, reaches past the top of the prefix space, overlaps another or
    /// belongs to home, a shard named twice, and home given an epoch or a stream.
    fn try_decode(bytes: &[u8]) -> Result<Self> {
        let snapshot = proto::ShardPlacementSnapshot::decode(bytes).map_err(|error| invalid_snapshot(error.to_string()))?;
        let field = |name: &str| invalid_snapshot(format!("The placement snapshot requires {name}"));
        let not_home = |shard: u32| if shard == ShardId::HOME.0 { Err(invalid_snapshot("Home's placement is implicit")) } else { Ok(shard) };
        let mut ranges = BTreeMap::new();
        let mut reached = 0;
        for range in snapshot.ranges {
            let (start, end) = (range.start.ok_or_else(|| field("a range start"))?, range.end.ok_or_else(|| field("a range end"))?);
            let shard = not_home(range.shard.ok_or_else(|| field("a range owner"))?)?;
            if u64::from(start) < reached || u64::from(start) >= end || end > TOP {
                return Err(invalid_snapshot("Placement ranges must be nonempty, disjoint and in prefix order"));
            }
            reached = end;
            ranges.insert(start, (end, shard));
        }
        let mut epochs = BTreeMap::new();
        for entry in snapshot.epochs {
            let shard = not_home(entry.shard.ok_or_else(|| field("an epoch's shard"))?)?;
            if epochs.insert(shard, entry.epoch.ok_or_else(|| field("an epoch"))?).is_some() {
                return Err(invalid_snapshot("A shard has one epoch"));
            }
        }
        let streams = |entries: Vec<proto::OwnStreamEntry>| {
            let mut streams = BTreeMap::new();
            for entry in entries {
                let shard = not_home(entry.shard.ok_or_else(|| field("a stream's shard"))?)?;
                let database = entry.database.and_then(|bytes| bytes.try_into().ok()).ok_or_else(|| field("a 16-byte stream database"))?;
                let stream = OwnStream { database, since: entry.since.ok_or_else(|| field("a stream's version"))? };
                if streams.insert(shard, stream).is_some() {
                    return Err(invalid_snapshot("A shard has one stream"));
                }
            }
            Ok(streams)
        };
        Ok(Self {
            version: snapshot.version.ok_or_else(|| field("its version"))?,
            ranges,
            epochs,
            streams: streams(snapshot.streams)?,
            prepared: streams(snapshot.prepared)?,
            lease: snapshot.lease.map(|lease| Ok::<_, Anomaly>(VersionLease {
                through_version: lease.through_version.ok_or_else(|| field("a lease's version"))?,
                through_micros: lease.through_micros.ok_or_else(|| field("a lease's time"))?,
            })).transpose()?,
        })
    }
}

fn invalid_snapshot(message: impl Into<String>) -> Anomaly {
    Anomaly::incorrect("rtdb.shard/invalid-placement-snapshot", message)
}

/// The fold of the `Place` record at version `at` that gives `places` to `shard` under `epoch`.
pub fn place_effect(places: &[PlaceRange], shard: ShardId, epoch: u64, at: u64) -> crate::meta::FoldMetaEffect {
    crate::meta::FoldMetaEffect::PlaceShard { places: places.iter().map(PlacedRange::from).collect(), shard: shard.0, epoch, at }
}

/// The fold of the `Prepare` record at version `at` (SHARD-v1 §9 step 1).
pub fn prepare_effect(shard: ShardId, database: uuid::Uuid, at: u64) -> crate::meta::FoldMetaEffect {
    crate::meta::FoldMetaEffect::PrepareShard { shard: shard.0, database: database.into_bytes(), at }
}

/// The fold of the `Stream` record at version `at` (SHARD-v1 §9 "Moving a shard to stage 2").
pub fn stream_effect(shard: ShardId, database: uuid::Uuid, at: u64) -> crate::meta::FoldMetaEffect {
    crate::meta::FoldMetaEffect::StreamShard { shard: shard.0, database: database.into_bytes(), at }
}

/// The fold of a `VersionLease` record (V7).
pub fn lease_effect(through_version: u64, through_micros: i64) -> crate::meta::FoldMetaEffect {
    crate::meta::FoldMetaEffect::LeaseVersions { through_version, through_micros }
}

/// Removes `[start, end)` from `ranges`, keeping the parts of each overlapped range outside it.
fn carve(ranges: &mut BTreeMap<u32, (u64, u32)>, start: u32, end: u64) {
    let overlapped: Vec<(u32, u64, u32)> = ranges.range(..)
        .filter(|&(&first, &(last, _))| u64::from(first) < end && u64::from(start) < last)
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
        use crate::{history::DbHead, meta::FoldMetaEffect};
        let meta = DbHead::genesis([1; 16]);
        let mut bytes = Vec::new();
        ciborium::into_writer(&meta, &mut bytes).unwrap();
        let wire: ciborium::Value = ciborium::from_reader(bytes.as_slice()).unwrap();
        let ciborium::Value::Map(fields) = &wire else { panic!("fold metadata encodes a map") };
        assert!(fields.iter().all(|(key, _)| key.as_text() != Some("shard_placement")), "N = 1 writes no placement byte");
        let placed = meta.apply(FoldMetaEffect::PlaceShard { places: vec![prefixes(1, Some(9))], shard: 1, epoch: 1, at: 4 }).unwrap();
        bytes.clear();
        ciborium::into_writer(&placed, &mut bytes).unwrap();
        let decoded: DbHead = ciborium::from_reader(bytes.as_slice()).unwrap();
        assert_eq!(decoded.shard_placement(), placed.shard_placement());
        assert_eq!(decoded.shard_placement().owner(at(3)), Owner { shard: ShardId(1), epoch: Some(1) });
    }

    #[test]
    fn a_stream_moves_a_shard_to_its_own_database_and_the_nil_id_gives_it_back() {
        let mut placement = ShardPlacement::default();
        placement.prepare(ShardId(1), [9; 16], 3).unwrap();
        assert_eq!(placement.prepared().collect::<Vec<_>>(), vec![(ShardId(1), OwnStream { database: [9; 16], since: 3 })]);
        assert!(!placement.is_absent());
        placement.stream(ShardId(1), [9; 16], 4).unwrap();
        assert_eq!(placement.prepared().count(), 0, "a Stream names the prepared database");
        assert_eq!(placement.stream_of(ShardId(1)), Some(OwnStream { database: [9; 16], since: 4 }));
        assert_eq!(placement.stream(ShardId(1), [8; 16], 4).unwrap_err().code, "rtdb/transaction-order");
        placement.stream(ShardId(1), [0; 16], 9).unwrap();
        assert_eq!(placement.stream_of(ShardId(1)), None, "the nil id gives the stream back to home's log");
        assert_eq!(placement.prepare(ShardId::HOME, [1; 16], 10).unwrap_err().code, PLACEMENT_INVALID);
        assert_eq!(placement.stream(ShardId::HOME, [1; 16], 10).unwrap_err().code, PLACEMENT_INVALID);
    }

    #[test]
    fn a_version_lease_never_shrinks() {
        let mut placement = ShardPlacement::default();
        placement.leased(VersionLease { through_version: 100, through_micros: 50 });
        placement.leased(VersionLease { through_version: 90, through_micros: 70 });
        assert_eq!(placement.lease(), Some(VersionLease { through_version: 100, through_micros: 70 }));
    }

    #[test]
    fn fold_metadata_without_stage_2_encodes_no_stream_byte_and_round_trips_one() {
        use crate::{history::DbHead, meta::FoldMetaEffect};
        let placed = DbHead::genesis([1; 16])
            .apply(FoldMetaEffect::PlaceShard { places: vec![prefixes(1, Some(9))], shard: 1, epoch: 1, at: 4 }).unwrap();
        let mut bytes = Vec::new();
        ciborium::into_writer(placed.shard_placement(), &mut bytes).unwrap();
        let wire: ciborium::Value = ciborium::from_reader(bytes.as_slice()).unwrap();
        let ciborium::Value::Map(fields) = &wire else { panic!("the placement encodes a map") };
        assert!(fields.iter().all(|(key, _)| !matches!(key.as_text(), Some("streams" | "prepared" | "lease"))),
            "stage 1 writes no stage-2 byte");
        let moved = placed.apply(stream_effect(ShardId(1), uuid::Uuid::from_u128(5), 6)).unwrap()
            .apply(lease_effect(1_000, 2_000)).unwrap();
        bytes.clear();
        ciborium::into_writer(&moved, &mut bytes).unwrap();
        let decoded: DbHead = ciborium::from_reader(bytes.as_slice()).unwrap();
        assert_eq!(decoded.shard_placement(), moved.shard_placement());
        assert_eq!(decoded.shard_placement().stream_of(ShardId(1)).unwrap().since, 6);
        assert_eq!(decoded.shard_placement().lease(), Some(VersionLease { through_version: 1_000, through_micros: 2_000 }));
    }

    #[test]
    fn the_placement_register_folds_the_frame_s_shard_record_and_round_trips_its_snapshot() {
        let empty = ShardPlacement::default();
        let place = ShardRecord::Place {
            places: vec![PlaceRange::Prefixes { start: [0x40, 0, 0, 0], end: Some([0x80, 0, 0, 0]) }], shard: ShardId(1), epoch: 2,
        };
        let placed = empty.fold_record(&place, 5).unwrap();
        assert_eq!(placed.owner(at(0x4000_0000)), Owner { shard: ShardId(1), epoch: Some(2) });
        let staged = placed.fold_record(&ShardRecord::Prepare { shard: ShardId(1), database: uuid::Uuid::from_u128(7) }, 6).unwrap()
            .fold_record(&ShardRecord::Stream { shard: ShardId(1), database: uuid::Uuid::from_u128(7) }, 7).unwrap()
            .fold_record(&ShardRecord::VersionLease { through_version: 9, through_micros: 10 }, 8).unwrap()
            .fold_record(&ShardRecord::Void { slot: 3 }, 9).unwrap();
        assert_eq!(staged.stream_of(ShardId(1)).map(|stream| stream.since), Some(7));
        assert_eq!(ShardPlacement::try_decode(&staged.encode().unwrap()).unwrap(), staged);
        assert_eq!(ShardPlacement::try_decode(&empty.encode().unwrap()).unwrap(), empty);
        assert_eq!(placed.fold_record(&place, 5).unwrap_err().code, "rtdb/transaction-order", "a refused Place leaves the map");
    }

    #[test]
    fn a_placement_snapshot_with_overlapping_or_home_owned_ranges_is_refused() {
        let snapshot = |ranges: Vec<(u32, u64, u32)>| proto::ShardPlacementSnapshot {
            version: Some(1),
            ranges: ranges.into_iter().map(|(start, end, shard)| proto::PlacedRangeEntry { start: Some(start), end: Some(end), shard: Some(shard) }).collect(),
            ..Default::default()
        }.encode_to_vec();
        assert!(ShardPlacement::try_decode(&snapshot(vec![(0, 10, 1), (10, 20, 2)])).is_ok());
        for refused in [vec![(0, 10, 1), (5, 20, 2)], vec![(4, 4, 1)], vec![(0, TOP + 1, 1)], vec![(0, 10, 0)]] {
            assert_eq!(ShardPlacement::try_decode(&snapshot(refused)).unwrap_err().code, "rtdb.shard/invalid-placement-snapshot");
        }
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
