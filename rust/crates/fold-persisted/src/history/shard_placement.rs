//! The versioned placement map of a database of more than one shard (SHARD-v1 §1, V3, V9): the shard that owns each
//! place, and each shard's current epoch.
//! Only the reserved `Place` record writes it. A database of one shard folds none, and its fold metadata encodes no byte
//! of it.
//!
//! Stage 2 (SHARD-v1 §9 "Moving a shard to stage 2", V7) adds three of home's global records to it: `Prepare`, the
//! database home is about to create for a shard; `Stream`, the database whose log holds a shard's versions above the
//! record's; and the `Mark` (SHARD-v2 §3), whose lease is the bound below which home grants versions and times to a
//! shard that writes its own log, and whose last grants the map folds so that a home root checkpoint carries the full
//! vector. A database that never moved a shard to stage 2 folds none of them, and encodes no byte of them.

use std::{collections::{BTreeMap, BTreeSet}, sync::Arc};

use prost::Message;
use rtdb_format::log_record::shard::{LastGrant, PlaceRange, ShardId, ShardRecord};
use rtdb_value::schema::{Framed, Schema, SchemaId};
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
///
/// **Granularity.** A place is one four-byte iid prefix, and a place is never split: a range moves whole, so a `Place`
/// range boundary is always a prefix boundary, never inside one prefix's rows, and every row of a place has one owner at
/// every version. The `Place` fold ([`ShardPlacement::place`]) carves ranges only at the whole-prefix `start` and `end`
/// the record names, and no record names a finer cut.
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
    /// The lease of the newest durable `Mark` (V7).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    lease: Option<VersionLease>,
    /// The `w` of the newest durable `Mark` (SHARD-v2 §3): every grant at or below it is accounted for in `last_grants`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    mark_w: Option<u64>,
    /// The last version granted to each shard at which it owes a record, as the durable Marks list them, by shard
    /// number. A full Mark replaces it, a delta sets the shards it lists.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    last_grants: BTreeMap<u32, u64>,
    /// The version of the newest `Place` that bumped each shard's epoch, by shard number: a shard fenced at or past a
    /// version is complete through it whatever its stream holds (V5').
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    fences: BTreeMap<u32, u64>,
    /// The units an erase by unit closed, by the unit's digest (`rtdb_value::unit_digest::UnitDigest`), each with the
    /// version of the erase's global record, which every shard stamps at its own version (SHARD-v2 A13): the shard's
    /// erased-units ledger, which its writer reads at the version below a decision and a replay of home's log rebuilds.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    erased_units: BTreeMap<[u8; 32], u64>,
    /// The node that holds each shard's writer seat, by shard number, as the `Place` that seated it recorded it
    /// (SHARD-v2 R4). A shard that runs in home's process has none. The seat is set by the same record as the shard's
    /// ranges and epoch, and a failover's `Place` moves it with the epoch.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    seats: BTreeMap<u32, String>,
    /// Every database that held a shard's stream and gave it back (`Stream` of the nil id, or of another database), by
    /// shard number: the earlier storage incarnations of the shard (SHARD-v2 R1). A history floor receipt covers a shard
    /// only once each of them is collected or gone, so the record outlives the merge that retired the database.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    retired: BTreeMap<u32, BTreeSet<[u8; 16]>>,
    /// Every state of the map since this one began, for [`ShardPlacement::owner_at`]; not persisted.
    #[serde(skip)]
    trail: PlacementTrail,
}

/// The typed event a `Place` leaves in the change feed (SHARD-v2 ix-interface 3): at its version `version`, `places` moved
/// from the shards `from` to `to`. The query layer re-routes the live queries on those places by it and wakes them.
///
/// A failover, a `Place` over the same ranges at epoch + 1, is one too: `from` holds the shard itself and `to` the same
/// shard under its new epoch, because the owner's epoch changed. A `Place` of no range moves no place and emits none.
/// Each `Place` emits exactly one, ordered at its version.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PlacementChange {
    /// The version of the `Place`.
    pub version: u64,
    /// The ranges the `Place` named, as folded.
    pub places: Vec<PlacedRange>,
    /// The shards that owned any of `places` just below `version`, home included where it did.
    pub from: BTreeSet<ShardId>,
    /// The receiving shard and the epoch it holds from `version` (`None` for home).
    pub to: Owner,
}

/// One state of the placement map in the trail of its `Place` folds: the ranges and epochs from `version` until the
/// next step.
#[derive(Clone, Debug)]
struct PlacementStep {
    version: u64,
    ranges: BTreeMap<u32, (u64, u32)>,
    epochs: BTreeMap<u32, u64>,
    /// What the `Place` that made this state moved; `None` for the state the trail began at.
    change: Option<PlacementChange>,
}

/// The versions of the placement map this process folded: what [`ShardPlacement::owner_at`] answers a past cut from.
/// It is derived, never persisted, and equality ignores it: a map restored from a root checkpoint holds none, and
/// answers cuts from its own version on (the checkpoint's map stands for the `Place` records a trimmed home log no
/// longer holds). Empty at N = 1, where no `Place` folds.
#[derive(Clone, Debug, Default)]
struct PlacementTrail(Arc<Vec<PlacementStep>>);

impl PartialEq for PlacementTrail {
    fn eq(&self, _: &Self) -> bool { true }
}

impl Eq for PlacementTrail {}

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
/// its own log until a later lease, carried by a `Mark`, is durable on home's log.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct VersionLease {
    pub through_version: u64,
    pub through_micros: i64,
}

impl ShardPlacement {
    /// A database of one shard has folded no `Place`.
    pub fn is_absent(&self) -> bool {
        self.version == 0 && self.ranges.is_empty() && self.epochs.is_empty() && self.streams.is_empty() && self.prepared.is_empty()
            && self.lease.is_none() && self.mark_w.is_none() && self.last_grants.is_empty() && self.fences.is_empty()
            && self.erased_units.is_empty()
            && self.seats.is_empty() && self.retired.is_empty()
    }

    /// The databases that held `shard`'s stream before its current one, in database order (SHARD-v2 R1).
    /// Every retired database with the shard whose stream it held: what a merge disposed of, which a disposal drives to its
    /// receipt until each is erased (SHARD-v2 R1).
    pub fn retired(&self) -> impl Iterator<Item = (ShardId, uuid::Uuid)> + '_ {
        self.retired.iter().flat_map(|(&shard, databases)| {
            databases.iter().map(move |database| (ShardId(shard), uuid::Uuid::from_bytes(*database)))
        })
    }

    pub fn retired_of(&self, shard: ShardId) -> impl Iterator<Item = uuid::Uuid> + '_ {
        self.retired.get(&shard.0).into_iter().flatten().map(|database| uuid::Uuid::from_bytes(*database))
    }

    /// The node that holds `shard`'s writer seat, as its newest `Place` recorded it; `None` for home, for a shard that
    /// runs in home's process, and for a shard no `Place` seated.
    pub fn seat_of(&self, shard: ShardId) -> Option<&str> { self.seats.get(&shard.0).map(String::as_str) }

    /// Whether `node` holds `shard`'s writer seat.
    pub fn is_seated(&self, shard: ShardId, node: &str) -> bool { self.seat_of(shard) == Some(node) }

    /// The shards whose writer seat is `node`, in shard order: what the node starts (SHARD-v2 R4).
    pub fn seated_on<'a>(&'a self, node: &'a str) -> impl Iterator<Item = ShardId> + 'a {
        self.seats.iter().filter(move |(_, seat)| seat.as_str() == node).map(|(&shard, _)| ShardId(shard))
    }

    /// Whether an erase of the unit with `digest` is folded: the unit is closed (SHARD-v2 A13). A shard folds every
    /// global record before any later version, so the map holds the erases stamped below the version it decides at.
    pub fn is_unit_erased(&self, digest: &[u8; 32]) -> bool { self.erased_units.contains_key(digest) }

    /// Closes the units `digests` at the version `at` of the erase's global record; a unit closed already keeps its
    /// first version, so a record folded twice, once in a root and once in a replay, changes nothing.
    pub fn close_units(&self, digests: &[[u8; 32]], at: u64) -> Self {
        let mut next = self.clone();
        for digest in digests {
            next.erased_units.entry(*digest).or_insert(at);
        }
        next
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

    /// The databases home prepared for a shard no `Place` has named (SHARD-v2 §2), by shard: a split that crashed or aborted
    /// between its `Prepare` and its `Place`. Such a database holds nothing but its empty genesis, since nothing is written
    /// into a receiver before the `Place` that names it is durable, so it is disposed of with no history lost.
    pub fn unplaced(&self) -> impl Iterator<Item = (ShardId, OwnStream)> + '_ {
        self.prepared().filter(|(shard, _)| self.epoch(*shard).is_none())
    }

    /// The newest durable version lease (V7), `None` before the first.
    pub fn lease(&self) -> Option<VersionLease> { self.lease }

    /// The `w` of the newest durable Mark (SHARD-v2 §3), `None` before the first.
    pub fn mark_w(&self) -> Option<u64> { self.mark_w }

    /// The last version granted to each shard at which it owes a record, as the durable Marks list them (SHARD-v2 §3):
    /// the full vector a reader starting at a home root takes.
    pub fn last_grants(&self) -> impl Iterator<Item = (ShardId, u64)> + '_ {
        self.last_grants.iter().map(|(&shard, &version)| (ShardId(shard), version))
    }

    /// The last version granted to `shard` that it owes a record at, `None` where no Mark lists it.
    pub fn last_grant(&self, shard: ShardId) -> Option<u64> { self.last_grants.get(&shard.0).copied() }

    /// The version of the newest `Place` that bumped `shard`'s epoch, `0` with none (V9): the shard is complete through
    /// it, since nothing of its old epoch lands after the fence.
    pub fn fenced_through(&self, shard: ShardId) -> u64 { self.fences.get(&shard.0).copied().unwrap_or(0) }

    /// Folds the `Prepare` at version `at`: home is about to create `database` for `shard`. Home's own stream is its
    /// database's log, so home is never prepared.
    pub(crate) fn prepare(&mut self, shard: ShardId, database: [u8; 16], at: u64) -> Result<()> {
        if shard == ShardId::HOME {
            return Err(Anomaly::from_code(crate::errors::PLACEMENT_INVALID, "Home's stream is its own database's log"));
        }
        // A database an earlier `Prepare` named that no `Stream` took up is orphaned by this one: it is retired, so its
        // disposal is driven to a receipt from the record as a merged shard's is, and it is never forgotten (SHARD-v2 §2).
        let orphan = self.prepared.insert(shard.0, OwnStream { database, since: at }).map(|own| own.database).filter(|old| *old != database);
        if let Some(orphan) = orphan {
            self.retired.entry(shard.0).or_default().insert(orphan);
        }
        Ok(())
    }

    /// Folds the `Stream` at version `at`: above it, `shard`'s versions lie in `database`. The nil id gives the stream
    /// back to home's log, as a shard that merged back into home leaves it.
    pub(crate) fn stream(&mut self, shard: ShardId, database: [u8; 16], at: u64) -> Result<()> {
        if shard == ShardId::HOME {
            return Err(Anomaly::from_code(crate::errors::PLACEMENT_INVALID, "Home's stream is its own database's log"));
        }
        if self.streams.get(&shard.0).is_some_and(|current| at <= current.since) {
            return Err(Anomaly::from_code(crate::errors::TRANSACTION_ORDER, "A Stream folds above the shard's last one"));
        }
        // A `Stream` that names another database than the one prepared leaves the prepared one orphaned: retired likewise.
        if let Some(orphan) = self.prepared.remove(&shard.0).map(|own| own.database).filter(|old| *old != database) {
            self.retired.entry(shard.0).or_default().insert(orphan);
        }
        if let Some(gave) = self.streams.get(&shard.0).map(|current| current.database).filter(|gave| *gave != database) {
            self.retired.entry(shard.0).or_default().insert(gave);
        }
        if database == [0; 16] {
            self.streams.remove(&shard.0);
        } else {
            self.streams.insert(shard.0, OwnStream { database, since: at });
        }
        Ok(())
    }

    /// Folds a `Mark` (SHARD-v2 §3). Its lease never shrinks, so an older one folded late changes nothing; a lease of
    /// version 0 is no lease (a Mark written before any lease). A full vector replaces the one the map holds, a delta
    /// sets the shards it lists, and the map's `w` never falls. A shard's last grant is the last version granted to it
    /// that is not a hole, so a later Mark may list a lower one than an earlier did once a grant was released; a
    /// predicted participant (an entry with `owed`) is at least the version it owes its copy at.
    pub(crate) fn marked(&mut self, w: u64, lease: VersionLease, last_grant: &LastGrant) {
        if lease.through_version > 0 {
            self.leased(lease);
        }
        if last_grant.is_full() {
            self.last_grants.clear();
        }
        for grant in last_grant.grants().iter().filter(|grant| grant.owed.is_none()) {
            self.last_grants.insert(grant.shard.0, grant.version);
        }
        for grant in last_grant.grants().iter().filter(|grant| grant.owed.is_some()) {
            let held = self.last_grants.entry(grant.shard.0).or_insert(0);
            *held = (*held).max(grant.version);
        }
        self.mark_w = Some(self.mark_w.map_or(w, |held| held.max(w)));
    }

    fn leased(&mut self, lease: VersionLease) {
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

    /// The shard that owns `place` at the cut `at`, and its epoch then: the map as the `Place` records at or below `at`
    /// left it, so a place moved by a `Place` at `v` has its old owner at `v - 1` and its new one at `v`, and a failover
    /// (a `Place` over the same ranges at epoch + 1) changes the epoch at its version. Home owns `Place::Home` and every
    /// prefix no range covers, with no epoch here.
    ///
    /// Answers from the `Place` records this map folded, or from the map a root checkpoint restored it from when home's
    /// log is trimmed: a cut below the version that map stands at is refused [`crate::errors::PLACEMENT_TRIMMED`]. A
    /// database of one shard folded no `Place`, so it answers home at every cut.
    pub fn owner_at(&self, place: Place, at: u64) -> Result<Owner> {
        let step = self.step_at(at)?;
        let Place::At(prefix) = place else { return Ok(self.home()) };
        let prefix = u32::from_be_bytes(prefix);
        let (ranges, epochs) = step.map_or((&self.ranges, &self.epochs), |step| (&step.ranges, &step.epochs));
        Ok(match ranges.range(..=prefix).next_back() {
            Some((_, &(end, shard))) if u64::from(prefix) < end => Owner { shard: ShardId(shard), epoch: epochs.get(&shard).copied() },
            _ => self.home(),
        })
    }

    fn step_at(&self, at: u64) -> Result<Option<&PlacementStep>> {
        let steps = &self.trail.0;
        let floor = steps.first().map_or(self.version, |step| step.version);
        if at < floor {
            return Err(Anomaly::from_code(crate::errors::PLACEMENT_TRIMMED,
                "The placement map no longer holds the Place records below the cut")
                .with_context("cut", at.into()).with_context("floor", floor.into()));
        }
        Ok(steps.partition_point(|step| step.version <= at).checked_sub(1).map(|index| &steps[index]))
    }

    /// Non-home ranges at the cut, in prefix order, with their exclusive end and owner.
    pub(crate) fn prefix_ranges_at(&self, at: u64) -> Result<impl Iterator<Item = (u64, u64, ShardId)> + '_> {
        let ranges = self.step_at(at)?.map_or(&self.ranges, |step| &step.ranges);
        Ok(ranges.iter().map(|(&start, &(end, shard))| (u64::from(start), end, ShardId(shard))))
    }

    /// Every shard that owned `place` at `after` or at some version of `(after, through]` (SHARD-v2 R58): the owners a
    /// feed of that window over `place` reads, whose complete-through bounds it. A window that starts below the version
    /// the map stands at begins there, since a trimmed trail names no older owner. Home alone for a database of one
    /// shard, which folded no `Place`.
    pub fn owners_between(&self, place: Place, after: u64, through: u64) -> Result<std::collections::BTreeSet<ShardId>> {
        let floor = self.trail.0.first().map_or(self.version, |step| step.version);
        let start = after.max(floor);
        let mut owners = std::collections::BTreeSet::from([self.owner_at(place, start)?.shard]);
        for step in self.trail.0.iter().filter(|step| start < step.version && step.version <= through) {
            owners.insert(self.owner_at(place, step.version)?.shard);
        }
        Ok(owners)
    }

    /// The placement changes of the `Place` records at versions in `(after, through]`, in version order, each once
    /// (SHARD-v2 ix-interface 3): what a change feed emits for that window. Answered from the `Place` records this map
    /// folded, so a window below the version a restored map stands at holds none of what the trimmed log held.
    pub fn changes(&self, after: u64, through: u64) -> Vec<PlacementChange> {
        self.trail.0.iter().filter(|step| after < step.version && step.version <= through)
            .filter_map(|step| step.change.clone()).collect()
    }

    /// The shards that own any prefix in `[start, end)` now, home where no range covers it.
    fn givers(&self, start: u32, end: u64) -> impl Iterator<Item = ShardId> + '_ {
        let mut found = BTreeSet::new();
        let mut cursor = u64::from(start);
        for (&first, &(last, shard)) in &self.ranges {
            if u64::from(first) >= end || last <= u64::from(start) {
                continue;
            }
            if u64::from(first) > cursor {
                found.insert(ShardId::HOME);
            }
            found.insert(ShardId(shard));
            cursor = cursor.max(last);
        }
        if cursor < end {
            found.insert(ShardId::HOME);
        }
        found.into_iter()
    }

    /// The current epoch of `shard`, `None` for home and for a shard no `Place` named.
    pub fn epoch(&self, shard: ShardId) -> Option<u64> {
        if shard == ShardId::HOME { None } else { self.epochs.get(&shard.0).copied() }
    }

    /// Every shard other than home that a `Place` named, in shard order.
    pub fn shards(&self) -> impl Iterator<Item = ShardId> + '_ { self.epochs.keys().map(|&shard| ShardId(shard)) }

    /// The shards that own places, home included: the divisor of the database's byte quota (SHARD-v2 R60). One for a database
    /// no `Place` placed, so an unplaced database holds its whole quota as before.
    pub fn owner_count(&self) -> u32 {
        let others = self.shards().filter(|shard| *shard != ShardId::HOME && !self.ranges_of(*shard).is_empty()).count();
        u32::try_from(others).unwrap_or(u32::MAX).saturating_add(1)
    }

    /// Whether a non-home shard currently owns any place prefix.
    pub fn has_placed_owners(&self) -> bool { !self.ranges.is_empty() }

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
            return Err(Anomaly::from_code(crate::errors::TRANSACTION_ORDER, "A Place folds above the placement map's version"));
        }
        let invalid = |message: &str| Anomaly::from_code(crate::errors::PLACEMENT_INVALID, message.to_owned());
        if shard != ShardId::HOME && self.epochs.get(&shard.0).is_some_and(|current| epoch < *current) {
            return Err(invalid("A Place names an epoch below the shard's current one"));
        }
        let mut next = self.ranges.clone();
        let mut moved = Vec::new();
        let mut from = BTreeSet::new();
        for range in places {
            let (start, end) = match *range {
                PlacedRange::Home if shard == ShardId::HOME => continue,
                PlacedRange::Home => return Err(invalid("Home stays with home")),
                PlacedRange::Prefixes { start, end } => (start, end.map_or(TOP, u64::from)),
            };
            if u64::from(start) >= end {
                return Err(invalid("A Place names an empty prefix range"));
            }
            from.extend(self.givers(start, end));
            moved.push(*range);
            carve(&mut next, start, end);
            if shard != ShardId::HOME {
                next.insert(start, (end, shard.0));
            }
        }
        let trail = Arc::make_mut(&mut self.trail.0);
        if trail.is_empty() {
            trail.push(PlacementStep { version: self.version, ranges: self.ranges.clone(), epochs: self.epochs.clone(), change: None });
        }
        self.ranges = next;
        if shard != ShardId::HOME {
            if self.epochs.get(&shard.0).is_some_and(|current| epoch > *current) {
                self.fences.insert(shard.0, at);
            }
            self.epochs.insert(shard.0, epoch);
        }
        self.version = at;
        let to = Owner { shard, epoch: self.epoch(shard) };
        let change = (!moved.is_empty()).then(|| PlacementChange { version: at, places: moved, from, to });
        Arc::make_mut(&mut self.trail.0).push(PlacementStep { version: at, ranges: self.ranges.clone(), epochs: self.epochs.clone(), change });
        Ok(())
    }

    /// Seats `shard`'s writer on `node`, in the record that just placed it: a seat of a shard no `Place` named, of home, or
    /// of no node is refused.
    fn seat(&mut self, shard: ShardId, node: &str) -> Result<()> {
        if shard == ShardId::HOME || node.is_empty() || !self.epochs.contains_key(&shard.0) {
            return Err(Anomaly::from_code(crate::errors::PLACEMENT_INVALID, "A seat names a node and a placed shard other than home"));
        }
        self.seats.insert(shard.0, node.to_owned());
        Ok(())
    }

    fn home(&self) -> Owner { Owner { shard: ShardId::HOME, epoch: None } }
}

impl ShardPlacement {
    /// Folds the SHARD-v1 record of the frame at version `at` (Pass B §3.4, SHARD-v1 §9, V7): a `Place`, `Prepare`,
    /// `Stream` or `Mark` changes the map, and every other shard record leaves it as it was. A refusal leaves
    /// the map as it was.
    pub fn fold_record(&self, record: &ShardRecord, at: u64) -> Result<Self> {
        let mut next = self.clone();
        match record {
            ShardRecord::Place { places, shard, epoch, seat } => {
                next.place(&places.iter().map(PlacedRange::from).collect::<Vec<_>>(), *shard, *epoch, at)?;
                if let Some(seat) = seat {
                    next.seat(*shard, seat)?;
                }
            }
            ShardRecord::Prepare { shard, database } => next.prepare(*shard, database.into_bytes(), at)?,
            ShardRecord::Stream { shard, database } => next.stream(*shard, database.into_bytes(), at)?,
            ShardRecord::Mark { w, lease_v, lease_t, last_grant } => {
                next.marked(*w, VersionLease { through_version: *lease_v, through_micros: *lease_t }, last_grant);
            }
            ShardRecord::Xact { .. } | ShardRecord::Copy { .. } | ShardRecord::Adopted { .. } => {}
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
        Err(Anomaly::from_code(crate::errors::INVALID_FOLD, format!("The placement map claims no section family {}", section.family())))
    }

    fn snapshot(&self, _: &crate::history::IndexHead) -> Result<Section> { Ok(Framed::encode(self)?.into_untyped()) }

    fn restore(snapshot: &Section, _: &crate::history::IndexHead) -> Result<Self> { snapshot.decode() }

    /// A database of one shard has folded no shard record, so its root images carry no placement snapshot and no shard
    /// byte; the family is admitted only at a database's first shard.
    fn absent() -> Option<Self> { Some(Self::default()) }

    fn is_absent(&self) -> bool { ShardPlacement::is_absent(self) }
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
            mark_w: self.mark_w,
            last_grants: self.last_grants.iter().map(|(&shard, &version)| proto::LastGrantEntry { shard: Some(shard), version: Some(version) }).collect(),
            fences: self.fences.iter().map(|(&shard, &version)| proto::ShardFenceEntry { shard: Some(shard), version: Some(version) }).collect(),
            erased_units: self.erased_units.iter().map(|(digest, &version)| proto::ErasedUnitEntry {
                digest: Some(digest.to_vec()), version: Some(version),
            }).collect(),
            seats: self.seats.iter().map(|(&shard, node)| proto::ShardSeatEntry { shard: Some(shard), node: Some(node.clone()) }).collect(),
            retired: self.retired.iter().flat_map(|(&shard, databases)| databases.iter().map(move |database| proto::RetiredStreamEntry {
                shard: Some(shard), database: Some(database.to_vec()),
            })).collect(),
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
        let seats = snapshot_seats(snapshot.seats, &epochs)?;
        let mut retired = BTreeMap::<u32, BTreeSet<[u8; 16]>>::new();
        for entry in snapshot.retired {
            let shard = not_home(entry.shard.ok_or_else(|| field("a retired stream's shard"))?)?;
            let database: [u8; 16] = entry.database.and_then(|bytes| bytes.try_into().ok()).ok_or_else(|| field("a 16-byte retired database"))?;
            if database == [0; 16] || !retired.entry(shard).or_default().insert(database) {
                return Err(invalid_snapshot("A shard retires a database once, and never the nil id"));
            }
        }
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
            mark_w: snapshot.mark_w,
            last_grants: versions_by_shard(snapshot.last_grants.into_iter().map(|entry| (entry.shard, entry.version)), "a last grant")?,
            fences: versions_by_shard(snapshot.fences.into_iter().map(|entry| (entry.shard, entry.version)), "a fence")?,
            erased_units: erased_units(snapshot.erased_units)?,
            seats,
            retired,
            trail: PlacementTrail::default(),
        })
    }
}

/// The seats of a snapshot: each placed shard's node once, a node name that is not empty.
fn snapshot_seats(entries: Vec<proto::ShardSeatEntry>, epochs: &BTreeMap<u32, u64>) -> Result<BTreeMap<u32, String>> {
    let mut seats = BTreeMap::new();
    for entry in entries {
        let shard = entry.shard.ok_or_else(|| invalid_snapshot("The placement snapshot requires a seat's shard"))?;
        let node = entry.node.filter(|node| !node.is_empty()).ok_or_else(|| invalid_snapshot("The placement snapshot requires a seat's node"))?;
        if !epochs.contains_key(&shard) {
            return Err(invalid_snapshot("A seat names a placed shard"));
        }
        if seats.insert(shard, node).is_some() {
            return Err(invalid_snapshot("A shard has one seat"));
        }
    }
    Ok(seats)
}

/// The erased-unit ledger of a snapshot: each 32-byte digest once, with its version.
fn erased_units(entries: Vec<proto::ErasedUnitEntry>) -> Result<BTreeMap<[u8; 32], u64>> {
    let mut units = BTreeMap::new();
    for entry in entries {
        let digest: [u8; 32] = entry.digest.and_then(|bytes| bytes.try_into().ok())
            .ok_or_else(|| invalid_snapshot("The placement snapshot requires a 32-byte erased-unit digest"))?;
        let version = entry.version.ok_or_else(|| invalid_snapshot("The placement snapshot requires an erased unit's version"))?;
        if units.insert(digest, version).is_some() {
            return Err(invalid_snapshot("An erased unit has one entry"));
        }
    }
    Ok(units)
}

/// The `(shard, version)` entries of a snapshot as a map: each shard once, every field present.
fn versions_by_shard(entries: impl Iterator<Item = (Option<u32>, Option<u64>)>, what: &str) -> Result<BTreeMap<u32, u64>> {
    let mut versions = BTreeMap::new();
    for (shard, version) in entries {
        let shard = shard.ok_or_else(|| invalid_snapshot(format!("The placement snapshot requires {what}'s shard")))?;
        let version = version.ok_or_else(|| invalid_snapshot(format!("The placement snapshot requires {what}'s version")))?;
        if versions.insert(shard, version).is_some() {
            return Err(invalid_snapshot(format!("A shard has one entry for {what}")));
        }
    }
    Ok(versions)
}

fn invalid_snapshot(message: impl Into<String>) -> Anomaly {
    Anomaly::from_code(crate::errors::INVALID_PLACEMENT_SNAPSHOT, message)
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

    /// The `Place` record giving the prefixes `[start, end)` to shard 1 under epoch 1.
    fn place_record(start: u32, end: u32) -> ShardRecord {
        ShardRecord::Place {
            places: vec![PlaceRange::Prefixes { start: start.to_be_bytes(), end: Some(end.to_be_bytes()) }], shard: ShardId(1), epoch: 1, seat: None,
        }
    }

    fn at(prefix: u32) -> Place { Place::At(prefix.to_be_bytes()) }

    #[test]
    fn an_unplaced_database_has_no_placement_and_everything_is_home_s() {
        let placement = ShardPlacement::default();
        assert!(placement.is_absent());
        assert_eq!(placement.owner(Place::Home), Owner { shard: ShardId::HOME, epoch: None });
        assert_eq!(placement.owner(at(7)).shard, ShardId::HOME);
    }

    #[test]
    fn the_shards_that_own_places_divide_the_database_quota_and_an_unplaced_database_holds_it_whole() {
        let mut placement = ShardPlacement::default();
        assert_eq!(placement.owner_count(), 1, "no Place: home alone, the whole quota as before");
        placement.place(&[prefixes(0, Some(0x1000))], ShardId(1), 1, 10).unwrap();
        assert_eq!(placement.owner_count(), 2);
        placement.place(&[prefixes(0x1000, Some(0x2000))], ShardId(2), 1, 12).unwrap();
        assert_eq!(placement.owner_count(), 3);
        placement.place(&[prefixes(0, Some(0x1000))], ShardId::HOME, 0, 14).unwrap();
        assert_eq!(placement.owner_count(), 2, "a shard that gave every range back owns none and holds no share");
    }

    // Fixtures are guesses (unrun): the prefix range [0, 0x1000) goes to shard 1 at version 10 and to shard 2 at 14.
    #[test]
    fn a_window_over_a_place_names_every_owner_it_had_in_the_window_and_home_alone_at_one_shard() {
        use std::collections::BTreeSet;
        let mut placement = ShardPlacement::default();
        assert_eq!(placement.owners_between(at(5), 0, 100).unwrap(), BTreeSet::from([ShardId::HOME]));
        placement.place(&[prefixes(0, Some(0x1000))], ShardId(1), 1, 10).unwrap();
        placement.place(&[prefixes(0, Some(0x1000))], ShardId(2), 1, 14).unwrap();
        let owners = |after, through| placement.owners_between(at(5), after, through).unwrap();
        assert_eq!(owners(10, 13), BTreeSet::from([ShardId(1)]), "between the two Places: shard 1 alone");
        assert_eq!(owners(12, 20), BTreeSet::from([ShardId(1), ShardId(2)]), "a move inside the window names the giver and the receiver");
        assert_eq!(owners(14, 20), BTreeSet::from([ShardId(2)]));
        assert_eq!(placement.owners_between(at(0x2000), 0, 20).unwrap(), BTreeSet::from([ShardId::HOME]), "a place no Place named stays home's");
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
        assert_eq!(refused.code.name, PLACEMENT_INVALID);
        assert_eq!(placement, before, "a refusal leaves the map as it was");
    }

    #[test]
    fn a_place_refuses_home_for_another_shard_an_empty_range_and_a_version_that_does_not_advance() {
        let mut placement = ShardPlacement::default();
        assert_eq!(placement.place(&[PlacedRange::Home], ShardId(1), 1, 3).unwrap_err().code.name, PLACEMENT_INVALID);
        assert_eq!(placement.place(&[prefixes(5, Some(5))], ShardId(1), 1, 3).unwrap_err().code.name, PLACEMENT_INVALID);
        placement.place(&[prefixes(5, Some(9))], ShardId(1), 1, 3).unwrap();
        assert_eq!(placement.place(&[prefixes(9, Some(12))], ShardId(1), 1, 3).unwrap_err().code.name, "rtdb/transaction-order");
        placement.place(&[PlacedRange::Home], ShardId::HOME, 0, 4).unwrap();
    }

    #[test]
    fn a_root_image_snapshots_no_placement_until_a_place_folds_and_round_trips_one() {
        use crate::history::DbHead;
        let inventory = crate::catalog::roots::host_inventory();
        let meta = DbHead::genesis([1; 16]);
        assert!(meta.snapshots().unwrap().section(SHARD_PLACEMENT_SNAPSHOT_NAME).is_none(), "N = 1 writes no placement byte");
        let placed = meta.fold_shard_record(&place_record(1, 9), 4).unwrap();
        let snapshots = placed.snapshots().unwrap();
        assert!(snapshots.section(SHARD_PLACEMENT_SNAPSHOT_NAME).is_some());
        let decoded = DbHead::restore(&snapshots, &inventory).unwrap();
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
        assert_eq!(placement.stream(ShardId(1), [8; 16], 4).unwrap_err().code.name, "rtdb/transaction-order");
        placement.stream(ShardId(1), [0; 16], 9).unwrap();
        assert_eq!(placement.stream_of(ShardId(1)), None, "the nil id gives the stream back to home's log");
        assert_eq!(placement.retired_of(ShardId(1)).collect::<Vec<_>>(), vec![uuid::Uuid::from_bytes([9; 16])], "the database it held is retired, not forgotten");
        let decoded = ShardPlacement::try_decode(&placement.encode().unwrap()).unwrap();
        assert_eq!(decoded.retired_of(ShardId(1)).collect::<Vec<_>>(), placement.retired_of(ShardId(1)).collect::<Vec<_>>());
        placement.prepare(ShardId(1), [7; 16], 10).unwrap();
        assert_eq!(placement.unplaced().count(), 1, "a prepared database no Place names is unplaced");
        placement.stream(ShardId(1), [7; 16], 11).unwrap();
        assert_eq!(placement.retired_of(ShardId(1)).count(), 1, "a database that never held the stream back is not retired");
        // A second Prepare, or a Stream of another database, orphans the first: it is retired, never forgotten.
        placement.prepare(ShardId(2), [5; 16], 12).unwrap();
        placement.prepare(ShardId(2), [6; 16], 13).unwrap();
        assert_eq!(placement.retired_of(ShardId(2)).collect::<Vec<_>>(), vec![uuid::Uuid::from_bytes([5; 16])]);
        placement.stream(ShardId(2), [4; 16], 14).unwrap();
        assert_eq!(placement.retired_of(ShardId(2)).count(), 2, "a Stream of another database orphans the prepared one");
        assert_eq!(placement.prepare(ShardId::HOME, [1; 16], 10).unwrap_err().code.name, PLACEMENT_INVALID);
        assert_eq!(placement.stream(ShardId::HOME, [1; 16], 10).unwrap_err().code.name, PLACEMENT_INVALID);
    }

    fn seated(shard: u32, epoch: u64, seat: Option<&str>) -> ShardRecord {
        ShardRecord::Place {
            places: vec![PlaceRange::Prefixes { start: [0x40, 0, 0, 0], end: Some([0x80, 0, 0, 0]) }],
            shard: ShardId(shard), epoch, seat: seat.map(str::to_owned),
        }
    }

    #[test]
    fn a_place_records_the_shard_s_seat_in_the_same_record_and_a_failover_moves_it() {
        let placed = ShardPlacement::default().fold_record(&seated(1, 1, Some("node-a")), 4).unwrap();
        assert_eq!(placed.epoch(ShardId(1)), Some(1));
        assert_eq!(placed.seat_of(ShardId(1)), Some("node-a"), "the Place that gives the ranges seats the writer");
        assert!(placed.is_seated(ShardId(1), "node-a") && !placed.is_seated(ShardId(1), "node-b"));
        assert_eq!(placed.seated_on("node-a").collect::<Vec<_>>(), vec![ShardId(1)]);
        assert_eq!(placed.seated_on("node-b").count(), 0);
        assert_eq!(placed.owner_at(Place::At([0x40, 0, 0, 0]), 4).unwrap(), Owner { shard: ShardId(1), epoch: Some(1) },
            "the owner and its seat are of the one record");

        let failed_over = placed.fold_record(&seated(1, 2, Some("node-b")), 9).unwrap();
        assert_eq!(failed_over.epoch(ShardId(1)), Some(2));
        assert_eq!(failed_over.seat_of(ShardId(1)), Some("node-b"), "the failover's Place reseats the successor's node");

        let home = ShardRecord::Place { places: vec![PlaceRange::Home], shard: ShardId::HOME, epoch: 0, seat: Some("node-a".to_owned()) };
        assert_eq!(placed.fold_record(&home, 10).unwrap_err().code.name, PLACEMENT_INVALID, "home has no seat");
        let unseated = placed.fold_record(&seated(1, 3, None), 12).unwrap();
        assert_eq!(unseated.seat_of(ShardId(1)), Some("node-a"), "a Place that names no seat leaves the recorded one");
    }

    #[test]
    fn a_placement_without_a_seat_is_byte_identical_and_a_seat_survives_a_snapshot() {
        let plain = ShardPlacement::default().fold_record(&seated(1, 1, None), 4).unwrap();
        assert_eq!(plain.seat_of(ShardId(1)), None);
        assert!(proto::ShardPlacementSnapshot::decode(plain.encode().unwrap().as_slice()).unwrap().seats.is_empty(), "no seat, no seat byte");
        let with_seat = plain.fold_record(&seated(1, 2, Some("node-a")), 9).unwrap();
        let decoded = ShardPlacement::try_decode(&with_seat.encode().unwrap()).unwrap();
        assert_eq!(decoded, with_seat);
        assert_eq!(decoded.seat_of(ShardId(1)), Some("node-a"));
        let json = serde_json::to_string(&plain).unwrap();
        assert!(!json.contains("seats"), "an unseated map's self-describing form carries no seats key");
        let refused = proto::ShardPlacementSnapshot { seats: vec![proto::ShardSeatEntry { shard: Some(7), node: Some("a".into()) }], version: Some(0), ..Default::default() };
        assert_eq!(ShardPlacement::try_decode(&refused.encode_to_vec()).unwrap_err().code.name, crate::errors::INVALID_PLACEMENT_SNAPSHOT.name, "a seat names a placed shard");
    }

    fn mark(w: u64, lease_v: u64, last_grant: LastGrant) -> ShardRecord {
        ShardRecord::Mark { w, lease_v, lease_t: 50, last_grant }
    }

    fn grant(shard: u32, version: u64) -> rtdb_format::log_record::shard::MarkGrant {
        rtdb_format::log_record::shard::MarkGrant { shard: ShardId(shard), version, owed: None }
    }

    #[test]
    fn a_mark_s_lease_never_shrinks_and_a_lease_of_version_zero_is_none() {
        let placement = ShardPlacement::default()
            .fold_record(&mark(5, 0, LastGrant::Delta(vec![])), 5).unwrap();
        assert_eq!(placement.lease(), None, "a Mark written before any lease carries none");
        let placement = placement.fold_record(&mark(9, 100, LastGrant::Delta(vec![])), 9).unwrap()
            .fold_record(&ShardRecord::Mark { w: 12, lease_v: 90, lease_t: 70, last_grant: LastGrant::Delta(vec![]) }, 12).unwrap();
        assert_eq!(placement.lease(), Some(VersionLease { through_version: 100, through_micros: 70 }));
    }

    #[test]
    fn a_delta_mark_sets_the_last_grants_it_lists_and_a_full_one_replaces_the_vector() {
        let placement = ShardPlacement::default()
            .fold_record(&mark(10, 0, LastGrant::Full(vec![grant(1, 7), grant(2, 9)])), 10).unwrap()
            .fold_record(&mark(20, 0, LastGrant::Delta(vec![grant(1, 15), grant(3, 18)])), 20).unwrap();
        assert_eq!(placement.mark_w(), Some(20));
        assert_eq!(placement.last_grants().collect::<Vec<_>>(), vec![(ShardId(1), 15), (ShardId(2), 9), (ShardId(3), 18)]);
        let full = placement.fold_record(&mark(30, 0, LastGrant::Full(vec![grant(2, 25)])), 30).unwrap();
        assert_eq!(full.last_grants().collect::<Vec<_>>(), vec![(ShardId(2), 25)], "a full Mark lists every shard");
        assert_eq!(full.last_grant(ShardId(1)), None);
        assert!(!full.is_absent());
        let released = placement.fold_record(&mark(40, 0, LastGrant::Delta(vec![grant(1, 8)])), 40).unwrap();
        assert_eq!(released.last_grant(ShardId(1)), Some(8), "a grant released since lowers the shard's last grant");
        let owed = rtdb_format::log_record::shard::MarkGrant { shard: ShardId(2), version: 33, owed: Some(ShardId(1)) };
        let predicted = placement.fold_record(&mark(50, 0, LastGrant::Delta(vec![owed])), 50).unwrap();
        assert_eq!(predicted.last_grant(ShardId(2)), Some(33), "a predicted participant owes its copy at the transaction's version");
    }

    #[test]
    fn an_erased_unit_ledger_keeps_its_first_version_and_round_trips_a_snapshot() {
        let closed = ShardPlacement::default().close_units(&[[1; 32]], 7);
        assert!(!closed.is_absent());
        assert!(closed.is_unit_erased(&[1; 32]) && !closed.is_unit_erased(&[2; 32]));
        assert_eq!(closed.close_units(&[[1; 32]], 9), closed, "a record folded again changes nothing");
        let decoded = ShardPlacement::try_decode(&closed.encode().unwrap()).unwrap();
        assert_eq!(decoded, closed);
        let wire = proto::ShardPlacementSnapshot::decode(closed.encode().unwrap().as_slice()).unwrap();
        assert_eq!(wire.erased_units.len(), 1);
        assert!(ShardPlacement::try_decode(&proto::ShardPlacementSnapshot {
            version: Some(0), erased_units: vec![proto::ErasedUnitEntry { digest: Some(vec![1; 3]), version: Some(1) }], ..Default::default()
        }.encode_to_vec()).is_err(), "a digest of another length is refused");
    }

    #[test]
    fn a_place_that_bumps_an_epoch_fences_the_shard_at_its_version() {
        let placement = ShardPlacement::default()
            .fold_record(&ShardRecord::Place { places: vec![PlaceRange::Prefixes { start: [0, 0, 0, 0], end: Some([0x80, 0, 0, 0]) }], shard: ShardId(1), epoch: 1, seat: None }, 4).unwrap();
        assert_eq!(placement.fenced_through(ShardId(1)), 0, "a first Place fences nothing");
        let fenced = placement
            .fold_record(&ShardRecord::Place { places: vec![PlaceRange::Prefixes { start: [0, 0, 0, 0], end: Some([0x80, 0, 0, 0]) }], shard: ShardId(1), epoch: 2, seat: None }, 9).unwrap();
        assert_eq!(fenced.fenced_through(ShardId(1)), 9);
        let decoded = ShardPlacement::try_decode(&fenced.encode().unwrap()).unwrap();
        assert_eq!(decoded, fenced, "the fence and the last grants survive a snapshot");
    }

    #[test]
    fn a_placement_snapshot_without_stage_2_holds_no_stream_and_round_trips_one() {
        use crate::history::DbHead;
        use prost::Message as _;
        let placed = DbHead::genesis([1; 16]).fold_shard_record(&place_record(1, 9), 4).unwrap();
        let wire = proto::ShardPlacementSnapshot::decode(placed.shard_placement().encode().unwrap().as_slice()).unwrap();
        assert!(wire.streams.is_empty() && wire.prepared.is_empty() && wire.lease.is_none() && wire.last_grants.is_empty(), "stage 1 writes no stage-2 entry");
        let moved = placed.fold_shard_record(&ShardRecord::Stream { shard: ShardId(1), database: uuid::Uuid::from_u128(5) }, 6).unwrap()
            .fold_shard_record(&ShardRecord::Mark { w: 7, lease_v: 1_000, lease_t: 2_000, last_grant: LastGrant::Full(vec![grant(1, 6)]) }, 7).unwrap();
        let decoded = DbHead::restore(&moved.snapshots().unwrap(), &crate::catalog::roots::host_inventory()).unwrap();
        assert_eq!(decoded.shard_placement(), moved.shard_placement());
        assert_eq!(decoded.shard_placement().stream_of(ShardId(1)).unwrap().since, 6);
        assert_eq!(decoded.shard_placement().lease(), Some(VersionLease { through_version: 1_000, through_micros: 2_000 }));
        assert_eq!(decoded.shard_placement().last_grant(ShardId(1)), Some(6));
    }

    #[test]
    fn the_placement_register_folds_the_frame_s_shard_record_and_round_trips_its_snapshot() {
        let empty = ShardPlacement::default();
        let place = ShardRecord::Place {
            places: vec![PlaceRange::Prefixes { start: [0x40, 0, 0, 0], end: Some([0x80, 0, 0, 0]) }], shard: ShardId(1), epoch: 2, seat: None,
        };
        let placed = empty.fold_record(&place, 5).unwrap();
        assert_eq!(placed.owner(at(0x4000_0000)), Owner { shard: ShardId(1), epoch: Some(2) });
        let staged = placed.fold_record(&ShardRecord::Prepare { shard: ShardId(1), database: uuid::Uuid::from_u128(7) }, 6).unwrap()
            .fold_record(&ShardRecord::Stream { shard: ShardId(1), database: uuid::Uuid::from_u128(7) }, 7).unwrap()
            .fold_record(&ShardRecord::Mark { w: 8, lease_v: 9, lease_t: 10, last_grant: LastGrant::Delta(vec![]) }, 8).unwrap()
            .fold_record(&ShardRecord::Copy { v: 3, kind: rtdb_format::log_record::shard::CopyKind::Void }, 9).unwrap();
        assert_eq!(staged.stream_of(ShardId(1)).map(|stream| stream.since), Some(7));
        assert_eq!(ShardPlacement::try_decode(&staged.encode().unwrap()).unwrap(), staged);
        assert_eq!(ShardPlacement::try_decode(&empty.encode().unwrap()).unwrap(), empty);
        assert_eq!(placed.fold_record(&place, 5).unwrap_err().code.name, "rtdb/transaction-order", "a refused Place leaves the map");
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
            assert_eq!(ShardPlacement::try_decode(&snapshot(refused)).unwrap_err().code.name, "rtdb.shard/invalid-placement-snapshot");
        }
    }

    #[test]
    fn the_owner_of_a_moved_place_changes_at_the_place_version_and_not_before() {
        let mut placement = ShardPlacement::default();
        placement.place(&[prefixes(0x4000_0000, Some(0x8000_0000))], ShardId(1), 1, 10).unwrap();
        placement.place(&[prefixes(0x5000_0000, Some(0x6000_0000))], ShardId(2), 1, 20).unwrap();
        let moved = at(0x5500_0000);
        assert_eq!(placement.owner_at(moved, 10).unwrap(), Owner { shard: ShardId(1), epoch: Some(1) });
        assert_eq!(placement.owner_at(moved, 19).unwrap(), Owner { shard: ShardId(1), epoch: Some(1) }, "before the Place version");
        assert_eq!(placement.owner_at(moved, 20).unwrap(), Owner { shard: ShardId(2), epoch: Some(1) }, "at the Place version");
        assert_eq!(placement.owner_at(moved, 1_000).unwrap(), placement.owner(moved), "after it, the current owner");
        assert_eq!(placement.owner_at(at(0x4000_0000), 20).unwrap().shard, ShardId(1), "a place the Place left alone keeps its owner");
        assert_eq!(placement.owner_at(moved, 9).unwrap().shard, ShardId::HOME, "before any Place everything is home's");
        assert_eq!(placement.owner_at(Place::Home, 15).unwrap().shard, ShardId::HOME);
    }

    #[test]
    fn a_failover_place_changes_the_owner_s_epoch_at_its_version() {
        let mut placement = ShardPlacement::default();
        placement.place(&[prefixes(0x4000_0000, Some(0x8000_0000))], ShardId(1), 1, 10).unwrap();
        placement.place(&[prefixes(0x4000_0000, Some(0x8000_0000))], ShardId(1), 2, 30).unwrap();
        assert_eq!(placement.owner_at(at(0x4100_0000), 29).unwrap(), Owner { shard: ShardId(1), epoch: Some(1) });
        assert_eq!(placement.owner_at(at(0x4100_0000), 30).unwrap(), Owner { shard: ShardId(1), epoch: Some(2) });
    }

    #[test]
    fn a_map_restored_from_a_checkpoint_answers_from_its_own_version_and_refuses_a_trimmed_cut() {
        let mut placement = ShardPlacement::default();
        placement.place(&[prefixes(0x4000_0000, Some(0x8000_0000))], ShardId(1), 1, 10).unwrap();
        placement.place(&[prefixes(0x5000_0000, Some(0x6000_0000))], ShardId(2), 1, 20).unwrap();
        let mut restored = ShardPlacement::try_decode(&placement.encode().unwrap()).unwrap();
        assert_eq!(restored, placement, "the trail is no state of the map");
        assert_eq!(restored.owner_at(at(0x5500_0000), 20).unwrap().shard, ShardId(2));
        assert_eq!(restored.owner_at(at(0x5500_0000), 19).unwrap_err().code.name, "rtdb.shard/placement-trimmed");
        restored.place(&[prefixes(0x5000_0000, Some(0x6000_0000))], ShardId(3), 1, 40).unwrap();
        assert_eq!(restored.owner_at(at(0x5500_0000), 39).unwrap().shard, ShardId(2));
        assert_eq!(restored.owner_at(at(0x5500_0000), 40).unwrap().shard, ShardId(3));
        assert_eq!(restored.owner_at(at(0x5500_0000), 19).unwrap_err().code.name, "rtdb.shard/placement-trimmed");
    }

    #[test]
    fn an_unplaced_database_answers_home_at_every_cut() {
        let placement = ShardPlacement::default();
        for cut in [0, 1, u64::MAX] {
            assert_eq!(placement.owner_at(at(5), cut).unwrap(), Owner { shard: ShardId::HOME, epoch: None });
        }
    }

    #[test]
    fn each_place_leaves_one_change_at_its_version_naming_the_givers_and_the_receiver_s_epoch() {
        let mut placement = ShardPlacement::default();
        placement.place(&[prefixes(0x4000_0000, Some(0x8000_0000))], ShardId(1), 1, 10).unwrap();
        // A split: shard 2 takes part of shard 1's range and part that was home's.
        placement.place(&[prefixes(0x7000_0000, Some(0x9000_0000))], ShardId(2), 1, 20).unwrap();
        // A failover: the same ranges under epoch + 1.
        placement.place(&[prefixes(0x7000_0000, Some(0x9000_0000))], ShardId(2), 2, 30).unwrap();
        // A merge gives them back to home; a Place of no range moves no place.
        placement.place(&[prefixes(0x7000_0000, Some(0x9000_0000))], ShardId::HOME, 0, 40).unwrap();
        placement.place(&[], ShardId(1), 2, 50).unwrap();
        let all = placement.changes(0, u64::MAX);
        assert_eq!(all.iter().map(|change| change.version).collect::<Vec<_>>(), vec![10, 20, 30, 40], "once each, at the Place version");
        assert_eq!(all[0].from, BTreeSet::from([ShardId::HOME]));
        assert_eq!(all[0].to, Owner { shard: ShardId(1), epoch: Some(1) });
        assert_eq!(all[1].places, vec![prefixes(0x7000_0000, Some(0x9000_0000))]);
        assert_eq!(all[1].from, BTreeSet::from([ShardId::HOME, ShardId(1)]), "both the giving shard and the home part");
        assert_eq!(all[1].to, Owner { shard: ShardId(2), epoch: Some(1) });
        assert_eq!(all[2].from, BTreeSet::from([ShardId(2)]), "a failover gives from the shard itself");
        assert_eq!(all[2].to, Owner { shard: ShardId(2), epoch: Some(2) }, "to the same shard under the next epoch");
        assert_eq!(all[3].to, Owner { shard: ShardId::HOME, epoch: None });
        assert_eq!(all[3].from, BTreeSet::from([ShardId(2)]));
        assert_eq!(placement.changes(10, 30).iter().map(|change| change.version).collect::<Vec<_>>(), vec![20, 30], "a window is (after, through]");
        assert!(placement.changes(40, u64::MAX).is_empty());
        assert!(ShardPlacement::default().changes(0, u64::MAX).is_empty(), "N = 1 emits none");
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
