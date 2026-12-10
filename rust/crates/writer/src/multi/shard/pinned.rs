//! The pinned multi-shard cut a two-phase read holds (SHARD-v2 ix-interface 2).
//!
//! A read that scores in two phases, a statistics phase (BM25 `N`, `avgdl` and `df` over the read's places) and then
//! scoring, must see one snapshot in both, and must not have a trim or a flush drop what the second phase reads. A
//! [`PinnedCut`] is opened at a version `v`:
//!
//! - it pins every owning shard's retention at `v` first ([`ReadPin`]), so nothing below `v` goes while it waits;
//! - it waits until V5' completeness holds for every owning shard through `v`, or refuses Busy
//!   `rtdb.shard/incomplete` once the readers' patience is spent, releasing its pins;
//! - it keeps the state each shard published once complete, a value: a write or a flush after it leaves the cut as it was,
//!   so both phases read the same snapshot.
//!
//! The pins release when the cut drops. At N = 1 the cut is one reader, home's, which never waits on another shard.

use std::collections::{BTreeMap, BTreeSet};

use rtdb_fold_persisted::head::HeadState;
use rtdb_format::log_record::shard::ShardId;
use rtdb_value::{coord::Version, error::Result, id::Place};

use rtdb_value::index_key::KeyRange;

use rtdb_fold_core::index::section::SectionKey;
use super::index_read::{IndexSections, SectionSource};
use super::read::{ShardReader, ShardReads, not_running};
use super::read_pins::ReadPin;

/// One shard's part of a [`PinnedCut`]: its reader, pinned at the cut's version, and the state the shard published once
/// it was complete through it. The state holds every frame of the shard's stream at or below the version, and may hold
/// later ones, which a read at the version leaves out.
pub struct PinnedShard {
    shard: ShardId,
    version: Version,
    head: HeadState,
    reader: Option<ShardReader>,
    _pin: ReadPin,
}

impl PinnedShard {
    pub fn shard(&self) -> ShardId { self.shard }

    /// The version the part is read at.
    pub fn version(&self) -> Version { self.version }

    /// The state both phases read from: the same value for as long as the cut lives.
    pub fn head(&self) -> &HeadState { &self.head }

    /// The shard's reader, for what the part needs of the live shard (its epoch, its feed wake); `None` for the part of a
    /// database of one shard, which has no shard runtime.
    pub fn reader(&self) -> Option<&ShardReader> { self.reader.as_ref() }

    /// The sections of `key` within `range` the part reads at the cut's version: the head sections and the section of
    /// every segment visible there, under the same pin, so neither a flush, a compaction nor a trim drops one while the
    /// cut lives. A visible segment whose section is missing or damaged has it derived again; refused
    /// `rtdb.index/section-missing` where that is impossible (no empty fallback).
    pub async fn index(&self, source: &SectionSource, key: &SectionKey, range: &KeyRange) -> Result<IndexSections> {
        source.sections(&self.head, key, range, self.version).await
    }
}

/// A read's snapshot across the shards that own its places, at one version, holding their retention while it lives.
pub struct PinnedCut {
    version: Version,
    parts: BTreeMap<ShardId, PinnedShard>,
}

impl PinnedCut {
    /// The version every part is complete through and read at.
    pub fn version(&self) -> Version { self.version }

    /// The shards the cut holds, in shard order.
    pub fn shards(&self) -> impl Iterator<Item = ShardId> + '_ { self.parts.keys().copied() }

    /// The cut of a database of one shard: home's single part at `at`, over the state the writer read it from, holding
    /// the writer's retention through `pin` ([`ReadPin`]). It never waits: at N = 1 a version the writer applied is complete.
    pub fn single(at: Version, head: HeadState, pin: ReadPin) -> Self {
        let part = PinnedShard { shard: ShardId::HOME, version: at, head, reader: None, _pin: pin };
        Self { version: at, parts: BTreeMap::from([(ShardId::HOME, part)]) }
    }

    /// The part of `shard`, `None` for a shard the cut does not hold.
    pub fn part(&self, shard: ShardId) -> Option<&PinnedShard> { self.parts.get(&shard) }

    /// Every part, in shard order.
    pub fn parts(&self) -> impl Iterator<Item = &PinnedShard> + '_ { self.parts.values() }
}

impl ShardReads {
    /// Opens the pinned cut of `shards` at `at` (SHARD-v2 ix-interface 2): pins each shard's retention at `at`, waits until
    /// every one is complete through it (V5'), and keeps what each published. Refused Busy [`SHARD_INCOMPLETE`] where a shard
    /// is not complete in the readers' patience, or where no writer runs here for it; the pins release then.
    ///
    /// [`SHARD_INCOMPLETE`]: super::read::SHARD_INCOMPLETE
    pub async fn pin_cut(&self, shards: &BTreeSet<ShardId>, at: Version) -> Result<PinnedCut> {
        self.require_not_retired(at)?;
        let readers = shards.iter().map(|shard| self.readers.get(shard).cloned().ok_or_else(|| not_running(*shard)))
            .collect::<Result<Vec<ShardReader>>>()?;
        // Pinned before the wait, so a trim or a flush that runs while the cut waits cannot take what it will read.
        let pins: Vec<ReadPin> = readers.iter().map(|reader| reader.pin(at)).collect();
        futures::future::try_join_all(readers.iter().map(|reader| reader.await_complete(at))).await?;
        let mut parts = BTreeMap::new();
        for (reader, pin) in readers.into_iter().zip(pins) {
            let head = reader.head().ok_or_else(|| not_running(reader.shard()))?;
            let shard = reader.shard();
            parts.insert(shard, PinnedShard { shard, version: at, head, reader: Some(reader), _pin: pin });
        }
        Ok(PinnedCut { version: at, parts })
    }

    /// The pinned cut over the shards that own `places` at `at` ([`ShardReads::owner_at`]): the shards a read of those
    /// places touches. No places is home's, as a read with no places still reads its catalog there.
    pub async fn pin_cut_for(&self, places: &BTreeSet<Place>, at: Version) -> Result<PinnedCut> {
        let mut shards = BTreeSet::new();
        for place in places {
            shards.insert(self.owner_at(*place, at)?.shard);
        }
        if shards.is_empty() {
            shards.insert(ShardId::HOME);
        }
        self.pin_cut(&shards, at).await
    }
}
