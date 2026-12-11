//! A ranked read's sections at one cut, across the shards that owned its places there (SHARD-v2 ix-routers, I4).
//!
//! A text read ranks in two phases, a statistics phase over every selected place and a scoring phase over the postings
//! that match, and a fused or vector read inspects before it rescores. Both phases must read one snapshot:
//!
//! - **Routing by cut.** Each place is routed to `owner_at(place, cut)`, the shard that owned it at the read's cut, never
//!   to the shard that owns it now. A `Place` after the cut moves the place's current owner, and leaves the cut's owner
//!   holding the sections the cut reads (the giver keeps the state it held, and its retention is pinned).
//! - **Custody until delivery.** The [`RankedCut`] holds one [`PinnedCut`] over every owning shard from the first phase
//!   to the last row delivered: each shard's retention is pinned at the cut, and the state each published once complete
//!   is kept as a value. A split, a merge, a flush or a trim between the statistics and the scoring cannot change what
//!   either reads, and the pins release only when the read drops it.
//! - **One view per place.** [`RankedCut::sources`] hands both phases the same [`RankedSectionsAtPlace`] for each place:
//!   the repaired sections of its owning shard at the cut, under the erase mask, and the row versions the reader admitted
//!   (a follower's `admit_replica_read`), so the statistics and the scores count the same versions.
//!
//! At N = 1 the cut is home's one part, and every place routes to it.

use std::collections::{BTreeMap, BTreeSet};

use rtdb_index::projection::VersionId;
use rtdb_format::log_record::shard::ShardId;
use rtdb_value::index_key::KeyRange;
use rtdb_index::ranked_sections::RankedSectionsAtPlace;
use rtdb_value::{coord::Version, error::Result, id::{Place, TableRef}};

use rtdb_index::section::SectionKey;
use super::index_read::{IndexSections, SectionSource};
use super::pinned::{PinnedCut, PinnedShard};
use rtdb_index::text::epochs::{EpochSelection, PartitionBudget, PartitionLimit, PublishedStatistics, TextEpochs};
use rtdb_value::{labels::RowAccess, timestamp::Timestamp};
use crate::owner::reads::fresh::ShardReads;

/// One shard's part of a ranked read: its sections of the key over the range at the cut, and the places it serves.
struct RankedPart {
    sections: IndexSections,
    places: BTreeSet<Vec<u8>>,
}

/// One place's published statistics, read from the owner the cut routed it to, with the label epochs the sum admitted: what
/// a sealed read witness records for that owner's part ([`OwnerStatistics::observation`], SHARD-v2 ix-guard, R26).
pub struct OwnerStatistics {
    pub shard: ShardId,
    pub key: SectionKey,
    pub place: Vec<u8>,
    pub published: PublishedStatistics,
}

impl OwnerStatistics {
    /// The label-epoch observation of this owner's part: the section and place the statistics were read at, and the
    /// epoch each admitted label held there. [`ShardReads::live_witness`] judges it against the owner of the place at the
    /// witness's cut, so a change of any observed label epoch on either owner invalidates the witness.
    pub fn observation(&self) -> ((SectionKey, Vec<u8>), EpochSelection) {
        ((self.key.clone(), self.place.clone()), self.published.epochs.clone())
    }
}

/// The label-epoch observation of every owner part of a read, as the sealed witness records it.
pub fn observed_epochs(published: &[OwnerStatistics]) -> TextEpochs {
    published.iter().map(OwnerStatistics::observation).collect()
}

/// A ranked read's snapshot: the pinned cut over the shards that owned its places at the cut, and each one's sections.
pub struct RankedCut {
    cut: PinnedCut,
    /// The cut's system time ([`PinnedCut::time`]), home's time of the version line at the cut: expiry and visibility are judged at
    /// it, never at an owner head's later time, and the same for every read at the cut whatever owners it touches.
    time: Timestamp,
    parts: BTreeMap<ShardId, RankedPart>,
    /// The owner, at the cut, of each place's anchor cell (`Place::anchor_cell`): the shard whose head holds the place's
    /// published text statistics, its one owner for a place never split (SHARD-v2 R57 §3.1).
    anchors: BTreeMap<Vec<u8>, ShardId>,
}

impl RankedCut {
    /// The version every part is read at.
    pub fn version(&self) -> Version { self.cut.version() }

    /// The one pinned cut the read holds, for the part each owning shard published at it: row hydration and delivery read
    /// the same heads the sections came from (SHARD-v2 ix-cut), and the cut's definitions derive any repair
    /// ([`SectionSource::maintained_at`]), never the head's.
    pub fn pinned(&self) -> &PinnedCut { &self.cut }

    /// Refuses [`rtdb_writer::errors::CUT_RETIRED`] once the lease that holds a remote owner's retention lapsed
    /// ([`PinnedCut::require_held`]): each phase of the read, the statistics, the scoring and the hydration, calls it before it
    /// reads, so a read never goes on through a cut whose data a seated trim may have dropped.
    pub fn require_held(&self) -> Result<()> { self.cut.require_held() }

    /// The cut's system time, [`PinnedCut::time`]: what the read judges expiry and visibility at, a total included.
    pub fn time(&self) -> Timestamp { self.time }

    /// The shards the read routed to, in shard order.
    pub fn shards(&self) -> impl Iterator<Item = ShardId> + '_ { self.parts.keys().copied() }

    /// The places `shard` serves in this read, `None` for a shard the read did not route to.
    pub fn places_of(&self, shard: ShardId) -> Option<&BTreeSet<Vec<u8>>> { self.parts.get(&shard).map(|part| &part.places) }

    /// The view of every selected place that both phases rank through, in shard then place order. `admitted` holds, for
    /// a shard whose rows the reader admits only in part, the row versions it admitted; a shard it names none for
    /// counts every version visible at the cut.
    pub fn sources<'a>(
        &'a self, admitted: &'a BTreeMap<ShardId, BTreeSet<VersionId>>,
    ) -> Vec<(ShardId, RankedSectionsAtPlace<'a>)> {
        self.parts.iter().flat_map(|(shard, part)| {
            let sections = part.sections.read().with_admitted_versions(admitted.get(shard));
            part.places.iter().map(move |place| (*shard, RankedSectionsAtPlace { place, sections }))
        }).collect()
    }

    /// The owner, at the cut, of the anchor cell of the placed place `place`: the shard whose head holds its published text
    /// statistics (SHARD-v2 R57 §3.1). `None` for a place the read did not select, or one at `Home`.
    pub fn anchor_of(&self, place: &[u8]) -> Option<ShardId> { self.anchors.get(place).copied() }

    /// The shards the read routed `place` to: every owner of the place at the cut (SHARD-v2 R57 §3), one for a place never split.
    pub fn owners_of(&self, place: &[u8]) -> Vec<ShardId> {
        self.parts.iter().filter(|(_, part)| part.places.contains(place)).map(|(shard, _)| *shard).collect()
    }

    /// The epoch set of `place` at its owner `shard`, as that owner's pinned head holds it (SHARD-v2 ix-stats, R27): statistics
    /// are read per owner under the one pinned cut, and the set is handed on whole, so only the reader's per-clearance summing
    /// ([`RankedCut::text_statistics`], R36, through finish-rtdb's one function) reads a label.
    pub fn text_epochs(&self, shard: ShardId, key: &SectionKey, place: &[u8]) -> Option<&rtdb_index::text::epochs::PlaceEpochs> {
        self.parts.get(&shard).filter(|part| part.places.contains(place))?;
        self.cut.part(shard)?.head().meta.text_epochs(key, place)
    }

    /// The published statistics of `place` under `key` at the cut, summed over the visibility labels `access` admits, from
    /// the owner of the place's anchor cell at the cut and as that owner's pinned head holds them (SHARD-v2 ix-stats, R36, R57
    /// §3.1). For a place several shards own, that is the place's published history, which only the anchor advances, from the
    /// exact sum of every owner's partial at one pinned cut: the read takes the statistic published at its cut, and never sums
    /// or recounts the owners' sections or rows. For a place one shard owns, the anchor is that owner. The head is read by the
    /// one function a single database's read sums through ([`rtdb_fold_persisted::read::published_text_statistics`]), at the
    /// cut's version. `limit` is what the whole read has left of its place-label epochs, so the cap spans owners. `None` where
    /// the anchor holds no statistics for the place. The cut's system time ([`RankedCut`]'s `time`), never an owner head's,
    /// decides a due expiry and the visibility declaration, so two reads at one cut agree.
    pub fn text_statistics(
        &self, key: &SectionKey, place: &[u8], terms: &[&[u8]], access: RowAccess<'_>, limit: usize,
    ) -> std::result::Result<Option<(ShardId, PublishedStatistics)>, PartitionLimit> {
        let Some(&shard) = self.anchors.get(place) else { return Ok(None) };
        let Some(head) = self.cut.part(shard).map(PinnedShard::head) else { return Ok(None) };
        let erasures = rtdb_fold_persisted::read::masks(head);
        let published = rtdb_fold_persisted::read::published_text_statistics(
            head, &erasures, key, place, terms, access, self.cut.version(), self.time, limit,
        )?;
        Ok(published.map(|published| (shard, published)))
    }

    /// The published statistics of every place of the read under `key`, in shard then place order, each from the owner of its anchor cell
    /// at the cut (SHARD-v2 R57 §3.1): a place several shards own is read once, from its published history. One
    /// [`PartitionBudget`] spans the whole read: the 64 place-label epochs a read may admit are counted across every owner,
    /// never per owner, and a reader whose admitted labels already exceed them over the read's places is past the cap before
    /// any owner is asked. `Ok(None)` where any place has no statistics at its anchor: the read then sums its exact sections,
    /// as one database's does (SHARD-v2 ix-stats, R36).
    pub fn published_statistics(
        &self, key: &SectionKey, terms: &[&[u8]], access: RowAccess<'_>,
    ) -> std::result::Result<Option<Vec<OwnerStatistics>>, PartitionLimit> {
        let places: Vec<_> = self.parts.iter()
            .flat_map(|(shard, part)| part.places.iter().filter(move |place| self.anchors.get(*place) == Some(shard))).collect();
        let mut budget = PartitionBudget::new(access, places.len())?;
        let mut published = Vec::new();
        for place in places {
            let Some((shard, local)) = self.text_statistics(key, place, terms, access, budget.remaining())? else {
                return Ok(None);
            };
            budget.spend(&local.epochs);
            published.push(OwnerStatistics { shard, key: key.clone(), place: place.clone(), published: local });
        }
        Ok(Some(published))
    }
}

impl ShardReads {
    /// Opens the ranked read of `places`, typed place names `locate` places under the table of `key`, at `at` (SHARD-v2 ix-routers, I4): each name
    /// routes to the shard `sole_owner_at(place, at)` names, the owners' retention is pinned at `at` and each is waited
    /// complete through it ([`ShardReads::pin_cut`]), and each reads its sections of `key` within `range` once, under the
    /// pin. A read of no place is home's, as [`ShardReads::pin_cut_for`] answers it.
    pub async fn ranked_cut(
        &self, places: &BTreeSet<Vec<u8>>, locate: &(dyn Fn(&TableRef, &[u8]) -> Place + Sync), at: Version, source: &SectionSource,
        key: &SectionKey,
        range: &KeyRange,
    ) -> Result<RankedCut> {
        let mut routed: BTreeMap<ShardId, BTreeSet<Vec<u8>>> = BTreeMap::new();
        let mut located = BTreeSet::new();
        let mut anchors = BTreeMap::new();
        for name in places {
            // A place several shards own is read at every owner of it at the cut: each owner's sections and its router are its own
            // (SHARD-v2 R57 §3), and the owners' answers tile the place's cell space (checked below).
            let place = locate(&key.table, name);
            for (_, owner) in self.placement.owners_at(place, at.0)? {
                routed.entry(owner.shard).or_default().insert(name.clone());
            }
            // A placed place's published statistics are its anchor cell's owner's at the cut, one of its owners (SHARD-v2 R57
            // §3.1).
            if place.cells().is_some() {
                anchors.insert(name.clone(), self.placement.owner_at(place.anchor_cell(), at.0)?.shard);
            }
            located.insert(place);
        }
        if routed.is_empty() {
            routed.insert(ShardId::HOME, BTreeSet::new());
        }
        let cut = self.pin_cut(&routed.keys().copied().collect(), at).await?;
        let mut parts = BTreeMap::new();
        // The cut's one time, the function every pinned read takes (home's time of the version line at the cut).
        let time = cut.time(source).await?;
        for (shard, places) in routed {
            let part = cut.part(shard).ok_or_else(|| crate::owner::reads::fresh::not_running(shard))?;
            parts.insert(shard, RankedPart { sections: part.index(source, key, range).await?, places });
        }
        cut.require_held()?;
        for place in located {
            cut.require_tiling(&self.placement, place)?;
        }
        Ok(RankedCut { cut, time, parts, anchors })
    }
}
