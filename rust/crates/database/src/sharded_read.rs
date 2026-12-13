//! Reads of a database written across shards (SHARD-v1 §4): the shards a read touches answer at one version `v_r`,
//! each part at its own last batch at or below it, and the read unions their rows. At one shard none of this runs.

use std::{collections::BTreeSet, sync::Arc};

use rtdb_format::log_record::shard::ShardId;
use rtdb_value::{error::{Anomaly, Kind, RouteRefusal, Result}, id::TableRef, coord::Cut as Basis};
use rtdb_fold_persisted::read::{AdmittedRead, AdmittedShards, CapturePins, HeldOwner, NonEmpty};
use super::read_selector::{ReadPoint, ReadSelector};
use rtdb_value::coord::TimedCut as Cut;
use rtdb_shard::WriterShards as _;

pub use rtdb_shard::{
    FreshRead, Marks, PinnedCut, PinnedShard, PlacementChange, ReadLease, SHARD_CROSS_SHARD, SHARD_INCOMPLETE, ShardHead, ShardReads,
};

use super::{DatabaseHandle, read_capture::{CapturedHead, DatabaseRead, admit_cut, exact}, read_files::DatabaseFiles};

impl DatabaseHandle {
    /// The readers of each shard of a database this node writes across several; `None` at one shard, whose reads take
    /// today's path, and where this node writes nothing.
    pub async fn shard_reads(&self) -> Result<Option<ShardReads>> {
        match self.writes.shard_reads().await {
            Err(error) if error.is(&Kind::Route(RouteRefusal::NoWriter)) => Ok(None),
            reply => reply,
        }
    }
}

impl DatabaseHandle {
    /// The pinned cut of `places` at `at`, for every shard count (SHARD-v2 ix-interface 2): the one API a two-phase index
    /// read opens its snapshot through. Across shards it delegates to [`ShardReads::pin_cut_for`]. At one shard it is home's
    /// single part over the state the writer holds at `at`, its retention pinned through the same floors (the history floor
    /// and the compaction horizon), refused Busy `rtdb.shard/incomplete` for a version the writer has not applied. The pin
    /// is opt-in: no read that does not open one changes.
    pub async fn pin_cut(&self, places: &BTreeSet<rtdb_value::id::Place>, at: rtdb_value::coord::Version) -> Result<PinnedCut> {
        if let Some(reads) = self.shard_reads().await? {
            return reads.pin_cut_for(places, at).await;
        }
        let (pin, head) = self.writes.pin_read(at).await?;
        Ok(PinnedCut::single(at, head, pin))
    }
}

/// One shard's part of a read across shards: the head it published and the cut it reads at.
#[derive(Clone, Debug)]
pub struct ShardCut {
    pub shard: ShardId,
    pub head: CapturedHead,
    pub cut: Cut,
}

/// The cuts of a read across shards, before it loads its tables.
#[derive(Clone, Debug)]
pub struct ShardCuts {
    /// The read's version `v_r`, at the latest system time any part reads at.
    pub cut: Cut,
    /// In shard order, home's first where the read touches home.
    pub parts: Vec<ShardCut>,
    /// The pinned cut over the parts' owners at the read's version, which every owner's partition of a placed SQL scan
    /// holds its retention through (SHARD-v2 ix-cut): `None` where it could not be opened and for a follower's read, whose
    /// scans of a placed table then refuse `rtdb.shard/pin-missing`.
    pub pinned: Option<std::sync::Arc<PinnedCut>>,
    /// A follower's hold on the cut: the read lease at home that keeps every owner's retention at the cut ([`ShardCuts::leased`]).
    pub lease: Option<std::sync::Arc<ReadLease>>,
}

/// One owner's part of a follower's cut, held while the read lease at home is: it refuses `rtdb/cut-retired` once home refused a
/// renewal or the lease's last answered ttl passed.
#[derive(Debug)]
struct HeldLease {
    lease: std::sync::Arc<ReadLease>,
}

impl HeldOwner for HeldLease {
    fn require_held(&self) -> Result<()> { self.lease.require_held() }
}

/// One owner's part of the pinned cut a read holds, as the capture sees it: held while the cut's lease and the part's are.
#[derive(Debug)]
struct HeldPart {
    cut: std::sync::Arc<PinnedCut>,
    shard: ShardId,
}

impl HeldOwner for HeldPart {
    fn require_held(&self) -> Result<()> {
        self.cut.require_held()?;
        self.cut.part(self.shard).ok_or_else(|| Anomaly::from_code(rtdb_fold_persisted::errors::PIN_MISSING,
            "The pinned cut holds no part of an owner the read reads"))?.require_held()
    }
}

impl ShardCuts {
    /// This follower's cut held by one read lease at home over every owner it reads, taken through `home` at the cut's version
    /// (SHARD-v2 ix-interface 2, A21): the owners' seats read the lease before they trim, so what the read needs stays. A lease
    /// home refuses leaves the cut unpinned, which only a scan of a placed table's SQL sections refuses (`rtdb.shard/pin-missing`).
    pub async fn leased(mut self, home: &std::sync::Arc<dyn rtdb_shard::ShardPort>) -> Self {
        let shards = self.parts.iter().map(|part| part.shard).collect();
        let at = rtdb_value::coord::Version(self.cut.basis.position());
        self.lease = ReadLease::take(std::sync::Arc::clone(home), shards, at).await.ok().map(std::sync::Arc::new);
        self
    }

    /// The part whose head the read answers its catalog from: home's where it touches home, else its first. [`select`]
    /// never returns cuts without a part.
    pub fn primary(&self) -> Option<&ShardCut> {
        self.parts.first()
    }

    /// The read of every part with those of `tables` it holds resident: a table home created after a shard split off
    /// is not in that shard's catalog, and has no rows there.
    pub async fn read(&self, tables: &[TableRef]) -> Result<DatabaseRead> {
        let placement = Arc::clone(&self.primary().ok_or_else(|| {
            Anomaly::from_code(rtdb_fold_persisted::errors::NO_PART, "A read across shards holds no part")
        })?.head.fold().meta);
        let mut parts = Vec::with_capacity(self.parts.len());
        for part in &self.parts {
            parts.push((part.shard, part.head.read(part.cut, &part.held(tables)).await?));
        }
        DatabaseRead::sharded(self.cut, placement, parts, self.capture_pins())
    }

    /// The read across every part admitted for its statements to open (SHARD-v1 §4, Pass J D4): `v_r` stays the
    /// version this selection fixed, each part at its own cut, the catalog answered by the primary part.
    pub fn admitted(&self) -> Result<AdmittedRead> {
        let placement = Arc::clone(&self.primary().ok_or_else(|| {
            Anomaly::from_code(rtdb_fold_persisted::errors::NO_PART, "A read across shards holds no part")
        })?.head.fold().meta);
        let parts = self.parts.iter()
            .map(|part| Ok((part.shard, admit_cut(&part.head, part.cut)?)))
            .collect::<Result<Vec<_>>>()?;
        let parts = NonEmpty::try_from_vec(parts)
            .ok_or_else(|| Anomaly::from_code(rtdb_fold_persisted::errors::NO_PART, "A read across shards holds no part"))?;
        let shards = AdmittedShards::new(self.cut, placement, parts);
        Ok(AdmittedRead::Shards(match self.capture_pins() {
            Some(pins) => shards.with_pins(pins),
            None => shards,
        }))
    }

    /// Every owner's pin at the one cut, held for as long as the capture carrying them lives (SHARD-v2 ix-cut): what a read of
    /// a placed table's SQL sections reads each owner under. `None` where the cut could not be pinned.
    pub fn capture_pins(&self) -> Option<CapturePins> {
        if let Some(lease) = &self.lease {
            return Some(CapturePins::new(self.cut, self.parts.iter().map(|part| {
                (part.shard, std::sync::Arc::new(HeldLease { lease: std::sync::Arc::clone(lease) }) as std::sync::Arc<dyn HeldOwner>)
            }).collect()));
        }
        let pinned = self.pinned.as_ref()?;
        Some(CapturePins::new(self.cut, self.parts.iter().map(|part| {
            (part.shard, std::sync::Arc::new(HeldPart { cut: std::sync::Arc::clone(pinned), shard: part.shard }) as std::sync::Arc<dyn HeldOwner>)
        }).collect()))
    }
}

impl ShardCut {
    fn held(&self, tables: &[TableRef]) -> Vec<TableRef> {
        tables.iter().filter(|table| self.head.contains_table(table)).cloned().collect()
    }
}

/// The cut of each of `shards` at the version `at` selects (SHARD-v1 §4): a fresh read across them at `v_r`
/// ([`ShardReads::fresh`]), `AtLeast` and `Exactly` waiting until every shard is complete through their basis; an
/// `Exactly` read at its basis, and an `AsOf` read at the last version at or below its time that none of the shards
/// passed. Each part reads at its own last batch at or below the version, refused `rtdb/history-window` below its floor.
///
/// Every touched shard is complete through the version the read answers at (V5', SHARD-v2 §3), so the cut's system time
/// is provable there.
pub async fn select(reads: &ShardReads, shards: &BTreeSet<ShardId>, storage: &DatabaseFiles, selector: ReadSelector) -> Result<ShardCuts> {
    let basis = selector.required_version();
    let fresh = reads.fresh(shards, basis).await?;
    let heads: Vec<(ShardId, CapturedHead)> = fresh.heads.into_iter()
        .map(|part| (part.shard, CapturedHead::from(part.head))).collect();
    let version = match selector.point {
        ReadPoint::Exact(basis) => basis.position(),
        ReadPoint::AsOf(time) => {
            let mut latest = 0;
            for (_, head) in &heads {
                let pos = storage.batch_at(head, time).await?;
                latest = latest.max(head.surviving_position_at(pos, time));
            }
            latest.min(fresh.version.0)
        }
        ReadPoint::Head | ReadPoint::Linearizable => fresh.version.0,
    };
    // SHARD-v2 R1: every read at a version below the floor in force is refused CutRetired, as a pinned cut is.
    reads.require_not_retired(rtdb_value::coord::Version(version))?;
    let mut cuts = cuts_at(heads, storage, version, version, selector).await?;
    // Every owner the read touches is pinned at the one cut it was admitted at. A pin that cannot open leaves the read
    // unpinned, which only a scan of a placed table's SQL sections refuses (`rtdb.shard/pin-missing`).
    cuts.pinned = reads.pin_cut(shards, rtdb_value::coord::Version(cuts.cut.basis.position())).await.ok().map(std::sync::Arc::new);
    Ok(cuts)
}

/// One shard as a follower folded it from home's log and its own database: its head, and the version through which the
/// follower reached its stream, and home's newest Mark the follower folded (SHARD-v2 §3), the same for every part of one
/// read.
#[derive(Clone, Debug)]
pub struct FollowerPart {
    pub shard: ShardId,
    pub head: CapturedHead,
    pub streamed: u64,
    pub marks: std::sync::Arc<Marks>,
}

impl FollowerPart {
    /// The version through which the follower reached this shard's stream: its head's, or the newest frame it read, or its
    /// fence. The shard is complete through `v` iff this reaches `min(last_grant, v)` (V5').
    pub fn complete_through(&self) -> u64 { self.streamed }
}

/// The cuts of a read across shards from heads a follower folded from home's multiplexed log (SHARD-v1 §4), home's
/// first. Home's Mark names, for each shard, the last version granted to it, and a shard is complete through `v` iff the
/// version the follower reached its stream through ([`FollowerPart::complete_through`]) is at or above `min(last_grant, v)`
/// (V5'). The read is at `v_c`, the highest version every touched shard is proven complete through: `Latest` and
/// `AtLeast` answer at `v_c`, `Exactly` at its basis, and `AsOf` at the last version at or below its time and `v_c`. A
/// basis above `v_c` is refused [`SHARD_INCOMPLETE`] (Busy) until a durable Mark at or above it is folded and the follower
/// has read what it lists; a linearizable read is the writer's. Every shard is proven complete through the version it
/// answers at, so its system time is provable.
pub async fn complete_cuts(
    parts: Vec<FollowerPart>, storage: &DatabaseFiles, selector: ReadSelector, admission: &super::read::ReadAdmission,
) -> Result<ShardCuts> {
    let marks = parts.first().map(|part| std::sync::Arc::clone(&part.marks))
        .ok_or_else(|| Anomaly::from_code(rtdb_fold_persisted::errors::NO_PART, "A read across shards touches no shard"))?;
    let reached = parts.iter().map(|part| (part.shard, rtdb_value::coord::Version(part.complete_through()))).collect();
    let complete = marks.frontier(&reached, rtdb_value::coord::Version(0)).0;
    let heads: Vec<(ShardId, CapturedHead)> = parts.into_iter().map(|part| (part.shard, part.head)).collect();
    if selector.is_linearizable() {
        return Err(Anomaly::from_code(crate::errors::FOLLOWER_SOURCE, "A linearizable read is the writer's"));
    }
    if selector.required_version().is_some_and(|version| version.0 > complete) {
        return Err(incomplete(complete));
    }
    let version = match selector.point {
        ReadPoint::Linearizable => unreachable!(),
        ReadPoint::Head => complete,
        ReadPoint::Exact(basis) => basis.position(),
        ReadPoint::AsOf(time) => {
            let mut latest = 0;
            for (_, head) in &heads {
                let pos = storage.batch_at(head, time).await?;
                latest = latest.max(head.surviving_position_at(pos, time));
            }
            latest.min(complete)
        }
    };
    // SHARD-v2 R1, R52: the floor in force now and the committed family mask come from the one admission every replica read
    // takes (`DatabaseHandle::admit_replica_read`), never from what this follower folded, so a raise it has not folded refuses
    // and every owner part reads under the mask, without waiting on any resolution.
    admission.require_cut(version)?;
    let heads = heads.into_iter().map(|(shard, head)| (shard, admission.admit_owner(&head))).collect();
    cuts_at(heads, storage, version, complete, selector).await
}

fn incomplete(complete: u64) -> Anomaly {
    Anomaly::from_code(rtdb_writer::errors::INCOMPLETE, "A shard the read touches is not yet folded through the read's basis here")
        .with_context("complete-through", complete.into())
}

/// Each of `heads` at its own last batch at or below `version`, refused `rtdb/history-window` below its floor. The cut's
/// system time is reported only as far as a follower can prove every shard complete: through `provable`, so a `version`
/// above it reports the time of the last version at or below `provable`, which no shard can still change.
async fn cuts_at(
    heads: Vec<(ShardId, CapturedHead)>, storage: &DatabaseFiles, version: u64, provable: u64, selector: ReadSelector,
) -> Result<ShardCuts> {
    let mut parts = Vec::with_capacity(heads.len());
    let check_undone = matches!(selector.point, ReadPoint::Exact(_) | ReadPoint::AsOf(_));
    for (shard, head) in heads {
        if check_undone {
            head.check_not_undone(version)?;
        }
        let current = head.cut();
        let cut = if current.basis.position() <= version { current }
            else { exact(&head, storage, Basis::new(current.basis.database_id(), version)).await? };
        rtdb_fold_persisted::read::within_floor(cut, head.history_floor())?;
        if let Some(cap) = selector.cap {
            rtdb_fold_persisted::read::within_floor(Cut { basis: cut.basis, system_time: cap }, head.history_floor())?;
        }
        parts.push(ShardCut { shard, head, cut });
    }
    // `fresh` answers in shard order, so home's part, shard 0, is first where the read touches home.
    let first = parts.first().map(|part| part.cut)
        .ok_or_else(|| Anomaly::from_code(rtdb_fold_persisted::errors::NO_PART, "A read across shards touches no shard"))?;
    for required in [selector.floor, selector.exact_basis()].into_iter().flatten() {
        if required.database_id() != first.basis.database_id() {
            return Err(Anomaly::from_code(rtdb_fold_persisted::errors::FOREIGN_BASIS, "The basis belongs to another database id"));
        }
    }
    if let Some(floor) = selector.floor && floor.position() > version {
        return Err(rtdb_fold_persisted::persisted::basis_ahead());
    }
    let system_time = if provable >= version {
        parts.iter().map(|part| part.cut.system_time).max().unwrap_or(first.system_time)
    } else {
        let mut latest = None;
        for part in &parts {
            let cut = if part.cut.basis.position() <= provable { part.cut }
                else { exact(&part.head, storage, Basis::new(part.cut.basis.database_id(), provable)).await? };
            latest = latest.max(Some(cut.system_time));
        }
        latest.unwrap_or(first.system_time)
    };
    Ok(ShardCuts { cut: Cut { basis: Basis::new(first.basis.database_id(), version), system_time }, parts, pinned: None, lease: None })
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use rtdb_budget::memory::MemoryBudget;
    use rtdb_fold_core::erasure::LineageErasures;
    use rtdb_fold_persisted::{catalog::PageCache, head::HeadState, history::DbHead};
    use rtdb_format::{log_record::shard::ShardId, trie::TrieConfig};
    use rtdb_unit_store::{cache::BufferPool, unit_store::UnitStore};
    use rtdb_value::coord::SpaceId;

    use super::*;
    use crate::{read::ReadAdmission, read_files::DatabaseFiles};

    /// An owner's follower part: its folded state, which no resolution of any erase reached, complete through version 0.
    fn part(shard: ShardId) -> FollowerPart {
        let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
        let head = HeadState::empty(SpaceId([3; 32]), DbHead::genesis([1; 16]), &store, PageCache::new(MemoryBudget::new(1 << 20)),
            TrieConfig::default(), rtdb_keys::memory::lineage_keys());
        FollowerPart { shard, head: head.into(), streamed: 0, marks: Arc::new(Marks::default()) }
    }

    /// SHARD-v2 R52 (unrun; the fixtures follow `read_residency_tests` and are guesses): a follower's cuts across shards read
    /// every owner part under the committed family mask through `ReadAdmission::admit_owner`, so a row carrying a unit the family
    /// root closed is hidden at each owner, though the follower folded no erase and no member resolved it. The follower's own
    /// folded state still holds no closure (the admission alone hid the row), and a mask-free admission leaves the parts as folded.
    #[tokio::test]
    async fn a_followers_cuts_read_every_owner_under_the_committed_mask_though_none_folded_the_erase() {
        let unit = rtdb_value::unit_digest::UnitDigest::of(b"u1").0;
        let mut committed = LineageErasures::default();
        committed.issue_family([9; 16], 4, [unit]);
        committed.close_units([unit], rtdb_value::timestamp::Timestamp(40));
        let files = DatabaseFiles::from(Arc::new(BufferPool::in_memory(1 << 20, rtdb_effects::system::monotonic())));
        let parts = || vec![part(ShardId::HOME), part(ShardId(2))];

        let admitted = complete_cuts(parts(), &files, ReadSelector::latest(), &ReadAdmission::committed(None, Arc::new(committed))).await.unwrap();
        assert_eq!(admitted.parts.len(), 2);
        for cut in &admitted.parts {
            let masks = cut.head.fold().snapshot().lineage_erasures();
            assert!(masks.closes(&unit), "the owner part of {:?} reads under the committed mask", cut.shard);
            assert!(masks.has_inherited_unit_masks(), "the mask is taken whole, its inherited closure included");
        }
        for folded in parts() {
            assert!(!folded.head.fold().snapshot().lineage_erasures().closes(&unit), "the folded follower state holds no closure of the erase");
        }
        let unmasked = complete_cuts(parts(), &files, ReadSelector::latest(), &ReadAdmission::committed(None, Arc::new(LineageErasures::default())))
            .await.unwrap();
        assert!(unmasked.parts.iter().all(|cut| !cut.head.fold().snapshot().lineage_erasures().closes(&unit)));
    }

    /// SHARD-v2 R1 at N > 1 (unrun; GUESSED: the parts are complete through version 0 and `Marks::default` names no grant, so
    /// the follower's `Latest` cut is version 0): the follower path `complete_cuts` takes the floor from the admission, not
    /// from what its parts folded, so a cut below the raised floor is refused `CutRetired` though no part folded the raise,
    /// and one at or above it, or under no floor, is admitted.
    #[tokio::test]
    async fn a_followers_cuts_across_shards_below_the_raised_floor_are_refused_cut_retired() {
        let files = DatabaseFiles::from(Arc::new(BufferPool::in_memory(1 << 20, rtdb_effects::system::monotonic())));
        let parts = || vec![part(ShardId::HOME), part(ShardId(2))];
        let masks = || Arc::new(LineageErasures::default());

        let refused = complete_cuts(parts(), &files, ReadSelector::latest(), &ReadAdmission::committed(Some(9), masks())).await.unwrap_err();
        assert_eq!(refused.code.name, rtdb_writer::errors::CUT_RETIRED.name, "the cut at version 0 lies below the floor in force");
        for floor in [None, Some(0)] {
            let admitted = complete_cuts(parts(), &files, ReadSelector::latest(), &ReadAdmission::committed(floor, masks())).await;
            assert!(admitted.is_ok(), "a cut at or above the floor ({floor:?}) is admitted: {:?}", admitted.err());
        }
    }

    /// SHARD-v2 R1, V5' (unrun; GUESSED: that `required_version` names an exact basis, that an empty head's cut is at version
    /// 0 so every cut reads there): `complete_cuts` against a follower whose shard 2 lags its last grant. Home's Mark at 9 lists
    /// shard 2's last grant at 7; shard 2's stream is folded through 3 only, so the follower proves versions through 3
    /// complete: a `Latest` read answers at 3 and not at the Mark's 9, an exact basis above 3 is refused `incomplete` (Busy), and
    /// once shard 2 reaches its last grant the read is at 9. The floor check of the admission rides every one of them.
    #[tokio::test]
    async fn a_lagging_shard_follower_answers_only_through_the_version_its_streams_prove_complete() {
        use rtdb_shard::MarkVector;
        use rtdb_value::coord::Version;

        let files = DatabaseFiles::from(Arc::new(BufferPool::in_memory(1 << 20, rtdb_effects::system::monotonic())));
        let marks = Arc::new(Marks::newest(Some(MarkVector {
            w: Version(9),
            time_floor: None,
            last_grant: [(ShardId::HOME, Version(9)), (ShardId(2), Version(7))].into(),
        })));
        let parts = |home: u64, two: u64| {
            let (mut home_part, mut two_part) = (part(ShardId::HOME), part(ShardId(2)));
            (home_part.streamed, two_part.streamed) = (home, two);
            home_part.marks = Arc::clone(&marks);
            two_part.marks = Arc::clone(&marks);
            vec![home_part, two_part]
        };
        let admission = || ReadAdmission::committed(None, Arc::new(LineageErasures::default()));

        let lagging = complete_cuts(parts(9, 3), &files, ReadSelector::latest(), &admission()).await.unwrap();
        assert_eq!(lagging.cut.basis.position(), 3, "shard 2's stream proves complete only through 3");
        let basis = Basis::new(lagging.cut.basis.database_id(), 5);
        let refused = complete_cuts(parts(9, 3), &files, ReadSelector::exact(basis), &admission()).await.unwrap_err();
        assert_eq!(refused.code.name, rtdb_writer::errors::INCOMPLETE.name, "a basis above the proven frontier is not delivered yet");

        let caught_up = complete_cuts(parts(9, 7), &files, ReadSelector::latest(), &admission()).await.unwrap();
        assert_eq!(caught_up.cut.basis.position(), 9, "every shard reached its last grant: the Mark's version is complete");
    }
}
