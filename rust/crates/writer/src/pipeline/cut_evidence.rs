use rtdb_unit_store::unit_store::UnitStore;
use logkeeper_contract::{BatchSeal, Head, Lsn, Refusal, SegmentRef, Versioned};
use rtdb_unit_store::seal_archive::{Archive, SegmentRange};
use rtdb_log::seal_pack::{self, malformed as invalid_evidence};
use rtdb_log::{DatabaseLog, log_error, restorable_floor::RestorableFloor, segment_log::{commitment::StoredFrame, next}};
use rtdb_log::sealed_frame::SealedFrame;
use rtdb_value::error::{Anomaly, AnomalyCategory, Result};
use uuid::Uuid;

use super::writer::WriteView;
use rtdb_log::segment_log::SeatedLog;
use rtdb_unit_store::{publication::{UploadTag, WriterEpoch as PublicationEpoch}, unit_store::LineageStore};
use rtdb_value::coord::{Version, WriterEpoch};
use std::sync::Arc;

const ARCHIVE_PAGE: usize = 128;
pub(super) const PACK_RECORDS: u64 = 256;

fn below_archive_floor(head: &Versioned<Head>, end: Lsn) -> Result<bool> {
    let floor = RestorableFloor::recorded_lsn(head).map_err(log_error)?;
    Ok(floor.is_some_and(|floor| end < floor))
}

/// Reads an Exact cut's frame and original seal from its segment pack.
pub async fn read_kept_cut(
    store: &UnitStore, domain: &str, database: Uuid, at: Lsn,
) -> Result<Option<SealedFrame>> {
    Archive::new(store, domain, database).cut(at).await
}

impl WriteView<'_> {
    /// Reads a retained frame with its inclusion proof under its batch's original seal.
    /// `None` means the frame committed and its seal is pending.
    pub async fn adapter_cut_evidence(&self, position: u64) -> Result<Option<SealedFrame>> {
        self.cut_evidence(self.cut_lsn(Version(position))?, None).await
    }

    /// The record a cut at `version` ends at, through the database's stream map: a seal and a frame are
    /// held by log position (SHARD-v1 §11 F1). Home's multiplexed log (N > 1) holds the frame on whichever stream
    /// carries the version, at the position home appended it in arrival order, which no one offset gives.
    pub(super) fn cut_lsn(&self, version: Version) -> Result<Lsn> {
        let state = self.database.state();
        if state.sharded() {
            return state.home.lsn(version)
                .ok_or_else(|| Anomaly::from_code(rtdb_tx::errors::VERSION_UNMAPPED, "A version names no record of home's log"));
        }
        state.stream.own_lsn(version)
    }

    /// The evidence of the cut ending at the record `at`.
    pub(super) async fn cut_evidence(&self, at: Lsn, parked: Option<&DatabaseLog>) -> Result<Option<SealedFrame>> {
        let state = self.database.state();
        if (at < state.log_floor || self.database.db_log.seat().is_none())
            && let Some(kept) = self.kept_cut(at).await?
        {
            return Ok(Some(kept));
        }
        if at > state.head {
            return Err(Anomaly::from_code(crate::errors::CUT_NOT_APPLIED, "The requested cut is not applied here"));
        }
        // Both are log positions: the predecessor root's `through`, and the record the cut ends at.
        let inherited_through = state.transactions.head().meta.birth_edge().map_or(0, |edge| edge.through.0);
        let committed = at.0 > inherited_through;
        let holding = match (self.cut_segment(at).await?, parked) {
            (None, Some(log)) => log.segment_holding(at).await.map_err(log_error)?.map(|segment| (log, segment)),
            (holding, _) => holding,
        };
        if let Some((log, segment)) = holding.filter(|(log, segment)| segment.genesis.db.same_database(&log.db)) {
            match log.frame_batch(&segment, at).await {
                Ok(batch) => return batch.take(at).map(Some),
                Err(error) if matches!(error.category(), AnomalyCategory::NotFound | AnomalyCategory::Unavailable) => {}
                Err(error) => return Err(error),
            }
        }
        // A drop can publish the pack while a read of its segment is in flight.
        if let Some(kept) = self.kept_cut(at).await? {
            return Ok(Some(kept));
        }
        if committed { return Ok(None); }
        // A retained frame whose segment is gone has an archive entry before reclamation releases the key.
        Err(Anomaly::from_code(crate::errors::CUT_UNSEALABLE, "The cut has no committed frame in this database's log")
            .with_context("position", at.0.into()))
    }

    pub(super) async fn kept_cut(&self, at: Lsn) -> Result<Option<SealedFrame>> {
        let options = &self.database.options;
        read_kept_cut(self.database.store.as_ref(), &options.domain, options.database, at).await
    }

    async fn cut_segment(&self, at: Lsn) -> Result<Option<(&DatabaseLog, SegmentRef)>> {
        if at > self.database.state().head {
            return Ok(None);
        }
        let Some(seat) = self.database.db_log.seat() else { return Ok(None) };
        let stand = seat.stand();
        let segment = match stand.newest_first().find(|segment| at >= segment.genesis.base) {
            Some(segment) => Some(segment.clone()),
            None => seat.log.segment_holding(at).await.map_err(log_error)?,
        };
        Ok(segment.filter(|segment| segment.genesis.db.same_database(&seat.log.db)).map(|segment| (&seat.log, segment)))
    }

    fn birth_segment(&self, segment: &SegmentRef) -> bool {
        let meta = &self.database.state().transactions.head().meta;
        if let Some(edge) = meta.birth_edge() {
            edge.through.0.checked_add(1) == Some(segment.genesis.base.0)
        } else {
            matches!(segment.genesis.predecessor, logkeeper_contract::Predecessor::Empty)
        }
    }

    async fn is_forked_genesis_segment(&self, segment: &SegmentRef) -> Result<bool> {
        match &segment.genesis.predecessor {
            logkeeper_contract::Predecessor::Root {
                basis: logkeeper_contract::RootBasis::Fork { .. } | logkeeper_contract::RootBasis::Lost { .. },
                ..
            } => Ok(true),
            logkeeper_contract::Predecessor::Empty => {
                if let Some(state) = self.database.seat.health.prefix() {
                    return Ok(state.transactions.head().meta.succeeds_loss().is_some());
                }
                Ok(rtdb_unit_store::crypt::lineage::lineage(
                    self.database.store.as_ref(), self.database.options.database,
                ).await?.born_of.is_some())
            }
            _ => Ok(false),
        }
    }

    async fn ensure_durable_fork_birth(
        &self, epoch: super::AppendAuthority, log: &DatabaseLog, segment: &SegmentRef, through: Lsn,
    ) -> Result<()> {
        if through < segment.genesis.base || !self.is_forked_genesis_segment(segment).await? {
            return Ok(());
        }
        if let Some(registers) = &log.scoped_heads {
            if registers.fork_birth(&log.db).await.map_err(log_error)?.is_some() {
                return Ok(());
            }
            let birth = rtdb_log::sealed_frame::SealedBirth::from_batch(log.frame_batch(segment, segment.genesis.base).await?)?;
            registers.publish_fork_birth(&birth).await.map_err(log_error)?;
            return Ok(());
        }
        let options = &self.database.options;
        let archive = Archive::new(self.database.store.as_ref(), &options.domain, options.database);
        if archive.birth().await?.is_some() {
            return Ok(());
        }
        self.archive_birth_batch(epoch, log, segment, &archive).await
    }

    async fn archive_birth_batch(
        &self, epoch: super::AppendAuthority, log: &DatabaseLog, segment: &SegmentRef, archive: &Archive<'_>,
    ) -> Result<()> {
        let at = segment.genesis.base;
        let seals = pack_seals(log, segment, Lsn(at.0 - 1), at, at).await?;
        let last = seals.last().ok_or_else(invalid_evidence)?.last;
        if last != at { return Err(invalid_evidence()); }
        let page = log.segments.read(segment, at, 1).await.map_err(log_error)?;
        let [(position, record)] = <[_; 1]>::try_from(page.records).map_err(|_| invalid_evidence())?;
        if position != at { return Err(invalid_evidence()); }
        let opening = StoredFrame::opening(&record.bytes)?;
        if opening.commitment()? != record.plain_commit || opening.header.birth().is_none() {
            return Err(invalid_evidence());
        }
        let bytes = seal_pack::encode(&segment.genesis, &seals, &[opening])?;
        let publication = self.database.flush_read().publications_under(epoch).publication();
        let birth_range = SegmentRange { first: at, last: at, segment: segment.id.0 };
        let pack = archive.keep(publication.store.as_ref(), birth_range, bytes).await?;
        publication.keys.publish().await?;
        archive.repair_pack_name(&pack, self.database.options.units.keys(), &publication.keys).await?;
        archive.publish(pack).await
    }

    async fn require_durable_fork_birth(&self, log: &DatabaseLog, segment: &SegmentRef) -> Result<()> {
        if !self.is_forked_genesis_segment(segment).await? {
            return Ok(());
        }
        let durable = match &log.scoped_heads {
            Some(registers) => registers.fork_birth(&log.db).await.map_err(log_error)?.is_some(),
            None => {
                let options = &self.database.options;
                Archive::new(self.database.store.as_ref(), &options.domain, options.database).birth().await?.is_some()
            }
        };
        if !durable {
            return Err(super::restore::birth_evidence_missing());
        }
        Ok(())
    }

    pub(super) async fn keep_rolled_evidence(&self, epoch: super::AppendAuthority) -> Result<()> {
        let seat = self.database.db_log.seat().ok_or_else(rtdb_log::no_writer)?;
        let stand = seat.stand();
        if stand.tail.is_empty() { return Ok(()); }
        let head = seat.log.head().await.map_err(log_error)?;
        for (segment, next_segment) in stand.tail.iter().zip(stand.tail.iter().skip(1).chain(std::iter::once(&stand.segment))) {
            let end = next_segment.genesis.predecessor_end();
            self.keep_segment_evidence(epoch, &seat.log, &head, segment, end).await?;
        }
        Ok(())
    }

    pub(super) async fn keep_full_evidence_packs(
        &self, epoch: super::AppendAuthority, through: Lsn,
    ) -> Result<()> {
        let seat = self.database.db_log.seat().ok_or_else(rtdb_log::no_writer)?;
        let segment = seat.segment();
        if through.0.saturating_sub(segment.genesis.predecessor_end().0) < PACK_RECORDS { return Ok(()); }
        let head = seat.log.head().await.map_err(log_error)?;
        self.keep_evidence(epoch, &seat.log, &head, &segment, through, false).await
    }

    pub(super) async fn keep_segment_evidence(
        &self, epoch: super::AppendAuthority, log: &DatabaseLog, head: &Versioned<Head>, segment: &SegmentRef, through: Lsn,
    ) -> Result<()> {
        self.keep_evidence(epoch, log, head, segment, through, true).await?;
        self.ensure_durable_fork_birth(epoch, log, segment, through).await
    }

    async fn keep_evidence(
        &self, epoch: super::AppendAuthority, log: &DatabaseLog, head: &Versioned<Head>,
        segment: &SegmentRef, through: Lsn, closed: bool,
    ) -> Result<()> {
        self.archive_feed(epoch).keep_packs(log, head, segment, through, closed, self.birth_segment(segment)).await
    }

    /// Home's archive feed: its packs sealed under the publications `publications_under(epoch)` gives its flushes.
    fn archive_feed(&self, epoch: super::AppendAuthority) -> ArchiveFeed {
        let options = &self.database.options;
        ArchiveSource { store: Arc::clone(&self.database.store), domain: options.domain.clone(), units: options.units.clone() }
            .feed(options.database, WriterEpoch(epoch.epoch.0))
    }

    pub async fn puncture_parked_records(&self, log: &DatabaseLog, segment: &SegmentRef, coverage: &logkeeper_contract::Checkpoint) -> Result<()> {
        let roots = std::sync::Arc::clone(&self.database.options.parent_roots);
        logkeeper_contract::admit_drop(log.head_reads.as_ref(), log.segments.as_ref(), segment, coverage, log.verifier.as_ref(), roots.as_ref())
            .await.map_err(log_error)?;
        self.puncture_segment_records(log, segment, coverage.through, coverage).await
    }

    pub async fn drop_parked_history(
        &self, log: &DatabaseLog, segment: &SegmentRef, coverage: &logkeeper_contract::Checkpoint,
    ) -> Result<()> {
        use rtdb_log::segment_log::{DropCoveredError, DropDisposition, segment_log_error};

        let roots = &self.database.options.parent_roots;
        let drop = drop_journalled_segment(self.database.store.as_ref(), log, segment, coverage.through, coverage, roots.as_ref(),
            || self.puncture_segment_records(log, segment, coverage.through, coverage)).await;
        match drop {
            Ok(DropDisposition::Dropped) => Ok(()),
            // The refused intent stays withdrawn; the park still receives the refusal.
            Ok(DropDisposition::StillNeeded) => {
                Err(segment_log_error(rtdb_log::segment_log::log_error(Refusal::Needed { through: coverage.through })))
            }
            Err(DropCoveredError::Evidence(error)) => Err(error),
            Err(DropCoveredError::Log(error)) => Err(segment_log_error(error)),
        }
    }

    pub(super) async fn puncture_segment_records(
        &self, log: &DatabaseLog, segment: &SegmentRef, through: Lsn, coverage: &logkeeper_contract::Checkpoint,
    ) -> Result<()> {
        use rtdb_fold_persisted::durable_roots::{ColdRoot, object_at};
        use rtdb_value::schema::Schema;
        use rtdb_tx::log_entry::RecordLog;

        if segment.genesis.base > through { return Ok(()); }
        self.require_durable_fork_birth(log, segment).await?;
        let database = self.database.options.database;
        let image = object_at(self.database.store.as_ref(), database, coverage.through).await?;
        if log.database() != database || logkeeper_contract::root_digest(&image.root) != coverage.root {
            return Err(invalid_evidence());
        }
        let ColdRoot::Root(root) = image.decode()? else { return Err(invalid_evidence()); };
        if root.root_publish.through.0 < through.0 {
            return Err(invalid_evidence());
        }
        let mut next = segment.genesis.base;
        let mut batch = None::<logkeeper_contract::PlainBatch>;
        while next <= through {
            let page = log.segments.read(segment, next, ARCHIVE_PAGE).await.map_err(log_error)?;
            if page.records.is_empty() { return Err(invalid_evidence()); }
            for (at, record) in page.records {
                if at != next || at > through { return Err(invalid_evidence()); }
                if batch.as_ref().is_none_or(|batch| !batch.seal.holds(at)) {
                    batch = Some(log.segments.plain_batch(segment, at).await.map_err(log_error)?);
                }
                let current_batch = batch.as_ref().expect("batch holding the record was read");
                let is_restore = match self.database.db_log.open_frame(at, &record, segment, current_batch).await {
                    Ok(Some(opened)) => self.database.db_log.decode(at, &opened)?.sections
                        .section(<rtdb_history::lineage::Restored as Schema>::NAME).is_some(),
                    Ok(None) => {
                        next = rtdb_log::segment_log::next(at)?;
                        continue;
                    }
                    Err(rtdb_log::segment_log::SegmentLogError::Equivocated { .. }) => false,
                    Err(error) => return Err(rtdb_log::segment_log::segment_log_error(error)),
                };
                if !is_restore {
                    self.database.db_log.puncture_frame(at, &record, segment, current_batch).await?;
                }
                next = rtdb_log::segment_log::next(at)?;
            }
        }
        Ok(())
    }

}

/// Drops one admitted segment of `log` through the drop-intent journal (c3058b2cd9): the admission and its extent are
/// recorded before Logkeeper deletes the segment, and the key tombstones settle in both regions after it, so a crash at
/// any step resumes ([`rtdb_unit_store::reclaim_ledger::CollectionRecords::resume_segment_drops`]) and the settled extents
/// tile the log a disposal receipt needs (SHARD-v2 R1). Home's drops and every shard database's drops take this one path.
/// A fresh drop must pass `admit_drop` under `coverage` and prepare its evidence before writing the intent.
/// Logkeeper's `drop_segment` admits again before it deletes `K_S`, so a
/// refusal as still needed there means the key was not deleted: the record this attempt made is withdrawn, since a resume
/// would delete `K_S` on its strength, and the drop answers `StillNeeded`. A record an earlier attempt left stays pending
/// for the resume to finish, as that attempt may have sent the key deletion.
pub async fn drop_journalled_segment<Prepare>(
    store: &UnitStore, log: &DatabaseLog, segment: &SegmentRef, end: Lsn,
    coverage: &logkeeper_contract::Checkpoint, roots: &dyn logkeeper_contract::RootFetch,
    prepare: impl FnOnce() -> Prepare + Send,
) -> std::result::Result<rtdb_log::segment_log::DropDisposition, rtdb_log::segment_log::DropCoveredError>
where
    Prepare: std::future::Future<Output = Result<()>> + Send,
{
    use rtdb_log::segment_log::{DropCoveredError, DropDisposition, write_error};
    use rtdb_unit_store::reclaim_ledger::{CollectionRecords, SegmentExtent, SegmentRetirementState};

    let segment_id = Uuid::from_u128(segment.id.0);
    let records = CollectionRecords::new(store);
    let extent = SegmentExtent::fenced(&segment.genesis, end);
    match records.segment_drop(log.database(), segment_id, extent).await.map_err(DropCoveredError::Evidence)? {
        Some(SegmentRetirementState::Settled(_)) => return Ok(DropDisposition::Dropped),
        Some(SegmentRetirementState::Pending) => {
            records.resume_segment_drop(log, segment_id, extent, Some(coverage)).await.map_err(DropCoveredError::Evidence)?;
            return Ok(DropDisposition::Dropped);
        }
        Some(SegmentRetirementState::Withdrawn) | None => {}
    }
    let admission = {
        let _restore = log.scope_restore_register();
        logkeeper_contract::admit_drop(log.head_reads.as_ref(), log.segments.as_ref(), segment, coverage, log.verifier.as_ref(), roots).await
    };
    match admission {
        Ok(()) => {}
        Err(Refusal::Needed { .. }) => return Ok(DropDisposition::StillNeeded),
        Err(error) => return Err(DropCoveredError::Log(rtdb_log::segment_log::log_error(error))),
    }
    prepare().await.map_err(DropCoveredError::Evidence)?;
    let (retirement, started) = records.begin_segment_drop(log.database(), segment_id, extent).await
        .map_err(DropCoveredError::Evidence)?;
    if matches!(retirement.state, SegmentRetirementState::Settled(_)) {
        return Ok(DropDisposition::Dropped);
    }
    match log.maintenance.drop_segment(segment, coverage).await {
        Ok(()) => {}
        Err(logkeeper_contract::WriteError::Definite(Refusal::NotFound)) => {
            log.settle_admitted_segment_drop(segment_id).await.map_err(DropCoveredError::Evidence)?;
        }
        Err(logkeeper_contract::WriteError::Definite(Refusal::Needed { .. })) => {
            if started {
                records.withdraw_segment_drop(log.database(), segment_id).await.map_err(DropCoveredError::Evidence)?;
            }
            return Ok(DropDisposition::StillNeeded);
        }
        Err(error) => return Err(DropCoveredError::Log(write_error(error))),
    }
    records.acknowledge_segment_drop(log, segment_id, extent).await.map_err(DropCoveredError::Evidence)?;
    Ok(DropDisposition::Dropped)
}

/// Where a database family's seal archives lie and what seals their packs (SEALREC-v1, R79 §3.2 "Sources of seals" 4): the
/// store, the storage domain and the family's units. Home's writer feeds its own database's archive through it, and every owner
/// writer of a placed database feeds its own database's, with the one code ([`ArchiveFeed::keep_packs`]).
#[derive(Clone)]
pub struct ArchiveSource {
    pub store: Arc<UnitStore>,
    pub domain: String,
    pub units: LineageStore,
}

impl ArchiveSource {
    /// Reads the original seal from the log or its archive when the covering segment has been trimmed.
    pub async fn frame(&self, log: &DatabaseLog, at: Lsn) -> Result<Option<SealedFrame>> {
        if let Some(segment) = log.segment_holding(at).await.map_err(log_error)? {
            match log.frame_batch(&segment, at).await {
                Ok(batch) => return Ok(Some(batch.take(at)?)),
                Err(error) if matches!(error.category(), AnomalyCategory::NotFound | AnomalyCategory::Unavailable) => {}
                Err(error) => return Err(error),
            }
        }
        read_kept_cut(self.store.as_ref(), &self.domain, log.database(), at).await
    }

    pub async fn archived_frame(&self, database: Uuid, at: Lsn) -> Result<Option<SealedFrame>> {
        read_kept_cut(self.store.as_ref(), &self.domain, database, at).await
    }

    /// The feed of `database`'s archive, its packs sealed under publications tagged with the writer epoch `epoch`, as a writer's
    /// own publications are.
    pub fn feed(&self, database: Uuid, epoch: WriterEpoch) -> ArchiveFeed {
        ArchiveFeed {
            tag: UploadTag::writer(Arc::clone(&self.store), database, PublicationEpoch::new(epoch.0)),
            source: self.clone(),
            database,
        }
    }
}

/// One database's seal archive feed under one writer epoch (R79 §3.2): what keeps the packs of the segments that writer
/// appended to.
#[derive(Clone)]
pub struct ArchiveFeed {
    source: ArchiveSource,
    database: Uuid,
    tag: UploadTag,
}

/// Whether a commit that moved a seat's acknowledged head from `before` to `through`, on a segment whose records start after
/// `segment_base`, makes packs due: the fenced segments' once the seat rolled since `before`, and the seat's own full packs once
/// the commit crossed a pack boundary. Home's writer and every owner writer decide by it (R79 §3.2).
pub fn packs_due(before: u64, through: u64, segment_base: u64) -> (bool, bool) {
    let rolled = before <= segment_base;
    let full = before.saturating_sub(segment_base) / PACK_RECORDS < through.saturating_sub(segment_base) / PACK_RECORDS;
    (rolled, full)
}

impl ArchiveFeed {
    pub async fn original_frame(&self, log: &DatabaseLog, at: Lsn) -> Result<Option<SealedFrame>> {
        self.source.frame(log, at).await
    }

    pub fn database(&self) -> Uuid { self.database }

    fn archive(&self) -> Archive<'_> {
        Archive::new(self.source.store.as_ref(), &self.source.domain, self.database)
    }

    /// Keeps the packs of `segment` through `through` that the archive does not hold: every one where the segment is `closed`
    /// (a roll fenced it), else only full ones. `birth` says the segment's first record is the database's birth frame.
    pub async fn keep_packs(
        &self, log: &DatabaseLog, head: &Versioned<Head>, segment: &SegmentRef, through: Lsn, closed: bool, birth: bool,
    ) -> Result<()> {
        if through < segment.genesis.base { return Ok(()); }
        if below_archive_floor(head, through)? { return Ok(()); }
        let archive = self.archive();
        let Some(mut first) = archive.first_unarchived(archive_range(segment, through)).await? else { return Ok(()); };
        while first <= through {
            let target = Lsn(first.0.saturating_add(PACK_RECORDS - 1));
            if !closed && target > through { break; }
            let seals = pack_seals(log, segment, Lsn(first.0 - 1), target.min(through), through).await?;
            let last = seals.last().ok_or_else(invalid_evidence)?.last;
            let mut at = first;
            let mut openings = Vec::new();
            'records: loop {
                let max = (last.0 - at.0 + 1).min(ARCHIVE_PAGE as u64) as usize;
                let page = log.segments.read(segment, at, max).await.map_err(log_error)?;
                if page.records.is_empty() { return Err(invalid_evidence()); }
                for (position, record) in page.records {
                    if position != at { return Err(invalid_evidence()); }
                    let opening = StoredFrame::opening(&record.bytes)?;
                    if opening.commitment()? != record.plain_commit { return Err(invalid_evidence()); }
                    openings.push(opening);
                    if at == last { break 'records; }
                    at = next(at)?;
                }
            }
            let born = first == segment.genesis.base && birth;
            if born != openings.first().is_some_and(|frame| frame.header.birth().is_some()) { return Err(invalid_evidence()); }
            let bytes = seal_pack::encode(&segment.genesis, &seals, &openings)?;
            let publication = super::flush::Publications::sealed(self.source.units.clone(), self.tag.clone()).publication();
            let range = SegmentRange { first, last, segment: segment.id.0 };
            let pack = archive.keep(publication.store.as_ref(), range, bytes).await?;
            publication.keys.publish().await?;
            archive.repair_pack_name(&pack, self.source.units.keys(), &publication.keys).await?;
            archive.publish(pack).await?;
            if last == through { break; }
            first = next(last)?;
        }
        Ok(())
    }

    /// What an owner writer runs after each acknowledged append, before its reply (R79 §3.2): the packs [`packs_due`] makes due
    /// on `seat`, whose head moved from `before` to `through`, exactly as home's writer keeps its own after each commit. An owner
    /// database is born on an empty root, never forked, so no segment of it opens with a birth frame.
    pub async fn keep_committed(&self, seat: &SeatedLog, before: Lsn, through: Lsn) -> Result<()> {
        let stand = seat.stand();
        let segment_base = stand.segment.genesis.predecessor_end().0;
        let (rolled, full) = packs_due(before.0, through.0, segment_base);
        if !rolled && !full { return Ok(()); }
        let head = seat.log.head().await.map_err(log_error)?;
        if rolled {
            for (segment, next_segment) in stand.tail.iter().zip(stand.tail.iter().skip(1).chain(std::iter::once(&stand.segment))) {
                self.keep_packs(&seat.log, &head, segment, next_segment.genesis.predecessor_end(), true, false).await?;
            }
        }
        if full {
            self.keep_packs(&seat.log, &head, &stand.segment, through, false, false).await?;
        }
        Ok(())
    }
}

async fn pack_seals(log: &DatabaseLog, segment: &SegmentRef, mut after: Lsn, target: Lsn, through: Lsn) -> Result<Vec<BatchSeal>> {
    let mut seals = Vec::new();
    while after < target {
        let max = (target.0 - after.0) as usize;
        let mut page = log.segments.seals_after(segment, after, max).await.map_err(log_error)?;
        if page.is_empty() {
            page.push(log.segments.seal_holding(segment, next(after)?).await.map_err(log_error)?);
        }
        for seal in page {
            if seal.previous_last != after || seal.last <= after || seal.last > through { return Err(invalid_evidence()); }
            after = seal.last;
            seals.push(seal);
            if after >= target { break; }
        }
    }
    Ok(seals)
}

pub(super) fn archive_range(segment: &SegmentRef, through: Lsn) -> SegmentRange {
    SegmentRange { first: segment.genesis.base, last: through, segment: segment.id.0 }
}

impl super::WriterCore {
    /// A recovered root can cover a prefix of a still-held segment. Index that prefix on takeover before serving.
    pub(super) async fn recover_archive_prefix(&mut self, opened: Lsn) -> Result<()> {
        let seat = self.db_log.seat().cloned().ok_or_else(rtdb_log::no_writer)?;
        let stand = seat.stand();
        let head = seat.log.head().await.map_err(log_error)?;
        for (segment, next_segment) in stand.tail.iter().zip(stand.tail.iter().skip(1).chain(std::iter::once(&stand.segment))) {
            let end = next_segment.genesis.predecessor_end();
            let through = opened.min(end);
            if segment.genesis.base > through || below_archive_floor(&head, end)? { continue; }
            let archive = Archive::new(self.store.as_ref(), &self.options.domain, self.options.database);
            let Some(first) = archive.first_unarchived(archive_range(segment, through)).await? else { continue; };
            let mut next = first;
            while next <= through {
                let page = seat.log.segments.read(segment, next, ARCHIVE_PAGE).await.map_err(log_error)?;
                let start = next;
                for (at, record) in page.records.into_iter().take_while(|(at, _)| *at <= through) {
                    if at != next { return Err(invalid_evidence()); }
                    let digest = rtdb_log::segment_log::commitment::frame_evidence(&record.bytes)?.0;
                    self.seat.health.ready_mut().ok_or_else(rtdb_log::no_writer)?.index_frame(at, digest);
                    next = rtdb_log::segment_log::next(at)?;
                }
                if next == start { return Err(invalid_evidence()); }
            }
        }
        Ok(())
    }
}
