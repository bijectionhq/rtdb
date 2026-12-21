use rtdb_unit_store::unit_store::UnitStore;
use logkeeper_contract::{BatchSeal, Head, Lsn, Refusal, SegmentRef, Versioned};
use rtdb_reclaim_ledger::{seal_archive::Archive, seal_archive::SegmentRange};
use rtdb_log::seal_pack::{self, malformed as invalid_evidence};
use rtdb_log::{DatabaseLog, log_error, restorable_floor::RestorableFloor, segment_log::{commitment::StoredFrame, next}};
use rtdb_log::sealed_frame::SealedFrame;
use rtdb_tx::log_entry::RecordLog;
use rtdb_fold_persisted::history::evidence::{archived_frame, segment_frame};
use rtdb_value::error::{Anomaly, Result};
use uuid::Uuid;

use super::writer::WriteView;
use rtdb_unit_store::{publication::{UploadTag, WriterEpoch as PublicationEpoch}, unit_store::LineageStore};
use rtdb_value::coord::{Cut, Version, WriterEpoch};
use std::sync::Arc;

mod home_archive;
pub use home_archive::{HOME_OWNER,
    CertifiedHomePage, HomeArchive, as_certificate_frame, certificate_log_end, home_certificate_extent,
    owner_certificate_required, single_log_page_cut, single_log_scope_owner,
};

const ARCHIVE_PAGE: usize = 128;
pub(super) const PACK_RECORDS: u64 = 256;

pub(super) enum HomeFrameLookup<'a> {
    Retained,
    Parked(&'a DatabaseLog),
    Acknowledged,
}

fn below_archive_floor(head: &Versioned<Head>, end: Lsn) -> Result<bool> {
    let floor = RestorableFloor::recorded_lsn(head).map_err(log_error)?;
    Ok(floor.is_some_and(|floor| end < floor))
}

impl WriteView<'_> {
    /// Reads a retained frame with its inclusion proof under its batch's original seal.
    /// `None` means the frame committed and its seal is pending.
    pub async fn adapter_cut_evidence(&self, position: u64) -> Result<Option<SealedFrame>> {
        let cut = Cut::new(self.database.options.database.into_bytes(), position);
        self.original_home_frame(cut, self.cut_lsn(cut.version())?, HomeFrameLookup::Retained, None).await
    }

    /// Reads an already-applied cut's frame, waiting briefly for keeper commit publication before
    /// returning `None` when the seal is still pending.
    pub async fn adapter_acknowledged_cut_evidence(&self, position: u64) -> Result<Option<SealedFrame>> {
        let cut = Cut::new(self.database.options.database.into_bytes(), position);
        self.original_home_frame(cut, self.cut_lsn(cut.version())?, HomeFrameLookup::Acknowledged, None).await
    }

    pub(super) async fn original_home_frame(
        &self, cut: Cut, at: Lsn, lookup: HomeFrameLookup<'_>, time: Option<rtdb_value::timestamp::Timestamp>,
    ) -> Result<Option<SealedFrame>> {
        let frame = self.cut_evidence(at, lookup).await?;
        if let Some(frame) = &frame {
            let facts = self.database.db_log.facts();
            let opening = frame.require_home_cut(cut, at, facts)?;
            if let Some(time) = time
                && facts.clock(&opening)? != rtdb_history::frame_facts::FrameClock::Batch(time)
            {
                return Err(invalid_evidence());
            }
        }
        Ok(frame)
    }

    /// `receipt` with the write admission its decision committed, read back from the entry at its position
    /// ([`Self::committed_admission`]): what an exact retry and `TxStatus` disclose (`spec/transaction.allium`). A
    /// receipt that already carries it is unchanged.
    pub(super) async fn disclose_admission(&self, receipt: rtdb_tx::transact::Receipt) -> Result<rtdb_tx::transact::Receipt> {
        if receipt.admission.is_some() { return Ok(receipt); }
        let admission = self.committed_admission(&receipt).await.map_err(Anomaly::with_prior_use_unknown)?;
        Ok(rtdb_tx::transact::Receipt { admission, ..receipt })
    }

    /// The write admission the entry at `receipt`'s position committed with its application events. The log is the one
    /// authority for it: the receipt row never carries a copy. `None` for a receipt whose decision committed no entry of
    /// its own, and for an entry beyond this log's retention (below its floor, trimmed, or inherited from a fork parent),
    /// whose evidence is then not retained.
    pub(super) async fn committed_admission(
        &self, receipt: &rtdb_tx::transact::Receipt,
    ) -> Result<Option<rtdb_format::event::EventAdmission>> {
        if !receipt.names_committed_entry() { return Ok(None); }
        let facts = self.database.db_log.record_facts();
        Ok(self.with_committed_entry(receipt.basis.version(), |record, sections| {
            rtdb_tx::log_entry::committed_write_admission(record, sections, receipt, facts)
        }).await?.flatten())
    }

    /// Every transaction the entry committed at `version` holds, as the log retains it: the firing gate's per-source
    /// read. `None` for an entry beyond this log's retention.
    pub(super) async fn committed_transactions(
        &self, version: Version,
    ) -> Result<Option<Vec<rtdb_tx::transact::ResolvedTransact>>> {
        let facts = self.database.db_log.record_facts();
        self.with_committed_entry(version, |record, sections| {
            rtdb_tx::log_entry::committed_transactions(record, sections, facts)
        }).await
    }

    /// Reads the entry committed at `version` from the committed replay prefix, else from the log. `None` for an entry
    /// beyond this log's retention: below its floor, trimmed, or inherited from a fork parent.
    async fn with_committed_entry<T>(
        &self, version: Version,
        read: impl FnOnce(&rtdb_format::log_record::ContinuingRecord, &rtdb_history::Entry) -> Result<T>,
    ) -> Result<Option<T>> {
        use futures::StreamExt;
        use rtdb_log::segment_log::ScanError;

        let state = self.database.state();
        let Some(at) = state.stream.lsn(version) else { return Ok(None) };
        let inherited_through = state.transactions.head().meta.birth_edge().map_or(0, |edge| edge.through.0);
        if at > state.head || at < state.log_floor || at.0 <= inherited_through {
            return Ok(None);
        }
        let log = &self.database.db_log;
        // A fenced writer can still answer from its committed replay prefix.
        // Entries below the opened root's replay boundary still need a log read.
        if let Some((record, sections)) = state.retained_entries(at, at).and_then(|mut entries| entries.next()) {
            return read(record, sections).map(Some);
        }
        let bytes = match log.records(at..=at).next().await {
            Some(Ok((read, bytes))) if read == at => bytes,
            Some(Ok(_)) | Some(Err(ScanError::Gap | ScanError::Regressed)) => return Err(Anomaly::from_code(
                crate::errors::CUT_UNSEALABLE, "The committed entry is not at its position in this log",
            ).with_context("position", at.0.into())),
            Some(Err(ScanError::Trimmed { .. })) | None => return Ok(None),
            Some(Err(ScanError::Read(error))) => return Err(rtdb_log::segment_log::segment_log_error(error)),
        };
        let entry = log.decode(at, &bytes)?;
        read(&entry.record, &entry.sections).map(Some)
    }

    /// Resolves the Home log position that the stream maps to the requested version.
    pub(super) fn cut_lsn(&self, version: Version) -> Result<Lsn> {
        let state = self.database.state();
        state.stream.own_lsn(version)
    }

    /// The evidence of the cut ending at the record `at`.
    async fn cut_evidence(&self, at: Lsn, lookup: HomeFrameLookup<'_>) -> Result<Option<SealedFrame>> {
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
        let holding = match (self.cut_segment(at).await?, &lookup) {
            (None, HomeFrameLookup::Parked(log)) => log.segment_holding(at).await.map_err(log_error)?
                .into_segment_or_loss()?
                .map(|(segment, end)| (*log, segment, end)),
            (holding, _) => holding,
        };
        let nominated = holding.filter(|(log, segment, _)| segment.genesis.db.same_database(&log.db));
        let nominated_genesis = nominated.as_ref().map(|(_, segment, _)| segment.genesis.clone());
        if let Some((log, segment, segment_end)) = nominated {
            let frame = match lookup {
                HomeFrameLookup::Acknowledged => log.acknowledged_frame(&segment, at, segment_end).await?
                    .into_option_or_loss()?,
                HomeFrameLookup::Retained | HomeFrameLookup::Parked(_) => segment_frame(log, &segment, at, segment_end).await?,
            };
            if frame.is_some() {
                return Ok(frame);
            }
        }
        // A drop can publish the pack while a read of its segment is in flight.
        if let Some(kept) = self.kept_cut(at).await? {
            if nominated_genesis.as_ref().is_some_and(|genesis| kept.witness.genesis != *genesis) {
                return Err(invalid_evidence());
            }
            return Ok(Some(kept));
        }
        if committed { return Ok(None); }
        // A retained frame whose segment is gone has an archive entry before reclamation releases the key.
        Err(Anomaly::from_code(crate::errors::CUT_UNSEALABLE, "The cut has no committed frame in this database's log")
            .with_context("position", at.0.into()))
    }

    pub(super) async fn kept_cut(&self, at: Lsn) -> Result<Option<SealedFrame>> {
        let options = &self.database.options;
        archived_frame(self.database.store.as_ref(), &options.domain, options.database, at, self.database.db_log.replication()).await
    }

    async fn cut_segment(&self, at: Lsn) -> Result<Option<(&DatabaseLog, SegmentRef, Option<Lsn>)>> {
        if at > self.database.state().head {
            return Ok(None);
        }
        let Some(seat) = self.database.db_log.seat() else { return Ok(None) };
        let stand = seat.stand();
        let segment = match stand.segment_holding(at) {
            Some((segment, end)) => Some((segment.clone(), end)),
            None => seat.log.segment_holding(at).await.map_err(log_error)?.into_segment_or_loss()?,
        };
        Ok(segment
            .filter(|(segment, _)| segment.genesis.db.same_database(&seat.log.db))
            .map(|(segment, end)| (&seat.log, segment, end)))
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
                if let Some(state) = self.database.seat.phase.prefix() {
                    return Ok(state.transactions.head().meta.succeeds_loss().is_some());
                }
                Ok(rtdb_lineage::lineage::lineage(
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
        let archive = Archive::new(self.database.store.as_ref(), &options.domain, options.database, log.verifier.replication());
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
        if opening.commitment()? != record.plain_commit || !opening.header.is_genesis() {
            return Err(invalid_evidence());
        }
        let bytes = seal_pack::encode(&segment.genesis, &seals, &[opening], log.verifier.replication())?;
        let publication = self.database.flush_read().publications_under(epoch).publication();
        let birth_range = SegmentRange { first: at, last: at, segment: segment.id.0 };
        let pack = archive.keep(publication.store.as_ref(), birth_range, bytes).await?;
        publication.keys.publish().await?;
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
                Archive::new(self.database.store.as_ref(), &options.domain, options.database, log.verifier.replication()).birth().await?.is_some()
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

    /// Captures passive full-pack archive work at a pack boundary so the writer actor can run it
    /// concurrently while later burst groups commit.
    pub(super) fn prepare_full_evidence_packs(
        &self, epoch: super::AppendAuthority, through: Lsn,
    ) -> Result<Option<FullEvidenceWork>> {
        let seat = self.database.db_log.seat().ok_or_else(rtdb_log::no_writer)?;
        let segment = seat.segment();
        if through.0.saturating_sub(segment.genesis.predecessor_end().0) < PACK_RECORDS { return Ok(None); }
        Ok(Some(FullEvidenceWork {
            feed: self.archive_feed(epoch),
            seat: seat.clone(),
            segment: segment.clone(),
            through,
            birth: self.birth_segment(&segment),
        }))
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
            Ok(DropDisposition::StillNeeded) => {
                Err(segment_log_error(rtdb_log::segment_log::log_error(Refusal::Needed { through: coverage.through })))
            }
            Ok(DropDisposition::Pending) => Err(Anomaly::from_code(crate::errors::PARK_TAIL_RETAINED,
                "The parked segment has no confirmed key retirement")),
            Err(DropCoveredError::Evidence(error)) => Err(error),
            Err(DropCoveredError::Log(error)) => Err(segment_log_error(error)),
        }
    }

    pub(super) async fn puncture_segment_records(
        &self, log: &DatabaseLog, segment: &SegmentRef, through: Lsn, coverage: &logkeeper_contract::Checkpoint,
    ) -> Result<()> {
        use rtdb_fold_persisted::durable_roots::{ColdRoot, object_at};

        if segment.genesis.base > through { return Ok(()); }
        self.require_durable_fork_birth(log, segment).await?;
        let database = self.database.options.database;
        let image = object_at(self.database.store.as_ref(), database, coverage.through, rtdb_fold_persisted::durable_roots::RootNamed::Checkpoint(&coverage.reference())).await?;
        if log.database() != database || logkeeper_contract::root_digest(&image.root) != coverage.root {
            return Err(invalid_evidence());
        }
        let ColdRoot::Root(root) = image.decode()? else { return Err(invalid_evidence()); };
        if root.root_publish.through.0 < through.0 {
            return Err(invalid_evidence());
        }
        let sealed = if coverage.genesis().id() == segment.id {
            Some(log.sealed_read_basis(segment, coverage).await.map_err(log_error)?)
        } else {
            None
        };
        let mut next = segment.genesis.base;
        let mut batch = None::<logkeeper_contract::PlainBatch>;
        while next <= through {
            let page = match &sealed {
                Some(checkpoint) => log.segments.read_sealed(segment, checkpoint, next, ARCHIVE_PAGE).await,
                None => log.segments.read(segment, next, ARCHIVE_PAGE).await,
            }.map_err(log_error)?;
            if page.records.is_empty() { return Err(invalid_evidence()); }
            for (at, record) in page.records {
                if at != next || at > through { return Err(invalid_evidence()); }
                if batch.as_ref().is_none_or(|batch| !batch.seal().holds(at)) {
                    batch = Some(match &sealed {
                        Some(checkpoint) => log.segments.plain_batch_sealed(segment, checkpoint, at).await,
                        None => log.segments.plain_batch(segment, at).await,
                    }.map_err(log_error)?);
                }
                let current_batch = batch.as_ref().expect("batch holding the record was read");
                self.database.db_log
                    .puncture_frame(at, &record, segment, current_batch).await?;
                next = rtdb_log::segment_log::next(at)?;
            }
        }
        Ok(())
    }

}

/// Prepares one covered drop and journals its exact extent before Logkeeper admits and sends the deletion.
/// A pending retry either reopens the segment under verified coverage or reconciles an existing key tombstone.
pub async fn drop_journalled_segment<Prepare>(
    store: &UnitStore, log: &DatabaseLog, segment: &SegmentRef, end: Lsn,
    coverage: &logkeeper_contract::Checkpoint, roots: &dyn logkeeper_contract::RootFetch,
    prepare: impl FnOnce() -> Prepare + Send,
) -> std::result::Result<rtdb_log::segment_log::DropDisposition, rtdb_log::segment_log::DropCoveredError>
where
    Prepare: std::future::Future<Output = Result<()>> + Send,
{
    use rtdb_log::segment_log::{DropCoveredError, DropDisposition};
    use rtdb_reclaim_ledger::{collection::CollectionRecords, collection::SegmentExtent, collection::SegmentRetirementState};

    let segment_id = Uuid::from_u128(segment.id.0);
    let records = CollectionRecords::new(store);
    let extent = SegmentExtent::fenced(&segment.genesis, end);
    match records.segment_drop(log.database(), segment_id, extent).await.map_err(DropCoveredError::Evidence)? {
        Some(SegmentRetirementState::Settled(_)) => return Ok(DropDisposition::Dropped),
        Some(SegmentRetirementState::Pending)
            if records.has_segment_drop_sender(log.database(), segment_id).await.map_err(DropCoveredError::Evidence)? =>
        {
            return records.resume_segment_drop(log, segment.id, extent, Some((coverage, roots))).await;
        }
        Some(SegmentRetirementState::Pending | SegmentRetirementState::Withdrawn) | None => {}
    }
    let retirements = records.segment_retirements(log.database()).await.map_err(DropCoveredError::Evidence)?;
    if !rtdb_reclaim_ledger::collection::predecessor_drop_admitted(&retirements, segment, &log.db, extent) {
        return Ok(DropDisposition::StillNeeded);
    }
    let admission = logkeeper_contract::admit_drop(
        log.head_reads.as_ref(), log.segments.as_ref(), segment, coverage, log.verifier.as_ref(), roots,
    ).await;
    match admission {
        Ok(()) => {}
        Err(Refusal::Needed { .. }) => return Ok(DropDisposition::StillNeeded),
        Err(error) => return Err(DropCoveredError::Log(rtdb_log::segment_log::log_error(error))),
    }
    prepare().await.map_err(DropCoveredError::Evidence)?;
    records.drop_prepared_segment(log, segment, extent, coverage).await
}

/// The store, domain, and lineage keys for the Home log's original seals.
#[derive(Clone)]
pub struct ArchiveSource {
    pub store: Arc<UnitStore>,
    pub domain: String,
    pub units: LineageStore,
}

impl ArchiveSource {
    /// Reads the original Home frame for a cut already applied by `follower`,
    /// mirroring [`WriteView::adapter_cut_evidence`] and [`WriteView::adapter_acknowledged_cut_evidence`].
    pub async fn follower_cut_evidence(
        &self,
        follower: &rtdb_tx::follower::Follower,
        position: u64,
        wait_acknowledged: bool,
    ) -> Result<Option<SealedFrame>> {
        let Some(state) = follower.committed() else {
            return Err(Anomaly::from_code(crate::errors::CUT_NOT_APPLIED, "The requested cut is not applied here"));
        };
        let db_log = follower.db_log();
        let database = db_log.database;
        let cut = Cut::new(database.into_bytes(), position);
        let at = state.stream.own_lsn(cut.version())?;
        if (at < state.log_floor || db_log.seat().is_none())
            && let Some(kept) = archived_frame(self.store.as_ref(), &self.domain, database, at, db_log.replication()).await?
        {
            kept.require_home_cut(cut, at, db_log.facts())?;
            return Ok(Some(kept));
        }
        if at > state.head {
            return Err(Anomaly::from_code(crate::errors::CUT_NOT_APPLIED, "The requested cut is not applied here"));
        }
        let inherited_through = state.transactions.head().meta.birth_edge().map_or(0, |edge| edge.through.0);
        let committed = at.0 > inherited_through;
        let mut nominated_genesis = None;
        if let Some(seat) = db_log.seat() {
            let stand = seat.stand();
            let segment = match stand.segment_holding(at) {
                Some((segment, end)) => Some((segment.clone(), end)),
                None => seat.log.segment_holding(at).await.map_err(log_error)?.into_segment_or_loss()?,
            };
            if let Some((segment, segment_end)) = segment.filter(|(segment, _)| segment.genesis.db.same_database(&seat.log.db)) {
                nominated_genesis = Some(segment.genesis.clone());
                let frame = if wait_acknowledged {
                    seat.log.acknowledged_frame(&segment, at, segment_end).await?
                        .into_option_or_loss()?
                } else {
                    segment_frame(&seat.log, &segment, at, segment_end).await?
                };
                if let Some(frame) = frame {
                    frame.require_home_cut(cut, at, db_log.facts())?;
                    return Ok(Some(frame));
                }
            }
        }
        if let Some(kept) = archived_frame(self.store.as_ref(), &self.domain, database, at, db_log.replication()).await? {
            if nominated_genesis.as_ref().is_some_and(|genesis| kept.witness.genesis != *genesis) {
                return Err(invalid_evidence());
            }
            kept.require_home_cut(cut, at, db_log.facts())?;
            return Ok(Some(kept));
        }
        if committed {
            return Ok(None);
        }
        Err(Anomaly::from_code(crate::errors::CUT_UNSEALABLE, "The cut has no committed frame in this database's log")
            .with_context("position", at.0.into()))
    }

    /// Reads the original Home frame from its live segment or retained seal pack.
    async fn frame(&self, log: &DatabaseLog, at: Lsn) -> Result<Option<SealedFrame>> {
        let mut nominated_genesis = None;
        if let Some((segment, segment_end)) = log.segment_holding(at).await.map_err(log_error)?.into_segment_or_loss()?
            && segment.genesis.db.same_database(&log.db)
        {
            match log.retained_frame(&segment, at, segment_end).await? {
                rtdb_log::HistoryRead::Held(frame) => return Ok(Some(frame)),
                rtdb_log::HistoryRead::Released(_) => {
                    nominated_genesis = Some(segment.genesis);
                }
                rtdb_log::HistoryRead::Uncommitted => {
                    if segment_end.is_some() {
                        nominated_genesis = Some(segment.genesis);
                    }
                }
                rtdb_log::HistoryRead::Lost(loss) => return Err(loss.into_anomaly()),
            }
        }
        let kept = archived_frame(self.store.as_ref(), &self.domain, log.database(), at, log.verifier.replication()).await?;
        if let Some(kept) = &kept
            && nominated_genesis.as_ref().is_some_and(|genesis| kept.witness.genesis != *genesis)
        {
            return Err(invalid_evidence());
        }
        Ok(kept)
    }

    /// The feed of `database`'s archive, its packs sealed under publications tagged with the writer epoch `epoch`, as a writer's
    /// own publications are.
    fn feed(&self, database: Uuid, epoch: WriterEpoch) -> ArchiveFeed {
        ArchiveFeed {
            tag: UploadTag::writer(Arc::clone(&self.store), database, PublicationEpoch::new(epoch.0)),
            source: self.clone(),
            database,
        }
    }
}

/// Passive seal-pack archiving work for one active segment at a pack boundary.
/// Owns only immutable handles and runs to completion on whichever task polls it.
pub(super) struct FullEvidenceWork {
    feed: ArchiveFeed,
    seat: rtdb_log::segment_log::SeatedLog,
    segment: SegmentRef,
    through: Lsn,
    birth: bool,
}

impl FullEvidenceWork {
    pub(super) fn through(&self) -> Lsn { self.through }

    pub(super) async fn run(self) -> Result<()> {
        let head = self.seat.log.head().await.map_err(log_error)?;
        self.feed.keep_packs(&self.seat.log, &head, &self.segment, self.through, false, self.birth).await
    }
}

/// One database's seal archive feed under one writer epoch (R79 §3.2): what keeps the packs of the segments that writer
/// appended to.
#[derive(Clone)]
struct ArchiveFeed {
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
    /// Keeps the packs of `segment` through `through` that the archive does not hold: every one where the segment is `closed`
    /// (a roll fenced it), else only full ones. `birth` says the segment's first record is the database's birth frame.
    async fn keep_packs(
        &self, log: &DatabaseLog, head: &Versioned<Head>, segment: &SegmentRef, through: Lsn, closed: bool, birth: bool,
    ) -> Result<()> {
        if through < segment.genesis.base { return Ok(()); }
        if below_archive_floor(head, through)? { return Ok(()); }
        let archive = Archive::new(self.source.store.as_ref(), &self.source.domain, self.database, log.verifier.replication());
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
            if born != openings.first().is_some_and(|frame| frame.header.is_genesis()) { return Err(invalid_evidence()); }
            let bytes = seal_pack::encode(&segment.genesis, &seals, &openings, log.verifier.replication())?;
            let publication = super::flush::Publications::sealed(self.source.units.clone(), self.tag.clone()).publication();
            let range = SegmentRange { first, last, segment: segment.id.0 };
            let pack = archive.keep(publication.store.as_ref(), range, bytes).await?;
            publication.keys.publish().await?;
            archive.publish(pack).await?;
            if last == through { break; }
            first = next(last)?;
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
            let archive = Archive::new(self.store.as_ref(), &self.options.domain, self.options.database, seat.log.verifier.replication());
            let Some(first) = archive.first_unarchived(archive_range(segment, through)).await? else { continue; };
            let mut next = first;
            while next <= through {
                let page = seat.log.segments.read(segment, next, ARCHIVE_PAGE).await.map_err(log_error)?;
                let start = next;
                for (at, record) in page.records.into_iter().take_while(|(at, _)| *at <= through) {
                    if at != next { return Err(invalid_evidence()); }
                    let digest = rtdb_log::segment_log::commitment::frame_digest(&record.bytes)?;
                    self.seat.phase.ready_mut().ok_or_else(rtdb_log::no_writer)?.index_frame(at, digest)?;
                    next = rtdb_log::segment_log::next(at)?;
                }
                if next == start { return Err(invalid_evidence()); }
            }
        }
        Ok(())
    }
}
