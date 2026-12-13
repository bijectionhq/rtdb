//! Stage 2's shard databases on Logkeeper (SHARD-v1 §9 "Moving a shard to stage 2", split step 1, §8 merge step 4):
//! [`LogShardDatabases`] is the [`ShardDatabases`] a database that opted into stage 2 runs, through Logkeeper's existing
//! API.
//!
//! - **Create:** the initial pool is bound before the shard database is born `Cold` on
//!   the empty root (`RootBasis::Empty`, `DatabaseLog::create`), never a fork, so no fork depth is spent. Its birth
//!   root object is written first, as a node writes a database's before `Log::create`: a takeover walks down to it.
//!   Its first writer is seated by a `Hot` seal.
//! - **Take over:** a `Hot` seal in the current pool or a live move into the receiving pool fences the earlier seat.
//!   An append in flight
//!   through an earlier seat lands before the new segment's base, or never, so what the new seat reads back is final.
//!   The new seat reads the fenced segments below it ([`Won::failover`]).
//! - **Dispose:** `Ending::Terminal` with an empty memo, a drop (TERM-v1), at the end the head reports.
//! - **Read:** a follower's read-only seat on the head's segment, which appends nothing.
//! - **Trim** (§8 "Trim, stage 2"): the shard's root, once home's root of roots lists it, is written as a root object of
//!   the shard's database on the checkpoint its writer's seat takes at the root's `through`, and every fenced segment
//!   that checkpoint covers is dropped (`SegmentLog::drop_covered`) through the drop-intent journal, as a database drops
//!   the segments below its root.
//!
//! Every frame is sealed under home's record protection: a keyring unit is named by the database, the stream, the
//! version and the ordinal (§3 step 4, §11 F3), and the database is the logical one, home's. A shard's frame therefore
//! opens wherever it lies, in its own log or copied into another's `Adopted`.

use crate::HeadPlacement as _;
use rtdb_unit_store::{reclaim_ledger::{CollectionRecords, segment_collection_frontier}, seal_archive::Archive, unit_store::UnitStore};
use std::{collections::BTreeMap, sync::{Arc, Mutex}};

use logkeeper_contract::{
    EndCause, FetchedRoot, Head, HeadVersion, Lsn, Next, Refusal, RootBasis, RootFetch, Sealed, Versioned,
    WriteError, root_digest,
};
use rtdb_fold_persisted::catalog::publish::RootPublish;
use rtdb_fold_persisted::catalog::ShardRoot;
use rtdb_fold_persisted::durable_roots::{
    ColdImage, ColdRoot, RootRef, birth_object, publication, put_birth_root, recovery::{Won, walk},
    retained::RegisteredRetainedRoot,
};
use rtdb_format::log_record::shard::ShardId;
use rtdb_log::{DatabaseLog, lost_end::LostEnd, seat::Seat, WitnessedTime, log_anomaly, write_anomaly};
use rtdb_log::segment_log::{DropCoveredError, FreshHead, SeatedLog, SegmentLog, commitment::RecordProtection, log_error, segment_log_error};
use rtdb_store::register::Db;
use rtdb_value::{error::{Anomaly, Result}, timestamp::Timestamp, coord::{Version, WriterEpoch}};
use rtdb_shard_proof::certificate_in_stream;
use rtdb_writer::OwnerPoolResolver;
use uuid::Uuid;

use crate::owner::home::log::{HomeLog, SegmentHomeLog};
use super::own_log::{OwnStorage, ShardDatabases};

/// Where `core`'s database family keeps its seal archives: its store, storage domain and units (R79 §3.2). Its owner databases'
/// archives lie beside home's, sealed under the family's units as home's packs are.
fn archive_source(core: &rtdb_writer::WriterCore) -> rtdb_writer::cut_evidence::ArchiveSource {
    let options = core.options();
    rtdb_writer::cut_evidence::ArchiveSource {
        store: Arc::clone(core.unit_store()), domain: options.domain.clone(), units: options.units.clone(),
    }
}

/// The first owner LSN that can still have a retained segment or an archived opening.
async fn owner_collected_before(source: &rtdb_writer::cut_evidence::ArchiveSource, log: &DatabaseLog) -> Result<Lsn> {
    let now = rtdb_log::KeeperTime::new(log).witness().await?;
    let records = CollectionRecords::new(source.store.as_ref());
    let retirements = records.segment_retirements(log.database()).await?
        .into_iter().map(|(_, record)| record).collect();
    let settled = segment_collection_frontier(Lsn(0), now, retirements);
    let archive = Archive::new(source.store.as_ref(), &source.domain, log.database());
    let (_, packs) = archive.certified_ranges().await?;
    Ok(packs.first().map_or(settled, |&(first, _)| settled.min(first)))
}

/// How many times a disposal reads the head again after it moved or reported another end.
const DISPOSE_ATTEMPTS: usize = 4;

/// The certificate archive search bounds.
/// Home supplies its logical receipt, and an owner's log supplies its independently settled physical prefix.
#[derive(Clone, Copy)]
struct CertificateFloor {
    first_lsn: Lsn,
    first_version: Version,
}

impl CertificateFloor {
    fn for_home(collected_before: Version) -> Self {
        Self { first_lsn: Lsn(1), first_version: collected_before }
    }

    fn for_owner(collected_before: Lsn) -> Self {
        Self { first_lsn: collected_before.max(Lsn(1)), first_version: Version(0) }
    }
}

/// The shards' own databases on Logkeeper, above their recorded pool addresses.
pub struct LogShardDatabases {
    /// Home's database log, which may be foreign to the node serving an owner.
    home: DatabaseLog,
    /// Where each owner database was bound before birth, or was left by a move of home.
    owners: Arc<dyn OwnerPoolResolver>,
    /// Where each shard database's birth root object goes, and where a takeover's walk finds it.
    store: Arc<UnitStore>,
    /// Home's record protection, which every shard database's frames are sealed under.
    protection: Arc<dyn RecordProtection>,
    /// The runtime clock a seat's segment lifetime is measured on.
    runtime_now: Arc<dyn Fn() -> std::time::Instant + Send + Sync>,
    /// Where the row deadlines a shard database's frames edit settle (SHARD-v2 R12).
    deadlines: Option<crate::DeadlineSink>,
    census_fence_reader: Option<Arc<dyn rtdb_writer::CensusFenceReader>>,
    /// The database's unpublished-bytes bound U, which each shard database's Logkeeper quota backstops (SHARD-v2 R59).
    unpublished: u64,
    erase_ledger_bytes: u64,
    hold_lease: std::time::Duration,
    hold_marks: Option<rtdb_fold_persisted::ledger::erase_ledger::MaskingMarks>,
    /// The member's strict ancestors from its birth record, whose fence instances gate its streams (§2.10-H.19 G2).
    hold_ancestors: Vec<Uuid>,
    hold_fold: Option<(Arc<rtdb_unit_store::cache::BufferPool>, Arc<rtdb_budget::memory::MemoryBudget>)>,
    /// The newest writer's seat on each shard database, which a trim drops that database's segments through.
    seats: Mutex<BTreeMap<Uuid, SegmentLog>>,
    /// Where the shard databases' seal archives lie (R79 §3.2): every owner seat feeds its own database's.
    archive: rtdb_writer::cut_evidence::ArchiveSource,
    /// Whether each seat is an owner's that registers its segments with home before appending there (R79 §3.2, CR9). A lost
    /// home's successor seats its owners transiently, with no home to register with ([`Self::over_reader`]): D′ is born
    /// never placed (R79 §6), and the owners it composes are retired, so their frames are never a placed reply's evidence.
    registering: bool,
}

impl LogShardDatabases {
    pub(crate) async fn archived_home_certificate_frame(
        &self, end: Lsn, from: rtdb_value::coord::Version, through: rtdb_value::coord::Version, judge: Option<[u8; 32]>,
    ) -> Result<Option<rtdb_history::certificate::SealedFrame>> {
        use rtdb_history::frame_header::FrameStream;
        let read = |at| async move {
            if let Some(frame) = self.archive.archived_frame(self.home.database(), at).await? {
                return Ok(Some(frame));
            }
            self.archive.frame(&self.home, at).await
        };
        let mut frame = certificate_in_stream(Lsn(1), end, from, through, |stream| stream == FrameStream::Home, judge, read).await?;
        if frame.is_none() && judge.is_some() {
            frame = certificate_in_stream(Lsn(1), end, from, through, |stream| stream == FrameStream::Control, judge, read).await?;
        }
        frame.map(|frame| {
            let seal = frame.witness.seal.ok_or_else(|| Anomaly::from_code(crate::errors::CERTIFICATE_REQUIRED,
                "The archived home frame has no Exact seal"))?;
            Ok(rtdb_history::certificate::SealedFrame {
                seal, genesis: frame.witness.genesis, opening: frame.frame.opening, path: frame.frame.path,
            })
        }).transpose()
    }

    /// [`OwnStorage::Gone`] where `database`'s disposal settled, else it certifies nothing yet.
    async fn gone_if_settled(&self, log: &DatabaseLog, database: Uuid) -> Result<OwnStorage> {
        if self.disposal_settled(log, database).await? {
            Ok(OwnStorage::Gone)
        } else {
            Err(Anomaly::from_code(rtdb_log::errors::LOG_UNAVAILABLE,
                "The shard's database ended or is unreadable and its disposal has not settled"))
        }
    }

    /// Whether RTDB's own durable records say `database`'s disposal finished: no disposal tombstone (the collection pass
    /// removes it last), no root object, no final retirement, and every admitted segment drop settled in both regions with
    /// the key leases it issued past their witnessed deadline (the records `resume_segment_drops` completes).
    pub(in crate::multi) async fn disposal_settled(&self, log: &DatabaseLog, database: Uuid) -> Result<bool> {
        let records = CollectionRecords::new(self.store.as_ref());
        let Some(settled) = records.disposal_settled(database).await? else { return Ok(false) };
        let now = rtdb_log::KeeperTime::new(log).witness().await?;
        Ok(settled.lease_deadline.judge(now) == rtdb_log::Verdict::Past)
    }

    /// `owners` resolves the pool each shard database lies in: the database's hosted resolver
    /// (`WriterCore::owner_pool_resolver`, `DatabaseOpener::owner_pool_resolver`), or home's own pool for a standalone database.
    /// `archive` is where every owner seat's database keeps its seal archive (R79 §3.2).
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        home: DatabaseLog, owners: Arc<dyn OwnerPoolResolver>, store: Arc<UnitStore>, protection: Arc<dyn RecordProtection>,
        runtime_now: Arc<dyn Fn() -> std::time::Instant + Send + Sync>, unpublished: u64,
        archive: rtdb_writer::cut_evidence::ArchiveSource, erase_ledger_bytes: u64,
    ) -> Self {
        Self {
            home, owners, store, protection, runtime_now, deadlines: None, unpublished, seats: Mutex::new(BTreeMap::new()), registering: true,
            archive, erase_ledger_bytes, hold_lease: rtdb_unit_store::crypt::lineage::hold_fence::HOLD_LEASE,
            hold_marks: None, hold_ancestors: Vec::new(), hold_fold: None, census_fence_reader: None,
        }
    }

    pub(crate) fn with_hold_lease(
        self, hold_lease: std::time::Duration, hold_marks: Option<rtdb_fold_persisted::ledger::erase_ledger::MaskingMarks>,
        hold_ancestors: Vec<Uuid>,
    ) -> Self {
        Self { hold_lease, hold_marks, hold_ancestors, ..self }
    }

    pub(crate) fn with_hold_fold(
        self, buffers: Arc<rtdb_unit_store::cache::BufferPool>, memory: Arc<rtdb_budget::memory::MemoryBudget>,
    ) -> Self {
        Self { hold_fold: Some((buffers, memory)), ..self }
    }

    pub(crate) fn hold_fold(&self) -> Result<&(Arc<rtdb_unit_store::cache::BufferPool>, Arc<rtdb_budget::memory::MemoryBudget>)> {
        self.hold_fold.as_ref().ok_or_else(|| Anomaly::from_code(crate::CERTIFICATE_REQUIRED,
            "The family hold reader lacks its owner fold"))
    }

    pub(crate) async fn hold_root_at(
        &self, home: &rtdb_fold_persisted::head::HeadState, database: Uuid, at: Version,
    ) -> Result<(rtdb_fold_persisted::head::HeadState, Lsn, Version)> {
        let missing = || Anomaly::from_code(crate::CERTIFICATE_REQUIRED,
            "A certified owner has no registered root at or below the hold cut")
            .with_context("cut", at.0.into()).with_context("owner-database", database.to_string().into());
        let store = self.store.as_ref();
        let register = CollectionRecords::new(store).read_root_register(database).await?.ok_or_else(missing)?;
        let mut published: Vec<_> = register.root_published().collect();
        published.sort_unstable_by(|a, b| b.cmp(a));
        for (through, digest) in published {
            let registered = RegisteredRetainedRoot::require(store, database, Lsn(through), digest).await?;
            let (checkpoint, frontier) = self.owner_checkpoint(registered).await?;
            if frontier > at {
                continue;
            }
            let catalog = registered.open_catalog(home.catalog()).await?;
            if catalog.frontier() != frontier {
                return Err(Anomaly::from_code(rtdb_fold_persisted::errors::ROOT_MISMATCH,
                    "The registered owner's catalog and checkpoint have different frontiers"));
            }
            let head = home.clone().with_catalog(Arc::new(catalog)).flushed_image(&crate::PlacedHead)?.ok_or_else(missing)?;
            return Ok((head, checkpoint.through, frontier));
        }
        Err(missing())
    }

    /// These databases, each settling the row deadlines its frames edit into `deadlines` (SHARD-v2 R12).
    pub fn with_deadlines(self, deadlines: Option<crate::DeadlineSink>) -> Self { Self { deadlines, ..self } }

    pub(crate) fn with_census_fence_reader(self, census_fence_reader: Option<Arc<dyn rtdb_writer::CensusFenceReader>>) -> Self {
        Self { census_fence_reader, ..self }
    }

    /// The shards' own databases of `home`, a lost home of a database of shards, over `core`, a reader of it that holds no seat
    /// (SHARD-v2 R60 §2 H2): the successor's transient seats take each surviving owner's database over through them. Every frame is
    /// sealed under the lost database's record protection, which the reader's log carries; no row deadline is settled from them,
    /// since the owners they seat are retired with the lost database (H5).
    pub fn over_reader(core: &rtdb_writer::WriterCore, home: DatabaseLog) -> Result<Self> {
        let protection = core.stream_protection(&crate::write::agreement::PlacedAgreement);
        let monotonic = core.monotonic();
        let owners = core.owner_pool_resolver().cloned().unwrap_or_else(|| Arc::new(home.pool()));
        Ok(Self {
            registering: false,
            ..Self::new(
                home, owners, Arc::clone(core.unit_store()), protection, Arc::new(move || monotonic.now().into_std()),
                core.options().limits.unpublished_bytes, archive_source(core), core.options().erase_ledger_bytes,
            )
        })
    }

    /// A read-only seat on `home`'s own log, the lost database's, which reads its frames above its newest root object back
    /// (SHARD-v2 R60 §2 H3): the placement records past its durable checkpoint, and the decisions it coordinated there.
    pub async fn home_reader(&self) -> Result<Arc<dyn HomeLog>> {
        self.reader_of(self.home.database(), self.home.clone()).await
    }

    /// Reads both home streams in physical prefix order for loss certification.
    pub(crate) async fn retained_home(&self) -> Result<(Lsn, Vec<(Lsn, crate::LoggedFrame)>)> {
        let (log, _) = self.reading_logs(self.home.database(), self.home.clone()).await?;
        let end = log.head().await.map_err(segment_log_error)?;
        let (_, retained) = log.read_retained(end, |at, bytes| crate::write::records::decode_placed(&log, at, bytes)).await?;
        let frames = retained.into_iter().map(|frame| (frame.at, crate::LoggedFrame {
            coordinates: frame.entry.coordinates, record: frame.entry.record, sections: frame.entry.sections,
            placement: Default::default(), expiries: Default::default(), guarded: Default::default(), hold_mask: None, time: None,
        })).collect();
        Ok((end, frames))
    }

    /// Home's retained frames above `after`, in physical order: what a legal-hold capture folds onto the head it settled at
    /// `after` to read home's newest Marks and placement (§2.10-H.13.2). A trim past `after` leaves the prefix unprovable.
    pub(in crate::multi) async fn retained_home_after(&self, after: Lsn) -> Result<Vec<(Lsn, crate::LoggedFrame)>> {
        let (log, _) = self.reading_logs(self.home.database(), self.home.clone()).await?;
        let end = log.head().await.map_err(segment_log_error)?;
        let (floor, retained) = log.read_retained(end, |at, bytes| crate::write::records::decode_placed(&log, at, bytes)).await?;
        if end < after || floor.0 > after.0.saturating_add(1) {
            return Err(Anomaly::from_code(crate::CERTIFICATE_REQUIRED, "Home's log above the hold's settled cut is not retained")
                .with_context("after", after.0.into()));
        }
        Ok(retained.into_iter().filter(|frame| frame.at > after).map(|frame| (frame.at, crate::LoggedFrame {
            coordinates: frame.entry.coordinates, record: frame.entry.record, sections: frame.entry.sections,
            placement: Default::default(), expiries: Default::default(), guarded: Default::default(), hold_mask: None, time: None,
        })).collect())
    }

    /// Reads the exact physical suffix above a certified POINT root, including a retained terminal stream.
    /// A concurrent trim can change the scan's starting position, in which case the old root cannot establish absence.
    pub(in crate::multi) async fn family_point_suffix(
        &self, log: DatabaseLog, owner: ShardId, after: Lsn,
    ) -> Result<Vec<crate::CommittedFrame>> {
        let observed = log.head().await.map_err(log_anomaly)?;
        rtdb_log::checked_head(&log, &observed.value)?;
        let end = match &observed.value {
            Head::End { end, .. } => *end,
            Head::Hot { .. } | Head::Cold(..) => rtdb_log::FreshProbe::new(log.clone()).cut().await?.position(),
        };
        let missing = || Anomaly::from_code(crate::CERTIFICATE_REQUIRED,
            "The point root's physical suffix is unavailable")
            .with_context("shard", owner.0.into()).with_context("root", after.0.into());
        if end == after {
            return Ok(Vec::new());
        }
        if end < after {
            return Err(missing());
        }
        let segment = log.segment_holding_from(&observed.value, end).await.map_err(log_anomaly)?
            .ok_or_else(missing)?;
        let (_, tail) = rtdb_fold_persisted::durable_roots::recovery::walk_through(
            &log, self.store.as_ref(), &segment, Some(end),
        ).await?;
        let now = Arc::clone(&self.runtime_now);
        let database = log.database();
        let seat = SeatedLog {
            log, writer: Arc::new(Seat::reading(segment, tail, move || now())),
            epoch: WriterEpoch(observed.version.0), witnessed: self.witnessed(),
        };
        let (log, _) = self.segment_home_log(database, seat, end, false)?;
        let (floor, records) = log.read_retained(end, |lsn, bytes| crate::write::records::decode_placed(&log, lsn, bytes)).await?;
        if floor.0 > after.0.saturating_add(1) {
            return Err(missing());
        }
        records.into_iter().filter(|frame| {
            frame.at > after && crate::multi::topology::stream_shard(frame.entry.coordinates.stream) == Some(owner)
        }).map(|frame| {
            let version = frame.entry.coordinates.version(frame.at)?;
            Ok(crate::CommittedFrame {
                version, lsn: frame.at, record: frame.entry.record, sections: frame.entry.sections,
            })
        }).collect()
    }

    async fn owner_checkpoint(&self, registered: RegisteredRetainedRoot) -> Result<(logkeeper_contract::Checkpoint, Version)> {
        let (image, root) = registered.image(self.store.as_ref()).await?;
        let RootBasis::Checkpoint(checkpoint) = image.basis else {
            return Err(crate::multi::registered_roots::retired());
        };
        if Uuid::from_u128(checkpoint.db.db.0) != registered.database()
            || !checkpoint.names(&image.root) || checkpoint.last_masking != root.last_masking
        {
            return Err(Anomaly::from_code(rtdb_fold_persisted::errors::ROOT_MISMATCH,
                "The registered owner's checkpoint names another database or root image"));
        }
        Ok((*checkpoint, root.root_publish.frontier))
    }

    /// The fixed empty birth can establish a zero floor before the owner has ever trimmed.
    async fn require_empty_owner(&self, log: &DatabaseLog, head: &Versioned<Head>) -> Result<()> {
        let birth = birth_object(self.store.as_ref(), log.database()).await?;
        if owner_collected_before(&self.archive, log).await? > Lsn(1)
            || !birth.is_some_and(|image| matches!(image.basis, RootBasis::Empty))
            || log.segment_holding_from(&head.value, Lsn(1)).await.map_err(log_anomaly)?.is_none()
        {
            return Err(crate::multi::registered_roots::retired());
        }
        Ok(())
    }

    /// A read-only seat on the segment `log`'s head names, `database`'s, above the fenced segments down to its newest root object:
    /// it reads the stream back and appends nothing (`Seat::reading`).
    async fn reader_of(&self, database: Uuid, log: DatabaseLog) -> Result<Arc<dyn HomeLog>> {
        Ok(self.reading_logs(database, log).await?.1)
    }

    pub(in crate::multi) async fn reading_logs(&self, database: Uuid, log: DatabaseLog) -> Result<(SegmentLog, Arc<dyn HomeLog>)> {
        let current = log.head().await.map_err(log_anomaly)?;
        let segment = match &current.value {
            Head::Hot { .. } => current.value.segment().ok_or_else(rtdb_log::no_writer)?,
            Head::End { .. } => return Err(ended()),
            Head::Cold(..) => return Err(Anomaly::from_code(rtdb_log::errors::LOG_UNAVAILABLE,
                "The shard's database has no writer's segment to read")),
        };
        let (_, tail) = walk(&log, self.store.as_ref(), &segment).await?;
        let head = Lsn(segment.genesis.base.0.saturating_sub(1));
        let now = Arc::clone(&self.runtime_now);
        let seat = SeatedLog {
            log, writer: Arc::new(Seat::reading(segment, tail, move || now())), epoch: WriterEpoch(current.version.0),
            witnessed: self.witnessed(),
        };
        self.segment_home_log(database, seat, head, false)
    }

    /// Opens a selected committed prefix without requiring a live seat on its terminal segment.
    pub(in crate::multi) async fn cutover_prefix(
        &self, log: DatabaseLog, end: Lsn,
    ) -> Result<SegmentLog> {
        let observed = log.head().await.map_err(log_anomaly)?;
        rtdb_log::checked_head(&log, &observed.value)?;
        let segment = log.segment_holding_from(&observed.value, end).await.map_err(log_anomaly)?
            .ok_or_else(|| Anomaly::from_code(rtdb_log::errors::LOG_UNAVAILABLE,
                "The Xact cutover cannot open the selected retained prefix"))?;
        let (_, tail) = rtdb_fold_persisted::durable_roots::recovery::walk_through(
            &log, self.store.as_ref(), &segment, Some(end),
        ).await?;
        let now = Arc::clone(&self.runtime_now);
        let database = log.database();
        let seat = SeatedLog {
            log, writer: Arc::new(Seat::reading(segment, tail, move || now())),
            epoch: WriterEpoch(observed.version.0), witnessed: self.witnessed(),
        };
        Ok(SegmentLog::new(database).with_record_facts(&rtdb_shard_proof::PlacedRecordFacts).with_record_protection(Arc::clone(&self.protection)).seated(seat))
    }

    pub(in crate::multi) async fn owner_cutover_end(&self, log: &DatabaseLog) -> Result<Lsn> {
        let observed = log.head().await.map_err(log_anomaly)?;
        rtdb_log::checked_head(log, &observed.value)?;
        match &observed.value {
            Head::End { end, .. } => Ok(*end),
            Head::Cold(..) => Ok(observed.value.recorded()),
            Head::Hot { .. } => Ok(rtdb_log::FreshProbe::new(log.clone()).cut().await?.position()),
        }
    }

    /// The active physical address from the database's head register.
    pub async fn log_of(&self, database: Uuid) -> Result<DatabaseLog> {
        self.owner_head(database).await.map(|(log, _)| log)
    }

    /// The current head's pool and its installed version when it is Hot.
    pub async fn owner_feed_location(&self, database: Uuid) -> Result<(logkeeper_contract::PoolId, Option<u64>)> {
        let (log, head) = if database == self.home.database() {
            let log = self.home.clone();
            let head = log.head().await.map_err(log_anomaly)?;
            (log, Some(head))
        } else {
            self.owner_head(database).await?
        };
        let Some(head) = head else { return Ok((log.db.pool, None)) };
        rtdb_log::checked_head(&log, &head.value)?;
        let installed = matches!(head.value, Head::Hot { .. }).then_some(head.version.0);
        Ok((head.pool, installed))
    }

    async fn certificate_extent(&self, database: Uuid) -> Result<(DatabaseLog, CertificateFloor, Lsn)> {
        let log = if database == self.home.database() { self.home.clone() } else { self.log_of(database).await? };
        let observed = log.head().await.map_err(log_anomaly)?;
        let end = match &observed.value {
            Head::End { end, .. } => {
                rtdb_log::checked_head(&log, &observed.value)?;
                *end
            }
            Head::Hot { .. } | Head::Cold(..) => rtdb_log::FreshProbe::new(log.clone()).cut().await?.position(),
        };
        let floor = if database == self.home.database() {
            let retained = rtdb_log::restorable_floor::RetainedHistory::from_head(&observed).map_err(log_anomaly)?;
            CertificateFloor::for_home(Version(retained.collected_before))
        } else {
            CertificateFloor::for_owner(owner_collected_before(&self.archive, &log).await?)
        };
        Ok((log, floor, end))
    }

    pub(crate) async fn idle_time_checkpoint(&self, database: Uuid) -> Result<Option<Lsn>> {
        Ok(rtdb_fold_persisted::durable_roots::newest_checkpoint(self.store.as_ref(), database).await?
            .map(|checkpoint| checkpoint.through))
    }

    pub(crate) async fn latest_owner_certificate_frame(
        &self, database: Uuid, shard: rtdb_format::log_record::shard::ShardId, through: rtdb_value::coord::Version,
        timed_after: Option<Version>, undone: &[rtdb_history::mark_fold::UndoneLeaf], idle_through: Option<Lsn>,
    ) -> Result<Option<rtdb_history::certificate::SealedFrame>> {
        let (log, floor, end) = self.certificate_extent(database).await?;
        for at in (floor.first_lsn.0..=end.0).rev() {
            let Some(frame) = self.archive.frame(&log, Lsn(at)).await? else { continue };
            let Some(opened) = rtdb_shard_proof::admit_retained_frame(&frame)? else { continue };
            if crate::multi::topology::stream_shard(opened.stream()) != Some(shard)
                || opened.mark_digest().is_some()
            {
                continue;
            }
            let version = opened.version();
            if version < floor.first_version { break; }
            if version > through { continue; }
            if let Some(after) = timed_after {
                if version <= after { break; }
                let idle = idle_through.is_some_and(|checkpoint| Lsn(at) <= checkpoint)
                    && frame.frame.opening.header.idle_witness().is_some();
                if (opened.time().is_none() && !idle) || undone.iter().any(|interval| interval.holds(version.0)) { continue; }
            }
            return as_certificate_frame(frame).map(Some);
        }
        Ok(None)
    }

    /// Reads the single head through the owner's registered domain, then uses its recorded pool.
    async fn owner_head(&self, database: Uuid) -> Result<(DatabaseLog, Option<Versioned<Head>>)> {
        let mut log = self.owners.owner_pool(Db(self.home.database()), database).await?.database(database);
        let head = match log.head().await {
            Ok(head) => head,
            Err(Refusal::NotFound) => return Ok((log, None)),
            Err(error) => return Err(log_anomaly(error)),
        };
        log.db.pool = head.pool.clone();
        Ok((log, Some(head)))
    }

    /// The capacity estimator the seat on `database` feeds: the node's, shared with home's and every other shard's seat.
    pub fn append_capacity_of(&self, database: Uuid) -> Option<Arc<rtdb_log::append_capacity::AppendCapacity>> {
        let seats = self.seats.lock().unwrap_or_else(|error| error.into_inner());
        seats.get(&database)?.seat()?.writer.append_capacity().cloned()
    }

    /// `database`'s log over `seat`, as home's log appends: each frame sealed under home's protection at the
    /// coordinates the port places it at, the next append starting after `head`.
    /// `writes` says the seat is an owner writer's, whose appends feed its database's seal archive (R79 §3.2): a reader's seat
    /// appends nothing, and a lost home's transient seats retire with it.
    fn segment_home_log(&self, database: Uuid, seat: SeatedLog, head: Lsn, writes: bool) -> Result<(SegmentLog, Arc<dyn HomeLog>)> {
        let epoch = seat.epoch;
        let db_log = SegmentLog::new(database).with_record_facts(&rtdb_shard_proof::PlacedRecordFacts).with_record_protection(Arc::clone(&self.protection)).seated(seat);
        let mut segment = SegmentHomeLog::new(db_log.clone(), Arc::clone(&self.store), epoch, head)?;
        if writes && self.registering {
            let hold_gate = rtdb_writer::erasure::descendant_hold_gate(
                Arc::clone(&self.store), self.archive.domain.clone(), self.hold_marks.clone(), self.erase_ledger_bytes,
                Uuid::from_bytes(self.archive.units.lineage().0), self.home.database(), self.hold_ancestors.clone(), database,
                epoch.0, head, self.hold_lease,
            );
            segment = segment.with_hold_gate(hold_gate)
                .with_archive(self.archive.feed(database, epoch))
                .with_census_fence_reader(&self.home, self.census_fence_reader.clone());
        }
        if let Some(deadlines) = &self.deadlines {
            segment = segment.with_deadlines(deadlines.clone());
        }
        let log: Arc<dyn HomeLog> = Arc::new(segment);
        Ok((db_log, log))
    }

    fn witnessed(&self) -> Arc<WitnessedTime> {
        Arc::new(WitnessedTime::new())
    }

    /// Seats the writer `won` holds: its epoch is the head version its own seal installed, and its first append lands at
    /// its segment's base, right after every record of the segments it fenced.
    /// A shard database's Logkeeper quota is the cell's, as home's is: it backstops the database's U (SHARD-v2 R59), or the
    /// seat is refused.
    fn seated(&self, database: Uuid, won: Won) -> Result<Arc<dyn HomeLog>> {
        rtdb_log::backstop(won.log.limits.quota_bytes, self.unpublished)?;
        let Won { log, writer, version, tail, .. } = won;
        let head = Lsn(writer.segment().genesis.base.0.saturating_sub(1));
        let now = Arc::clone(&self.runtime_now);
        // The shard's appends feed the node's one capacity estimator, as home's seat does (the pool's pipeline depth).
        let append_capacity = log.append_capacity().cloned();
        let writer = Seat::new(writer, tail, move || now()).with_append_capacity(append_capacity);
        // R79 §3.2 (S2, CR9): Home must acknowledge each segment on an owner writer before appends through it.
        let writer = if self.registering { writer.with_segment_registration() } else { writer };
        let seat = SeatedLog {
            // The shard's physical appends are demand on the logical database placement ranks (SHARD-v2 R46).
            writer: Arc::new(writer.attributed_to(Some(self.home.database()))),
            log, epoch: WriterEpoch(version.0), witnessed: self.witnessed(),
        };
        let (db_log, log) = self.segment_home_log(database, seat, head, true)?;
        self.seats.lock().unwrap_or_else(|error| error.into_inner()).insert(database, db_log);
        Ok(log)
    }

    /// A `Hot` seal over `log`'s head at `expected`, and the writer it installs, with the fenced segments below it.
    async fn seal_hot(&self, log: DatabaseLog, expected: HeadVersion) -> Result<Won> {
        let sealed = log.seal(expected, Next::Hot { checkpoint: None, last_allowed: None }).await.map_err(write_anomaly)?;
        self.won(log, sealed).await
    }

    async fn won(&self, log: DatabaseLog, sealed: Sealed) -> Result<Won> {
        let Sealed::Hot { head, writer } = sealed else { return Err(rtdb_log::no_writer()) };
        Won::failover(log, writer, self.store.as_ref(), head).await
    }
}

fn as_certificate_frame(frame: rtdb_log::sealed_frame::SealedFrame) -> Result<rtdb_history::certificate::SealedFrame> {
    let rtdb_log::sealed_frame::SealedFrame { witness, frame } = frame;
    let seal = witness.seal.ok_or_else(|| Anomaly::from_code(crate::errors::CERTIFICATE_REQUIRED,
        "The committed frame has no Exact seal"))?;
    Ok(rtdb_history::certificate::SealedFrame { genesis: witness.genesis, seal, opening: frame.opening, path: frame.path })
}

fn ended() -> Anomaly {
    Anomaly::from_code(rtdb_log::errors::DATABASE_ENDED, "The shard's database has ended")
}

fn checked_owner_loss(log: &DatabaseLog, head: &Head) -> Result<Option<LostEnd>> {
    rtdb_log::checked_head(log, head)?;
    if LostEnd::is_lost(head) {
        return LostEnd::checked(log.database(), head).map(Some);
    }
    Ok(None)
}

#[async_trait::async_trait]
impl ShardDatabases for LogShardDatabases {
    async fn create(&self, database: Uuid) -> Result<Arc<dyn HomeLog>> {
        let cold = ColdImage::empty(rtdb_fold_persisted::meta::DEFAULT_HISTORY_WINDOW)?;
        // Before the head: a takeover finds the birth root only in this object.
        put_birth_root(self.store.as_ref(), database, &cold, None).await?;
        let log = self.owners.bind_owner_birth(Db(self.home.database()), database).await?.database(database);
        let born = log.create(cold.root.clone()).await.map_err(write_anomaly)?;
        let won = self.seal_hot(log, born.version).await?;
        self.seated(database, won)
    }

    async fn take_over(&self, database: Uuid) -> Result<Arc<dyn HomeLog>> {
        let (source, current) = self.owner_head(database).await?;
        let current = current.ok_or_else(|| log_anomaly(Refusal::NotFound))?;
        let receiver = self.owners.seat_pool().database(database);
        let won = match &current.value {
            Head::End { .. } => return Err(ended()),
            _ if source.db == receiver.db => self.seal_hot(receiver, current.version).await?,
            Head::Hot { .. } => {
                let to = receiver.db.pool.clone();
                let sealed = receiver.seal(current.version, Next::Move { to }).await.map_err(write_anomaly)?;
                self.won(receiver, sealed).await?
            }
            Head::Cold(..) => return Err(rtdb_log::no_writer()),
        };
        self.seated(database, won)
    }

    async fn dispose(&self, database: Uuid) -> Result<()> {
        let log = self.log_of(database).await?;
        let mut expected_end = Lsn(0);
        for _ in 0..DISPOSE_ATTEMPTS {
            let current = log.head().await.map_err(log_anomaly)?;
            match &current.value {
                // Disposed of already: a drop is idempotent.
                Head::End { cause: EndCause::Terminal { memo, .. }, .. } if memo.is_empty() => return Ok(()),
                Head::End { .. } => return Err(ended()),
                Head::Hot { .. } | Head::Cold(..) => {}
            }
            match log.seal(current.version, rtdb_log::terminal::drop_seal(expected_end)).await {
                Ok(_) => {
                    self.seats.lock().unwrap_or_else(|error| error.into_inner()).remove(&database);
                    return Ok(());
                }
                // The end the seal recovered: the drop is exact there.
                Err(WriteError::Definite(Refusal::EndMismatch { actual })) => expected_end = actual,
                Err(WriteError::Definite(Refusal::HeadMoved { .. })) => {}
                Err(error) => return Err(write_anomaly(error)),
            }
        }
        Err(Anomaly::from_code(crate::errors::DISPOSE_HEAD_MOVED, "The shard database's head kept moving while it was disposed of"))
    }

    /// The first position of `database`'s own log without settled physical collection evidence.
    /// A database is [`OwnStorage::Gone`] only on RTDB's own durable
    /// evidence that its disposal settled ([`Self::disposal_settled`]): a head that answers `NotFound` proves nothing, since
    /// Logkeeper answers it whenever no member described the database, and a tombstone in one region can precede the other.
    /// A database that ended or answers `NotFound` without that evidence certifies nothing yet.
    async fn storage(&self, database: Uuid) -> Result<OwnStorage> {
        let log = self.log_of(database).await?;
        match log.head().await {
            Err(Refusal::NotFound) => self.gone_if_settled(&log, database).await,
            Err(error) => Err(log_anomaly(error)),
            Ok(head) if matches!(head.value, Head::End { .. }) => self.gone_if_settled(&log, database).await,
            Ok(_) => owner_collected_before(&self.archive, &log).await.map(OwnStorage::Collected),
        }
    }

    fn reaction_deadlines(&self) -> Option<&crate::DeadlineSink> { self.deadlines.as_ref() }

    async fn database_log(&self, database: Uuid) -> Result<Option<DatabaseLog>> { self.log_of(database).await.map(Some) }

    /// The reference lives in the lineage registers of the domain store collection reads (SHARD-v2 R60 P1 §6): a shard's own
    /// database refers through home's, whose root of roots lists its catalog, and home's refers alone.
    async fn reference(&self, referrer: Option<Uuid>, custodian: Uuid) -> Result<()> {
        use rtdb_unit_store::crypt::lineage::{CollectionReference, reference};
        let home = self.home.database();
        let referred = match referrer {
            Some(referrer) => CollectionReference { referrer, listing_catalog: Some(home) },
            None => CollectionReference { referrer: home, listing_catalog: None },
        };
        reference(self.store.as_ref(), custodian, referred).await
    }

    async fn sealed_loss_successor(&self, database: Uuid) -> Result<Option<Uuid>> {
        let log = self.log_of(database).await?;
        let observed = log.head().await.map_err(log_anomaly)?;
        checked_owner_loss(&log, &observed.value).map(|seal| seal.map(LostEnd::successor))
    }

    async fn declare_lost(&self, lost: Uuid, successor: Uuid, evidence: logkeeper_contract::LossEvidence) -> Result<()> {
        let log = self.log_of(lost).await?;
        let current = log.head().await.map_err(log_anomaly)?;
        if checked_owner_loss(&log, &current.value)?.is_some_and(|sealed| sealed.successor() == successor) {
            self.seats.lock().unwrap_or_else(|error| error.into_inner()).remove(&lost);
            return Ok(());
        }
        match &current.value {
            Head::End { .. } => return Err(ended()),
            Head::Cold(..) => return Err(Anomaly::from_code(crate::errors::TOPOLOGY_INVALID,
                "A shard database no writer holds lost nothing; only a seated owner's database is declared lost")),
            Head::Hot { .. } => {}
        }
        let durable = match RegisteredRetainedRoot::newest_published(self.store.as_ref(), lost).await? {
            Some(registered) => {
                let checkpoint = self.owner_checkpoint(registered).await?.0;
                let stamps = log.checkpoint_stamps(&checkpoint).await;
                Some((checkpoint, stamps))
            }
            None => {
                self.require_empty_owner(&log, &current).await?;
                None
            }
        };
        // The successor first, as an N = 1 loss's: the `End` names a database that exists. Born empty like every owner database,
        // since its shard opens from the root home lists, which is the durable state the loss continues (R60 L4).
        let successor_log = self.owners.bind_owner_birth(Db(self.home.database()), successor).await?.database(successor);
        let cold = ColdImage::empty(rtdb_fold_persisted::meta::DEFAULT_HISTORY_WINDOW)?;
        put_birth_root(self.store.as_ref(), successor, &cold, None).await?;
        match successor_log.create(cold.root.clone()).await {
            Ok(_) | Err(WriteError::Definite(Refusal::Exists)) => {}
            Err(error) => return Err(write_anomaly(error)),
        }
        let next = Next::End(logkeeper_contract::Ending::Lost {
            evidence,
            durable,
            successor: Some(rtdb_log::log_address::successor_ref(successor_log.db.pool.clone(), successor)),
        });
        if let Err(error) = log.seal(current.version, next).await {
            let settled = match &error {
                WriteError::Definite(Refusal::HeadMoved { current } | Refusal::Ended { current }) => {
                    checked_owner_loss(&log, &current.value)?
                }
                WriteError::Unknown(_) => match log.head().await {
                    Ok(observed) => checked_owner_loss(&log, &observed.value)?,
                    Err(_) => None,
                },
                WriteError::Definite(_) => None,
            };
            if !settled.is_some_and(|sealed| sealed.successor() == successor) {
                return Err(write_anomaly(error));
            }
        }
        self.seats.lock().unwrap_or_else(|error| error.into_inner()).remove(&lost);
        Ok(())
    }

    /// Ends `database` if its merge left it open ([`Self::dispose`], idempotent), then runs the disposal every ended database
    /// takes (`WriterReclaim::dispose_ended`): the checked end drives each segment through the drop-intent journal, cleanup
    /// and the receipt. A database whose log is already erased is settled by RTDB's own records ([`Self::disposal_settled`]).
    /// Nothing here is held in memory, so a crash between any two steps is finished by the next call.
    async fn drive_disposal(&self, database: Uuid, reclaim: &dyn rtdb_writer::reclaim::WriterReclaim) -> Result<bool> {
        let log = self.log_of(database).await?;
        // §2.10-H.1.2: the stream's hold lease goes with its database. A retired stream is ended, which settles it by
        // (d) with or without its lease, so the lease may go first and a retry deletes it again.
        let family = Uuid::from_bytes(self.archive.units.lineage().0);
        rtdb_unit_store::crypt::lineage::hold_fence::delete_lease(&self.store, family, database).await?;
        match self.dispose(database).await {
            Ok(()) => {}
            Err(error) if crate::is_database_gone(&error) => return self.disposal_settled(&log, database).await,
            Err(error) => return Err(error),
        }
        let head = match log.head().await {
            Ok(head) => head,
            Err(Refusal::NotFound) => return self.disposal_settled(&log, database).await,
            Err(error) => return Err(log_anomaly(error)),
        };
        let ended = rtdb_log::ended::LogEnded::checked(
            database, rtdb_log::ended::EndWitness::Drop(&head.value),
        )?;
        Ok(reclaim.dispose_ended(&log.pool(), ended).await? == rtdb_writer::reclaim::DisposalProgress::Gone)
    }

    /// A read-only seat on the segment the head names, above the fenced segments down to its newest root object: it
    /// reads the stream back and appends nothing (`Seat::reading`).
    async fn reader(&self, database: Uuid) -> Result<Arc<dyn HomeLog>> {
        let log = if database == self.home.database() { self.home.clone() } else { self.log_of(database).await? };
        self.reader_of(database, log).await
    }

    async fn certificate_frame(
        &self, database: Uuid, shard: rtdb_format::log_record::shard::ShardId,
        from: rtdb_value::coord::Version, through: rtdb_value::coord::Version, judge: Option<[u8; 32]>,
    ) -> Result<Option<rtdb_history::certificate::SealedFrame>> {
        use rtdb_history::frame_header::{ControlKind, FrameStream};
        let (log, floor, end) = self.certificate_extent(database).await?;
        let on_owner = |stream| crate::multi::topology::stream_shard(stream) == Some(shard);
        let read = |at| self.archive.frame(&log, at);
        let from = from.max(floor.first_version);
        if let Some(digest) = judge && shard == rtdb_format::log_record::shard::ShardId::HOME {
            // Idle Marks can share a version and fold digest while sealing successively greater times.
            for at in (floor.first_lsn.0..=end.0).rev() {
                let Some(frame) = read(Lsn(at)).await? else { continue };
                let header = &frame.frame.opening.header;
                let Some(bytes) = header.extension_bytes() else { continue; };
                let header = rtdb_shard_proof::PlacedFrameHeader::decode(bytes)?;
                if header.coordinates.stream != FrameStream::Control { continue; }
                let version = header.coordinates.version(Lsn(at))?;
                let marked = matches!(header.commitment, Some(rtdb_shard_proof::PlacedCommitment::Control(control))
                    if control.kind == ControlKind::Mark && control.digest == digest);
                if version <= through && marked {
                    return as_certificate_frame(frame).map(Some);
                }
            }
        }
        let frame = certificate_in_stream(floor.first_lsn, end, from, through, on_owner, judge, read).await?;
        frame.map(as_certificate_frame).transpose()
    }

    async fn retained_floor(&self, database: Uuid) -> Result<Version> {
        if let Some(registered) = RegisteredRetainedRoot::newest_published(self.store.as_ref(), database).await? {
            return Ok(self.owner_checkpoint(registered).await?.1);
        }
        let log = self.log_of(database).await?;
        let head = log.head().await.map_err(log_anomaly)?;
        self.require_empty_owner(&log, &head).await?;
        Ok(Version(0))
    }

    /// Writes `root` as a root object of `database` on the checkpoint the newest writer's seat takes at its `through`,
    /// and drops every fenced segment of `database` that checkpoint covers (`SegmentLog::drop_covered`) through the drop-intent journal, oldest first.
    /// The object's bytes name the shard's catalog root, its frontier and its `through`; nothing opens the shard from
    /// it, since the shard opens from the root home's root of roots lists. A `through` the seat cannot checkpoint, a
    /// position that is no committed batch end of its segment or of a segment it sealed, is refused and drops nothing.
    /// A dropped segment's records are not archived: a shard database keeps no history of its own below its root.
    async fn trim(&self, database: Uuid, root: &ShardRoot, home: &rtdb_fold_persisted::head::HeadState) -> Result<()> {
        use crate::multi::registered_roots::{RegisteredHomeRoot, retired};
        let store = self.store.as_ref();
        let registered = RegisteredRetainedRoot::newest_published(store, self.home.database()).await?.ok_or_else(retired)?;
        let registered_home = RegisteredHomeRoot::open(home.catalog(), registered).await?;
        let owner = registered_home.owner_in(root.shard, database)?.filter(|owner| owner.root() == root).ok_or_else(retired)?;
        if home.meta.shard_placement().xact_cutover().is_some()
            && let Some(hold) = super::super::xacts::held::UnsettledHold::for_root(
                root.shard,
                &self.reader(database).await?.stream_end(root.shard, Version(0)).await?,
                home.meta.shard_placement().mark_fold_state().undone(),
                None,
            )?
        {
            crate::catalog_flush::check_root_frontier(root.frontier, Some(hold.v))?;
            if root.frontier >= hold.slots.held_at {
                return Err(Anomaly::from_code(crate::errors::SHARD_ROOT_UNLISTED,
                    "The checkpoint would trim an unsettled Held"));
            }
        }
        self.trim_registered(database, owner).await
    }
}

impl LogShardDatabases {
    async fn trim_registered(&self, database: Uuid, registered: crate::multi::registered_roots::RegisteredOwnerRoot) -> Result<()> {
        let root = registered.root();
        if RegisteredRetainedRoot::newest_published(self.store.as_ref(), database).await?
            .is_some_and(|registered| registered.identity().0 > root.through)
        {
            return Ok(());
        }
        let db_log = self.seats.lock().unwrap_or_else(|error| error.into_inner()).get(&database).cloned()
            .ok_or_else(rtdb_log::no_writer)?;
        let seat = db_log.seat().ok_or_else(rtdb_log::no_writer)?;
        let through = Lsn(root.through.0);
        let last_masking = match db_log.fresh_head().await.and_then(FreshHead::committed).map_err(segment_log_error)? {
            FreshHead::Held { last_masking, .. } => last_masking.min(through),
            FreshHead::Fenced | FreshHead::Uncommitted => return Err(rtdb_log::no_writer()),
        };
        // The restorable floor in force on this shard's own database, which the root it publishes records.
        let history_floor = rtdb_writer::flush::history_floor_in_force(&seat.log).await?;
        let covered = RootRef {
            root_publish: RootPublish {
                frontier: root.frontier, through: root.through, root: root.root.digest, codec: rtdb_writer::flush::CATALOG_CODEC,
                chain: [0; 32], fold: [0; 32], t_through: Timestamp::MIN, reader_lease_floor: Timestamp::MIN, writer_history_floor: history_floor,
            },
            through, last_masking, depth: 0,
        };
        let digest = root_digest(&ColdRoot::Root(covered.clone()).encode()?);
        let checkpoint = seat.writer.checkpoint(through, digest, last_masking).await
            .map_err(|error| segment_log_error(log_error(error)))?;
        publication::put_root(self.store.as_ref(), database, seat.epoch.0, &covered, checkpoint.clone()).await?;
        let inventory = CollectionRecords::new(self.store.as_ref());
        inventory.write_root_register(database, seat.epoch.0, [(root.through.0, root.root.digest)], None).await?;
        let registered = RegisteredRetainedRoot::require(self.store.as_ref(), database, through, root.root.digest).await?;
        let image = ColdImage::of(&ColdRoot::Root(covered), RootBasis::Checkpoint(Box::new(checkpoint.clone())))?;
        registered.bind(&image)?;
        let fetch = Covering(FetchedRoot {
            bytes: image.root.clone(), db: checkpoint.db.clone(), through: image.through, chain: image.chain(), basis: image.basis.clone(),
        });
        // Every drop goes through the drop-intent journal, as home's does (c3058b2cd9): the admitted extent is recorded
        // before the segment goes and its keys settle after, so the settled extents tile the log a disposal receipt needs
        // (SHARD-v2 R1). A drop a crash left pending resumes first, asking the keepers to drop its bytes under this checkpoint.
        let resumed = inventory.resume_segment_drops(&seat.log, Some((&checkpoint, &fetch)), |dropped| seat.writer.forget(dropped)).await;
        let (store, log, covering) = (self.store.as_ref(), &seat.log, &checkpoint);
        let roots = &fetch;
        db_log.drop_covered(&checkpoint, through, |segment, end| async move {
            rtdb_writer::cut_evidence::drop_journalled_segment(store, log, &segment, end, covering, roots, || async { Ok(()) }).await
        }).await.map_err(|error| match error {
            DropCoveredError::Evidence(error) => error,
            DropCoveredError::Log(error) => segment_log_error(error),
        })?;
        resumed
    }
}

#[async_trait::async_trait]
impl crate::CertificateFrames for LogShardDatabases {
    async fn certificate_frame(
        &self, database: Uuid, shard: rtdb_format::log_record::shard::ShardId,
        from: rtdb_value::coord::Version, through: rtdb_value::coord::Version, judge: Option<[u8; 32]>,
    ) -> Result<Option<rtdb_history::certificate::SealedFrame>> {
        ShardDatabases::certificate_frame(self, database, shard, from, through, judge).await
    }
}

/// The root a shard database's trim just wrote, the one root its drop's checkpoint names.
struct Covering(FetchedRoot);

impl RootFetch for Covering {
    fn fetch_root(&self, db: &logkeeper_contract::DbRef, digest: &[u8; 32]) -> Option<FetchedRoot> {
        (self.0.db == *db && root_digest(&self.0.bytes) == *digest).then(|| self.0.clone())
    }
}

/// The shards' own databases of a seated writer's database.
#[async_trait::async_trait]
pub trait OwnDbCore: Send + Sync {
    /// The shards' own databases of this seated writer's database on Logkeeper (SHARD-v1 §9 stage 2): siblings of its
    /// database, sealed under its record protection. What a database that opts into stage 2 moves its shards into
    /// ([`crate::Sharded`]); nothing builds it at N = 1.
    fn shard_databases(&self) -> Result<Arc<LogShardDatabases>>;
    /// Where the row deadlines a shard's frames edit settle: the pool's deadline-index store, the writer's memory and the
    /// pool's timer sink (SHARD-v2 R12). `None` where the pool has no row-deadline store.
    fn shard_deadlines(&self) -> Option<crate::DeadlineSink>;
}

#[async_trait::async_trait]
impl OwnDbCore for rtdb_writer::WriterCore {
    fn shard_databases(&self) -> Result<Arc<LogShardDatabases>> {
        let seat = self.segment_log().seat().ok_or_else(rtdb_log::no_writer)?;
        let protection = self.stream_protection(&crate::write::agreement::PlacedAgreement);
        let monotonic = self.monotonic();
        // A standalone database (no hosted resolver) keeps every owner in its one pool.
        let owners = self.owner_pool_resolver().cloned().unwrap_or_else(|| Arc::new(seat.log.pool()));
        Ok(Arc::new(LogShardDatabases::new(
            seat.log.clone(), owners, Arc::clone(self.unit_store()), protection, Arc::new(move || monotonic.now().into_std()),
            self.options().limits.unpublished_bytes, archive_source(self), self.options().erase_ledger_bytes,
        ).with_deadlines(self.shard_deadlines())
            .with_hold_lease(self.options().hold_lease, self.options().masking_marks.clone(), self.family_ancestors())
            .with_census_fence_reader(self.options().census_fence_reader.clone())))
    }

    fn shard_deadlines(&self) -> Option<crate::DeadlineSink> {
        let objects = self.options().row_deadline_store.clone()?;
        // Home's database is the one the pool knows the deadlines of every shard under (SHARD-v2 R4).
        Some(crate::DeadlineSink::new(
            objects, Arc::clone(&self.options().memory), self.options().due_reporter.clone(), rtdb_store::register::Db(self.segment_log().database),
            self.durable_transactions().head().snapshot().lineage_keys().clone(),
        ))
    }
}

impl crate::HeldParts for LogShardDatabases {
    fn held(&self, database: Uuid) -> Option<rtdb_unit_store::held_answers::HeldAnswers> {
        Some(rtdb_unit_store::held_answers::HeldAnswers::new(Arc::clone(&self.store), database))
    }
}

#[cfg(test)]
mod tests {
    use std::{num::NonZeroU32, time::Duration};

    use logkeeper::{LogConfig, MemoryRegisters};
    use logkeeper_contract::{CellId, NoRoots, NodeId, Scope};
    use logkeeper_testkit::{MemoryKeepers, MemorySegmentKeys};
    use rtdb_format::log_record::shard::ShardId;
    use rtdb_shard_proof::record::{PlacedRecord as Record, AdoptedTail, ShardRecord};
    use rtdb_history::frame_header::{FrameCoordinates, FrameStream};
    use rtdb_log::{CellLimits, PoolLog, keeper::{LogTier, Placement}};

    use super::*;
    use crate::{multi::own::own_log::{copied_within, own_tail}, owner::home::log::LoggedFrame, test_support::{Cell, DATABASE}};

    struct Pools { birth: PoolLog, seat: PoolLog }

    #[async_trait::async_trait]
    impl OwnerPoolResolver for Pools {
        async fn owner_pool(&self, _: Db, _: Uuid) -> Result<PoolLog> {
            let mut addressed = self.seat.clone();
            addressed.scope.pool = self.birth.scope.pool.clone();
            Ok(addressed)
        }
        async fn bind_owner_birth(&self, _: Db, _: Uuid) -> Result<PoolLog> { Ok(self.birth.clone()) }
        fn seat_pool(&self) -> PoolLog { self.seat.clone() }
    }

    #[tokio::test(start_paused = true)]
    async fn owner_loss_retry_uses_the_keeper_heads_named_successor() {
        let cell = Cell::new();
        cell.create(DATABASE).await;
        let core = cell.writer(DATABASE, 1).await;
        let databases = LogShardDatabases::over_reader(&core, cell.logs.observer(DATABASE)).unwrap();
        let owner = Uuid::from_u128(18);
        let successor = Uuid::from_u128(19);
        databases.create(owner).await.unwrap();
        let log = databases.log_of(owner).await.unwrap();
        let head = log.head().await.unwrap();
        assert!(checked_owner_loss(&log, &head.value).unwrap().is_none());
        assert_eq!(databases.sealed_loss_successor(owner).await.unwrap(), None);
        let evidence = logkeeper_contract::LossEvidence {
            keepers: vec![logkeeper_contract::KeeperId(1), logkeeper_contract::KeeperId(2)],
            statement: bytes::Bytes::from_static(b"the old quorum is unavailable"),
        };
        cell.logs.replace_keepers(2_000_000);
        databases.declare_lost(owner, successor, evidence.clone()).await.unwrap();

        let head = log.head().await.unwrap();
        assert_eq!(checked_owner_loss(&log, &head.value).unwrap().unwrap().successor(), successor);
        assert_eq!(databases.sealed_loss_successor(owner).await.unwrap(), Some(successor));
        databases.declare_lost(owner, successor, evidence.clone()).await.unwrap();
        assert_eq!(databases.declare_lost(owner, Uuid::from_u128(20), evidence).await.unwrap_err().code, ended().code);
        assert_eq!(log.head().await.unwrap().version, head.version);
    }

    #[tokio::test]
    async fn owner_collection_uses_the_settled_lsn_on_an_offset_stream() {
        use rtdb_log::WitnessedDeadline;
        use rtdb_unit_store::reclaim_ledger::SegmentExtent;

        let cell = Cell::new();
        cell.create(DATABASE).await;
        let core = cell.writer(DATABASE, 1).await;
        let log = cell.logs.observer(DATABASE);
        let source = archive_source(&core);
        let records = CollectionRecords::new(source.store.as_ref());
        let segment = Uuid::from_u128(22);
        records.record_segment_drop(DATABASE, segment, SegmentExtent { base: 1, end: 7, begins_log: true }).await.unwrap();
        assert_eq!(owner_collected_before(&source, &log).await.unwrap(), Lsn(1));
        records.settle_segment_drop(DATABASE, segment, WitnessedDeadline::from_micros(0)).await.unwrap();
        let physical = owner_collected_before(&source, &log).await.unwrap();
        let version = FrameCoordinates::aligned(40).version(physical).unwrap();
        assert_eq!((physical, version), (Lsn(8), Version(48)));
        let floor = CertificateFloor::for_owner(physical);
        assert!(Lsn(9) >= floor.first_lsn);
        assert_eq!(floor.first_version, Version(0));
    }

    #[test]
    fn certificate_collection_keeps_offset_home_seals_and_skips_collected_owner_lsns() {
        let home = CertificateFloor::for_home(Version(100));
        let owner = CertificateFloor::for_owner(Lsn(100));
        let at = Lsn(10);
        let version = FrameCoordinates::aligned(90).version(at).unwrap();

        assert!(at >= home.first_lsn);
        assert!(version >= home.first_version);
        assert!(Version(version.0 - 1) < home.first_version);
        assert!(at < owner.first_lsn);
        assert_eq!(owner.first_version, Version(0));
    }

    struct CrossPoolSeats {
        core: rtdb_writer::WriterCore,
        cell_id: CellId,
        keepers: MemoryKeepers,
        registers: Arc<MemoryRegisters>,
        keys: Arc<MemorySegmentKeys>,
    }

    impl CrossPoolSeats {
        async fn new() -> Self {
            let cell = Cell::new();
            cell.create(DATABASE).await;
            let core = cell.writer(DATABASE, 1).await;
            let cell_id = CellId::new("cell").unwrap();
            let keepers = MemoryKeepers::new(3, 3, 1000).in_cell(cell_id.clone()).unwrap();
            Self { core, cell_id, keepers, registers: Arc::new(MemoryRegisters::new()), keys: Arc::new(MemorySegmentKeys::new()) }
        }

        fn open(&self, node: u8, name: &str) -> PoolLog {
            let pool = logkeeper_testkit::test_pool(name);
            let tier = LogTier::new(
                self.keepers.port([node; 32], NodeId(node.into()), self.cell_id.clone(), pool.clone()), self.registers.clone(),
                Placement::Static(self.keepers.members()), self.cell_id.clone(), pool.clone(),
                self.keepers.quiet_ms(), LogConfig::new(Duration::from_millis(self.keepers.quiet_ms())), self.keepers.identities(),
                self.keys.clone(), Arc::new(NoRoots),
            ).unwrap().with_frame_facts(&rtdb_shard_proof::PlacedFrameFacts);
            PoolLog::new(tier.log().unwrap(), self.keepers.identities(), CellLimits::TEST_DEFAULT, Scope { cell: self.cell_id.clone(), pool })
                .with_scoped_heads(tier.scoped_heads())
        }

        fn databases(&self, source: &PoolLog, seat: PoolLog) -> LogShardDatabases {
            let mut databases = LogShardDatabases::new(
                source.database(DATABASE), Arc::new(Pools { birth: source.clone(), seat }), Arc::clone(self.core.unit_store()),
                self.core.segment_log().protection().unwrap(), Arc::new(std::time::Instant::now),
                self.core.options().limits.unpublished_bytes, archive_source(&self.core), self.core.options().erase_ledger_bytes,
            );
            databases.registering = false;
            databases
        }

        async fn wait_for_writer_silence(&self) {
            tokio::time::advance(Duration::from_millis(self.keepers.quiet_ms())).await;
        }
    }

    #[tokio::test(start_paused = true)]
    async fn r88_receiver_reads_and_copies_a_foreign_givers_tail_after_resuming_its_seat() {
        let fixture = CrossPoolSeats::new().await;
        let source = fixture.open(1, "source");
        let giver = Uuid::from_u128(41);
        let receiver = Uuid::from_u128(42);
        let home = fixture.databases(&source, source.clone());
        let giver_log = home.create(giver).await.unwrap();
        let old_writer = home.create(receiver).await.unwrap();
        let coordinates = FrameCoordinates {
            stream: FrameStream::Shard { shard: NonZeroU32::new(1).unwrap(), epoch: 1, home_epoch: 1 },
            offset: 5, ordinal: 0,
        };
        giver_log.append(vec![LoggedFrame::record(coordinates, Record::Beacon)]).await.unwrap();

        let source_head = source.database(receiver).head().await.unwrap();
        fixture.wait_for_writer_silence().await;

        let destination = fixture.open(3, "target");
        let target_pool = destination.scope.pool.clone();
        assert_eq!(destination.database(receiver).head().await.unwrap(), source_head);
        let receiving = fixture.databases(&source, destination);
        let seated = receiving.take_over(receiver).await.unwrap();
        let active = home.log_of(receiver).await.unwrap();
        assert_eq!(active.db.pool, target_pool);
        assert_eq!(active.head().await.unwrap().version.0, source_head.version.0 + 1);
        let receiver_coordinates = FrameCoordinates {
            stream: FrameStream::Shard { shard: NonZeroU32::new(2).unwrap(), epoch: 1, home_epoch: 1 },
            ..coordinates
        };
        let stale = FrameCoordinates { offset: 6, ..receiver_coordinates };
        let refused = old_writer.append(vec![LoggedFrame::record(stale, Record::Beacon)]).await.unwrap_err();
        assert_eq!(refused.code, rtdb_log::errors::WRITER_FENCED);

        let foreign = receiving.reader(giver).await.unwrap();
        let frames = own_tail(foreign.as_ref(), ShardId(1), Version(0), Version(6)).await.unwrap();
        assert_eq!(frames.iter().map(|frame| frame.version).collect::<Vec<_>>(), vec![Version(6)]);
        let tail = copied_within(&frames, 1 << 20).unwrap();
        assert!(matches!(&tail, AdoptedTail::Copied(copies) if copies.len() == 1));
        let adopted = Record::Shard(ShardRecord::Adopted { place: 6, from: ShardId(1), root: None, giver_edep: None, tail });
        seated.append(vec![LoggedFrame::record(receiver_coordinates, adopted.clone())]).await.unwrap();
        let reader = home.reader(receiver).await.unwrap();
        let copied = own_tail(reader.as_ref(), ShardId(2), Version(0), Version(6)).await.unwrap();
        assert_eq!(copied.len(), 1);
        assert_eq!(copied[0].record, adopted);
    }

    #[tokio::test(start_paused = true)]
    async fn r88_only_one_of_two_racing_destination_pools_installs_a_writer() {
        let fixture = CrossPoolSeats::new().await;
        let source = fixture.open(1, "source");
        let left = fixture.open(2, "left");
        let right = fixture.open(3, "right");
        let left_pool = left.scope.pool.clone();
        let right_pool = right.scope.pool.clone();
        let left = fixture.databases(&source, left);
        let right = fixture.databases(&source, right);
        let database = Uuid::from_u128(43);
        let home = fixture.databases(&source, source.clone());
        let _old_writer = home.create(database).await.unwrap();
        let source_log = source.database(database);
        let source_head = source_log.head().await.unwrap();
        fixture.wait_for_writer_silence().await;

        // Memory keeper calls yield during the fence, so both moves read the source head before either can install.
        let (left, right) = tokio::join!(left.take_over(database), right.take_over(database));
        let (writer, pool, loser) = match (left, right) {
            (Ok(writer), Err(loser)) => (writer, left_pool, loser),
            (Err(loser), Ok(writer)) => (writer, right_pool, loser),
            _ => panic!("exactly one destination must install a writer"),
        };
        assert_eq!(loser.code, rtdb_log::errors::HEAD_MOVED);
        let installed = source_log.head().await.unwrap();
        assert_eq!(installed.version.0, source_head.version.0 + 1);
        assert_eq!(installed.pool, pool);
        assert_eq!(writer.installed_epoch(), Some(WriterEpoch(installed.version.0)));
    }
}
