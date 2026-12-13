use std::{sync::Arc, time::Duration};

use rtdb_effects::Monotonic;

use logkeeper_contract::{DbRef, EndCause, Head, Lsn, Refusal, Versioned};
use rtdb_log::{DatabaseLog, KeeperTime, restorable_floor::RestorableFloor, writer_seal::WriterSeal};
use rtdb_store::register::Cell;
use rtdb_database::attached::TenantAccess;
use crate::records::{NameRecord, suspension::{Resume, Suspension}};
use crate::registers::Registers;
use rtdb_log::terminal_register::TerminalEvidence;
use {rtdb_value::error::{Anomaly, Result}, rtdb_log::sealed_frame::SealedFrames};
use rtdb_history::{
    certificate::{Invalid, SealedFrame, SingleLogTimeWitness, VerifiedOwnerPage}, evidence::PlacedEvidence, lineage::ForkFilterOpening,
};
use rtdb_writer::DatabaseOpener;
use rtdb_value::coord::{DatabaseId, Version};
use uuid::Uuid;

use crate::PoolLogs;
use rtdb_database::{DatabaseHandle, read_capture::CapturedHead, read_files::DatabaseFiles};
use crate::head_evidence::{self, BindingRefusal, ConfirmedHead, NameGone};
use crate::pool_feed::{PoolFeed, PoolFeedVerifier};
use crate::seal_history::{HistoryError, HistoryStart, SealHistory};

mod row_deadlines;
pub(crate) use row_deadlines::deadline_holders_at_head;
mod route_view;
pub use route_view::{RouteViewFollower, SeatView};
pub(crate) use route_view::SeatSnapshot;
use route_view::RouteView;
mod footprint;
mod logical_census;
mod floors;
mod live_owner_feed;
pub use live_owner_feed::{LiveOwnerFeed, LiveOwnerRead};
pub use floors::{Incarnation, IncarnationFloor, IncarnationFloors, MAX_INCARNATIONS, MAX_RESTORE_TARGETS, Retirement};
pub use footprint::{FootprintBound, FootprintInventory, FootprintUnknown, RetainedFootprint};
pub use logical_census::{Census, CensusAt, CensusContents, CensusHead, HeldSuspension};
pub use row_deadlines::{
    ARMED_DEADLINE_SCAN, DeadlineOwners, FIRED_DEADLINE_SCAN, FiredDueGate, FiredDuePage, FiredRowDue, PendingDuesRead, PendingResume, PendingRowDues, PendingRowDuesError, PendingRowPosition, PendingScope, PendingWatermark, ReactionDebtRead, SlotHolders,
};
pub use crate::fired_dues::{FiredDue, FiredDuePosition, FiredSelection, FiredTables};
pub use crate::due_queue::{ArmedDeadlinePage, ArmedDeadlinePosition, ArmedRowDeadline};
pub use rtdb_store::register::{Db, Pool};
pub use rtdb_fold_persisted::{
    census::GroupTotals,
    row_deadlines::RowDeadlineTimer,
};

pub struct HeadAccess {
    registers: Registers,
    logs: Arc<dyn PoolLogs>,
    pool_feed: Option<(Pool, Arc<PoolFeed>)>,
    cell: Cell,
    /// Resolves a row's deadline slot to the database of the shard that owns its place now; unset, every slot is home's.
    owners: std::sync::OnceLock<Arc<dyn DeadlineOwners>>,
    route_view: Arc<RouteView>,
    owner_time_seats: std::sync::OnceLock<std::sync::Weak<crate::lifecycle::seats::Seats>>,
}

pub struct ForkFilterReader {
    pool: Pool,
    opener: DatabaseOpener,
}

impl ForkFilterReader {
    pub fn new(pool: Pool, opener: DatabaseOpener) -> Self {
        Self { pool, opener }
    }
}

pub struct SealedChangesReader {
    pool: Pool,
    opener: DatabaseOpener,
    idle_beacon: Option<Arc<dyn IdleBeacon>>,
}

/// Requests the single-log Home's idle time through the authenticated peer route.
#[async_trait::async_trait]
pub trait IdleBeacon: Send + Sync {
    async fn request(&self, database: DatabaseId, through: Version) -> Result<Version>;
}

impl SealedChangesReader {
    pub fn new(pool: Pool, opener: DatabaseOpener) -> Self {
        Self { pool, opener, idle_beacon: None }
    }

    pub fn with_idle_beacon(mut self, idle_beacon: Arc<dyn IdleBeacon>) -> Self {
        self.idle_beacon = Some(idle_beacon);
        self
    }
}

#[derive(Debug)]
pub enum SealedChangesError {
    HoldExpired,
    Disposed,
    NotSealed,
    Gone(NameGone),
    Read(Anomaly),
}

impl From<Anomaly> for SealedChangesError {
    fn from(error: Anomaly) -> Self { Self::Read(error) }
}

pub struct SealedHold {
    head: Versioned<Head>,
    pub terminal: u64,
    pub pinned_floor: RestorableFloor,
}

pub struct SealedDatabase {
    head: CapturedHead,
    handle: DatabaseHandle,
    log: DatabaseLog,
    registers: Registers,
    cell: Cell,
    terminal: u64,
    pinned_floor: RestorableFloor,
}

impl SealedDatabase {
    pub fn head(&self) -> &CapturedHead { &self.head }

    pub async fn feed_placement(&self, after: u64) -> Result<rtdb_writer::runtime::FeedPlacement> {
        self.handle.feed_placement(&self.head, after).await
    }

    /// An encoded page may have taken long enough for a new closure to overtake its read.
    pub async fn check_family_closure(&self, report: Option<&rtdb_typed::read::ReadReport>) -> Result<()> {
        let basis = rtdb_database::read_progress::InflightBasis::of(&self.head);
        self.handle.check_current_family(&basis, report).await
    }

    pub fn files(&self) -> DatabaseFiles { self.handle.files() }

    pub fn read_tokens(&self) -> rtdb_database::read_tokens::ReadTokens { self.handle.read_tokens() }

    pub fn terminal(&self) -> u64 { self.terminal }

    pub fn pinned_floor(&self) -> RestorableFloor { self.pinned_floor }

    /// The SHA-256 of the stored frame committed at `position` of the sealed history.
    pub async fn frame_digest(&self, position: u64) -> Result<[u8; 32]> {
        self.handle.adapter_frame_digest(position).await
    }

    /// The frame and its Exact seal at a retained single-log version.
    pub async fn exact_cut_frame(&self, position: u64) -> Result<Option<rtdb_log::sealed_frame::SealedFrame>> {
        self.handle.adapter_cut_evidence(position).await
    }

    /// Exact writer batch seal holding `position` (inline genesis), checked against `self.log`.
    pub async fn exact_seal(&self, position: u64) -> Result<Option<WriterSeal>> {
        if position == 0 { return Ok(None); }
        if let Some(witness) = self.handle.adapter_exact_seal(position).await?
            && let Some(verified) = verified_exact(&self.log, witness, position)
        {
            return Ok(Some(verified));
        }
        match self.log.seal_holding(Lsn(position)).await {
            Ok(Some((genesis, seal))) => {
                if let Some(witness) = verified_exact(&self.log, WriterSeal { genesis, seal: Some(seal) }, position) {
                    return Ok(Some(witness));
                }
            }
            Ok(None) | Err(Refusal::NotFound | Refusal::Trimmed { .. } | Refusal::Punctured) => {}
            Err(error) => return Err(keeper_refusal(error)),
        }
        if position == self.terminal
            && let Some(TerminalEvidence::Exact(bytes)) =
                self.registers.shared().terminals().terminal_seal(&self.cell, Db(self.log.database())).await?
            && let Some(witness) = WriterSeal::decode(&bytes)
        {
            return Ok(verified_exact(&self.log, witness, position));
        }
        Ok(None)
    }
}

/// A certified archive page, or the boundary that must be delivered on its own.
pub enum ArchiveOwnerCut {
    Page { certificate: ArchiveOwnerCertificate, owner: VerifiedOwnerPage },
    Boundary(PlacedEvidence),
}

/// The retained cut used to open an owner head and resolve its cursor time.
pub struct ArchiveOwnerCertificate(rtdb_shard::ArchiveOwnerCertificate);

pub enum ArchiveOwnerProof<'a> {
    SingleLog { frame: &'a SealedFrame, witness: Option<&'a SingleLogTimeWitness> },
    /// The placed certificate and time witness, both carried opaque to the transport edge.
    Placed { certificate: PlacedEvidence, witness: Option<PlacedEvidence> },
}

impl ArchiveOwnerCertificate {
    pub fn version(&self) -> u64 { self.0.version() }

    pub fn owner_database(&self, owner: rtdb_format::log_record::shard::ShardId) -> Option<Uuid> {
        self.0.owner_database(owner)
    }

    /// The page's proof, its placed certificate carried opaque to the transport edge.
    pub fn proof(&self) -> Result<ArchiveOwnerProof<'_>> {
        Ok(match &self.0 {
            rtdb_shard::ArchiveOwnerCertificate::SingleLog { frame, witness, .. } =>
                ArchiveOwnerProof::SingleLog { frame, witness: witness.as_ref() },
            rtdb_shard::ArchiveOwnerCertificate::Placed { certificate, witness } =>
                ArchiveOwnerProof::Placed {
                    certificate: certificate.evidence().map_err(Invalid::anomaly)?,
                    witness: witness.as_ref().map(|witness| witness.evidence()).transpose().map_err(Invalid::anomaly)?,
                },
        })
    }
}

/// A passively opened Home and the retained sealed streams used for an owner archive.
pub struct OwnerArchive {
    home: CapturedHead,
    home_pool: Pool,
    applied: rtdb_value::coord::Version,
    stream: Arc<rtdb_writer::WriterHandle>,
    handle: DatabaseHandle,
    opener: DatabaseOpener,
    databases: Arc<rtdb_shard::LogShardDatabases>,
    admission: rtdb_database::ReadAdmission,
    floor: RestorableFloor,
    terminal: bool,
    idle_beacon: Option<Arc<dyn IdleBeacon>>,
}

/// A scope's owner stream and the observed version of its installed head.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct LiveOwner {
    pub shard: rtdb_format::log_record::shard::ShardId,
    pub database: Uuid,
    pub pool: logkeeper_contract::PoolId,
    pub installed_head: Option<u64>,
}

impl OwnerArchive {
    pub fn home(&self) -> &CapturedHead { &self.home }

    pub fn read_tokens(&self) -> rtdb_database::read_tokens::ReadTokens { self.handle.read_tokens() }

    pub async fn current_counter_owner(
        &self, owner: rtdb_format::log_record::shard::ShardId, database: Uuid,
    ) -> Result<CapturedHead> {
        let head = self.databases.fold_feed_owner(&self.opener, self.home.state(), owner, database).await?;
        Ok(self.admission.admit_owner(&CapturedHead::from(head)))
    }

    pub fn files(&self) -> DatabaseFiles { self.handle.files() }

    pub fn floor(&self) -> RestorableFloor { self.floor }

    pub fn terminal(&self) -> bool { self.terminal }

    pub async fn certify(
        &self, after: rtdb_value::coord::Version, through: rtdb_value::coord::Version,
        selection: &rtdb_history::certificate::Selection, hint: Option<rtdb_format::log_record::shard::ShardId>,
        partial: bool,
    ) -> Result<ArchiveOwnerCut> {
        let cut = self.databases.certify_archive_owner_page(
            self.home.state(), self.applied, after, through, selection, hint, partial,
        ).await?;
        Ok(match cut {
            rtdb_shard::ArchiveOwnerCut::Page { certificate, owner } => {
                ArchiveOwnerCut::Page { certificate: ArchiveOwnerCertificate(certificate), owner }
            }
            rtdb_shard::ArchiveOwnerCut::Boundary(certificate) =>
                ArchiveOwnerCut::Boundary(certificate.evidence().map_err(Invalid::anomaly)?),
        })
    }

    pub async fn certify_feed(
        &self, version: rtdb_value::coord::Version, selection: &rtdb_history::certificate::Selection,
        kind: &rtdb_history::certificate::ReadKind,
    ) -> Result<PlacedEvidence> {
        self.databases.certify_archive_feed(self.home.state(), version, selection, kind).await?.evidence().map_err(Invalid::anomaly)
    }

    pub async fn owner_head(
        &self, cut: &ArchiveOwnerCertificate, owner: rtdb_format::log_record::shard::ShardId,
    ) -> Result<CapturedHead> {
        let head = self.databases.archive_owner_head(&self.opener, self.home.state(), &cut.0, owner).await?;
        Ok(self.admission.admit_owner(&CapturedHead::from(head)))
    }

    /// The owner stream for this logical database and its installed physical location.
    pub async fn live_owner(
        &self, after: rtdb_value::coord::Version, cells: &rtdb_value::cell::CellRange,
    ) -> Result<LiveOwner> {
        let (shard, database) = self.databases.live_owner_stream(self.home.state(), after, cells)?;
        let (pool, installed_head) = self.databases.owner_feed_location(database).await?;
        Ok(LiveOwner { shard, database, pool, installed_head })
    }

    pub async fn live_owner_head(&self, owner: &LiveOwner) -> Result<CapturedHead> {
        let head = self.databases.fold_feed_owner(&self.opener, self.home.state(), owner.shard, owner.database).await?;
        Ok(self.admission.admit_owner(&CapturedHead::from(head)))
    }

    pub async fn cursor_time(
        &self, cut: &ArchiveOwnerCertificate, owner: rtdb_format::log_record::shard::ShardId,
        through: rtdb_value::coord::Version,
    ) -> Result<Option<rtdb_value::timestamp::Timestamp>> {
        match &cut.0 {
            rtdb_shard::ArchiveOwnerCertificate::SingleLog { .. } =>
                rtdb_fold_persisted::persisted::recorded_time(self.home.state(), &self.opener.buffers(), through).await,
            rtdb_shard::ArchiveOwnerCertificate::Placed { certificate: cut, .. } =>
                self.databases.archive_owner_cursor_time(self.home.state(), cut, owner, through).await,
        }
    }

    pub async fn check_family_closure(&self) -> Result<()> {
        self.handle.require_current_family(&rtdb_database::read_progress::InflightBasis::of(&self.home)).await
    }
}

fn verified_exact(log: &DatabaseLog, witness: WriterSeal, position: u64) -> Option<WriterSeal> {
    let at = Lsn(position);
    let seal = witness.seal.as_ref()?;
    (witness.genesis.db.same_database(&log.db)
        && seal.holds(at)
        && seal.span_valid(witness.genesis.base)
        && seal.verifies_batch(&witness.genesis.header()))
        .then_some(witness)
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Binding {
    pub database: Uuid,
    pub name: Option<String>,
    pub pool: String,
    pub feed_key: Vec<u8>,
}

impl From<head_evidence::Binding> for Binding {
    fn from(binding: head_evidence::Binding) -> Self {
        Self { database: binding.db.0, name: binding.name, pool: binding.pool.to_string(), feed_key: binding.feed_key }
    }
}

/// A database's pool and RTDB's route generation for that placement.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct DatabaseRoute {
    pub pool: Pool,
    pub generation: crate::records::RouteGeneration,
}

pub enum ServingEpoch {
    Current(u64),
    /// The database left the pool read: the route's pool and generation.
    Moved { pool: Pool, route_generation: crate::records::RouteGeneration },
    Retired,
    Absent,
    Ended,
}

impl HeadAccess {
    pub fn new(
        registers: Registers,
        logs: Arc<dyn PoolLogs>,
        pool_feed: Option<(Pool, Arc<PoolFeed>)>,
        cell: Cell,
    ) -> Self {
        Self { registers, logs, pool_feed, cell, owners: std::sync::OnceLock::new(), route_view: Arc::default(),
            owner_time_seats: std::sync::OnceLock::new() }
    }

    /// Installs the resolver the fired-index check reads a row's slot through (once; a second install is ignored).
    pub fn install_deadline_owners(&self, owners: Arc<dyn DeadlineOwners>) { let _ = self.owners.set(owners); }

    pub fn cell(&self) -> &str { self.cell.as_str() }

    pub async fn swap_fence_lineage(
        &self, namespace: rtdb_typed::fence::FenceNamespace, proposal: &crate::fences::FenceLineageProposal,
        database: &rtdb_database::serving::HostedDatabase,
    ) -> Result<crate::fences::FenceLineageSwap> {
        let units = database.files().engine_files().object_store();
        crate::fences::FenceLineages::new(self.registers.shared().objects().clone(), self.cell.clone())
            .swap(namespace, proposal, crate::fences::FenceSwapAuthority::Installation(units.as_ref())).await
    }

    pub async fn fence_enrollments(
        &self, namespace: rtdb_typed::fence::FenceNamespace, after: Option<crate::fences::FenceEnrollment>, limit: usize,
    ) -> Result<Vec<crate::fences::FenceEnrollmentStatus>> {
        use crate::fences::{FenceEnrollmentStatus, FenceEnrollments};
        use rtdb_log::ended::LogEnded;
        use rtdb_value::error::{IncorrectKind, Kind};

        let records = self.registers.control_records();
        let directory = FenceEnrollments::new(records.store().clone(), self.cell.clone());
        let entries = directory.list(namespace, after, limit).await?;
        let mut statuses = Vec::with_capacity(entries.len());
        for enrollment in entries {
            let db = Db(enrollment.database.uuid());
            let name = records.binding(&self.cell, db).await?.and_then(|binding| binding.birth.name);
            let disposed = match records.read_route(&self.cell, db).await? {
                Some(route) => match self.logs.of(&route.value.pool).await?.database(db.0).head().await {
                    Ok(head) => match LogEnded::read(self.registers.shared(), &self.cell, db.0, &head.value).await {
                        Ok(_) => true,
                        Err(error) if error.is(&Kind::Incorrect(IncorrectKind::NotEnded)) => false,
                        Err(error) => return Err(error),
                    },
                    Err(Refusal::NotFound) => false,
                    Err(error) => return Err(keeper_refusal(error)),
                },
                None => self.registers.shared().terminals().terminal_dropped(&self.cell, db).await?.is_some(),
            };
            statuses.push(FenceEnrollmentStatus { enrollment, name, disposed });
        }
        Ok(statuses)
    }

    pub async fn binding(
        &self, database: Uuid, user: Option<&str>, may_read: impl FnOnce(Option<&str>) -> bool,
    ) -> Result<std::result::Result<Binding, BindingRefusal>> {
        Ok(head_evidence::binding(&self.registers, &self.cell, Db(database), user, may_read).await?.map(Binding::from))
    }

    /// The published logical database of an owner feed, with its route generation from the same directory read.
    pub async fn owner_feed_binding(
        &self, database: Uuid, user: Option<&str>, name: Option<&str>,
    ) -> Result<std::result::Result<(Binding, crate::records::RouteGeneration), BindingRefusal>> {
        Ok(head_evidence::binding(&self.registers, &self.cell, Db(database), user, |bound| {
            bound.is_some_and(|bound| name.is_none_or(|name| bound == name))
        }).await?.map(|binding| {
            let generation = binding.route_generation;
            (Binding::from(binding), generation)
        }))
    }

    /// Where a database lives (round 51 S2): its pool and generation, read from `route/<cell>/<db>` and confirmed
    /// against that pool's name, with the database's birth feed key for a capability's rights. Any node of the cell
    /// answers it; it wakes nothing and reads no log. A move whose route has not been rebound yet is
    /// `rtdb.multi/move-in-flight`.
    pub async fn route(
        &self, database: Uuid, admits: impl FnOnce(&TenantAccess) -> bool, may_read: impl FnOnce(Option<&str>) -> bool,
    ) -> Result<std::result::Result<(Vec<u8>, DatabaseRoute), BindingRefusal>> {
        Ok(head_evidence::binding_for(&self.registers, &self.cell, Db(database), admits, may_read).await?.map(|binding| {
            let birth_key = rtdb_log::feed_key::at_birth(&binding.feed_key, database);
            (birth_key, DatabaseRoute { pool: binding.pool, generation: binding.route_generation })
        }))
    }

    pub fn route_view_follower(&self) -> RouteViewFollower {
        RouteViewFollower {
            records: self.registers.control_records(),
            cell: self.cell.clone(),
            view: Arc::clone(&self.route_view),
            seated_pool: None,
        }
    }

    pub fn seat_view(&self) -> SeatView { self.route_view.seats.clone() }

    /// Replay from durable storage once. A caught-up read parks on the node's shared route view.
    pub async fn route_changes(
        &self, pool: &Pool, after: crate::records::RoutePosition, limit: usize, clock: &dyn Monotonic, wait: Duration,
    ) -> Result<crate::records::RouteChanges> {
        let deadline = clock.now() + wait;
        let changes = self.registers.control_records().route_changes(&self.cell, pool, after, limit).await?;
        if clock.now() < deadline && matches!(&changes, crate::records::RouteChanges::Page(entries) if entries.is_empty()) {
            return self.route_view.hold(pool, after, limit, clock, deadline).await;
        }
        Ok(changes)
    }

    /// One page of the cell's route register; the first page (`start` absent) settles the journal's tip first.
    pub async fn route_snapshot(
        &self, pool: &Pool, start: Option<(crate::records::RoutePosition, String)>, limit: usize,
    ) -> Result<crate::records::RouteSnapshot> {
        self.registers.control_records().route_snapshot(&self.cell, pool, start, limit).await
    }

    /// Authorizes a read of a sealed database, including after a drop during its retention hold,
    /// using the database's original pool and name recorded with its settled terminal decision.
    pub async fn sealed_binding(
        &self, database: Uuid, user: Option<&str>, may_read: impl FnOnce(Option<&str>) -> bool,
    ) -> Result<std::result::Result<Binding, BindingRefusal>> {
        let db = Db(database);
        let named = self.registers.control_records().binding(&self.cell, db).await?;
        if let Some(access) = named.as_ref().and_then(|binding| binding.access.as_ref()) {
            if matches!(access, TenantAccess::Hidden) {
                return Ok(Err(BindingRefusal::Gone(NameGone::Unknown)));
            }
            if !access.admits(user) {
                return Ok(Err(BindingRefusal::Unauthorized));
            }
        }
        if let Some(terminal) = self.registers.shared().terminals().terminal(&self.cell, db).await?
            && terminal.value.record.replay().is_some()
        {
            let name = match named.as_ref() {
                Some(binding) => binding.birth.name.as_deref(),
                None => Some(terminal.value.name.as_str()),
            };
            if !may_read(name) {
                return Ok(Err(BindingRefusal::Unauthorized));
            }
            let name = name.map(str::to_owned);
            let feed_key = named.map_or_else(Vec::new, |binding| binding.birth.feed_key);
            return Ok(Ok(Binding { database, name, pool: terminal.value.pool.to_string(), feed_key }));
        }
        self.binding(database, user, may_read).await
    }

    /// Confirms that `database` is terminally sealed with a retained closing root and an active
    /// keeper-witnessed retention hold, returning its terminal cut and frozen restorable floor.
    pub async fn confirm_sealed_hold(
        &self, reader: &SealedChangesReader, pool: &str, database: Uuid,
    ) -> std::result::Result<SealedHold, SealedChangesError> {
        if reader.pool.as_str() != pool {
            return Err(SealedChangesError::Read(keeper_refusal(Refusal::Unreachable)));
        }
        let db = Db(database);
        self.registers.control_records().require_clear_quarantine(&self.cell, db).await?;
        if reader.opener.disposed(database).await? {
            return Err(SealedChangesError::Disposed);
        }
        let log = self.logs.of(&reader.pool).await?.database(database);
        let head = match log.head().await {
            Ok(head) => head,
            Err(Refusal::NotFound) => return Err(SealedChangesError::Gone(NameGone::Unknown)),
            Err(error) => return Err(SealedChangesError::Read(keeper_refusal(error))),
        };
        log.check_head(&head.value).map_err(keeper_refusal)?;
        if head.pool != log.db.pool {
                return Err(SealedChangesError::Gone(
                    match self.registers.control_records().departure(&self.cell, &reader.pool, db).await? {
                        crate::records::Departure::Moved(route) => {
                            NameGone::Moved { pool: route.pool, route_generation: route.generation }
                        }
                        crate::records::Departure::Gone => NameGone::Dropped,
                    },
                ));
        }
        let terminal = match &head.value {
            Head::Hot { .. } | Head::Cold(..) => return Err(SealedChangesError::NotSealed),
            Head::End { cause: EndCause::Lost { .. }, .. } => {
                return Err(SealedChangesError::Gone(NameGone::Dropped));
            }
            Head::End { cause: EndCause::Terminal { memo, .. }, .. } if memo.is_empty() => {
                return Err(SealedChangesError::Gone(NameGone::Dropped));
            }
            Head::End { root: None, .. } => return Err(SealedChangesError::Disposed),
            Head::End { end, root: Some(_), .. } => end.0,
        };
        let Some(kept) = self.registers.shared().terminals().terminal(&self.cell, db).await? else {
            return Err(SealedChangesError::NotSealed);
        };
        if kept.value.pool.as_str() != pool
            || !kept.value.record.replay().is_some_and(|decision| decision.matches_head(&head.value))
        {
            return Err(SealedChangesError::NotSealed);
        }
        let Some(retain_until) = kept.value.retain_until else {
            return Err(SealedChangesError::HoldExpired);
        };
        let now = KeeperTime::new(&log).witness().await?;
        if now.lower() >= retain_until {
            return Err(SealedChangesError::HoldExpired);
        }
        if reader.opener.disposed(database).await? {
            return Err(SealedChangesError::Disposed);
        }
        let pinned_floor = RestorableFloor::from_head(&head).map_err(keeper_refusal)?;
        Ok(SealedHold { head, terminal, pinned_floor })
    }

    /// Opens a terminally sealed database within its retention hold, read-only, for changes inspection and typed
    /// snapshot reads from its pinned floor through its terminal cut, refreshing all lineage erase and custody
    /// revocation masks afresh.
    pub async fn open_sealed_changes(
        &self, reader: &SealedChangesReader, pool: &str, database: Uuid,
    ) -> std::result::Result<SealedDatabase, SealedChangesError> {
        let hold = self.confirm_sealed_hold(reader, pool, database).await?;
        let log = self.logs.of(&reader.pool).await?.database(database);
        let opened = reader.opener.sealed_reader_at_head(log.clone(), hold.head).await?;
        let handle = DatabaseHandle::open(std::sync::Arc::new(opened));
        let head = handle.current_head().await?;
        let admission = handle.admit_replica_read(None).await?;
        let head = admission.mask(&head);
        let mut pinned_floor = hold.pinned_floor;
        if let Some(position) = admission.floor_in_force().filter(|position| *position > pinned_floor.position) {
            pinned_floor = RestorableFloor { position, time_micros: None };
        }
        Ok(SealedDatabase {
            head, handle, log, registers: self.registers.clone(), cell: self.cell.clone(),
            terminal: hold.terminal, pinned_floor,
        })
    }

    /// Checks pin expiry against a fresh keeper witness for a passive archive read.
    pub async fn feed_pin_witness(&self, pool: &str, database: Uuid) -> Result<rtdb_value::timestamp::Timestamp> {
        let log = self.logs.of(&Pool::new(pool)).await?.database(database);
        Ok(KeeperTime::new(&log).witness().await?.lower())
    }

    pub fn install_owner_time_seats(&self, seats: &Arc<crate::lifecycle::seats::Seats>) {
        let _ = self.owner_time_seats.set(Arc::downgrade(seats));
    }

    /// Requests a time witness from the seated Home of an admitted owner read.
    pub async fn advance_idle_owner_time(
        &self, pool: &str, archive: &OwnerArchive, after: Version, through: Version,
    ) -> Result<bool> {
        if archive.terminal || after < archive.home.cut().basis.version() || after > archive.applied || through <= archive.applied
            || archive.home.placed_from().is_some()
        {
            return Ok(false);
        }
        let database = Uuid::from_bytes(archive.home.cut().basis.database_id());
        if let Some(seat) = self.owner_time_seats.get().and_then(std::sync::Weak::upgrade)
            .filter(|seats| seats.pool().as_str() == pool)
            .and_then(|seats| seats.held(Db(database)))
        {
            return Ok(seat.advance_idle_owner_time(after, through).await?.is_some());
        }
        let Some(beacon) = &archive.idle_beacon else { return Ok(false); };
        let observed = self.logs.of(&Pool::new(pool)).await?.database(database).head().await.map_err(keeper_refusal)?;
        if !matches!(observed.value, Head::Hot { .. }) {
            return Ok(false);
        }
        Ok(beacon.request(DatabaseId::from(database), through).await? > archive.applied)
    }

    /// Opens an owner archive without waking Home or taking either writer seat.
    pub async fn open_owner_archive(
        &self, reader: &SealedChangesReader, pool: &str, database: Uuid,
    ) -> std::result::Result<OwnerArchive, SealedChangesError> {
        if reader.pool.as_str() != pool { return Err(keeper_refusal(Refusal::Unreachable).into()); }
        self.open_owner_feed_archive(reader, pool, database).await
    }

    /// Opens the logical database's placement and proof history across its authorized pool.
    /// The caller checks the route and only serves rows from an owner whose installed head is in this pool.
    pub async fn open_owner_feed_archive(
        &self, reader: &SealedChangesReader, home_pool: &str, database: Uuid,
    ) -> std::result::Result<OwnerArchive, SealedChangesError> {
        self.registers.control_records().require_clear_quarantine(&self.cell, Db(database)).await?;
        if reader.opener.disposed(database).await? { return Err(SealedChangesError::Disposed); }
        let log = self.logs.of(&Pool::new(home_pool)).await?.database(database);
        let observed = log.head().await.map_err(keeper_refusal)?;
        log.check_head(&observed.value).map_err(keeper_refusal)?;
        let terminal = matches!(observed.value, Head::End { .. });
        let (opened, mut floor) = if terminal {
            let hold = self.confirm_sealed_hold(reader, home_pool, database).await?;
            (reader.opener.sealed_reader_at_head(log.clone(), hold.head).await?, hold.pinned_floor)
        } else {
            let floor = RestorableFloor::from_head(&observed).map_err(keeper_refusal)?;
            let buffers = reader.opener.buffers();
            (reader.opener.reader_at_head(log.clone(), observed, buffers.object_store().as_ref(), None).await?, floor)
        };
        let opened = Arc::new(opened);
        let handle = DatabaseHandle::open(Arc::clone(&opened));
        let admission = handle.admit_replica_read(None).await?;
        if let Some(position) = admission.floor_in_force().filter(|position| *position > floor.position) {
            floor = RestorableFloor { position, time_micros: None };
        }
        let (applied, home) = opened.replayed_head().await?;
        let home = admission.mask(&CapturedHead::from(home));
        let databases = rtdb_shard::shard_databases(&reader.opener, database, log).await?;
        Ok(OwnerArchive {
            home, home_pool: Pool::new(home_pool), applied, stream: opened, handle, opener: reader.opener.clone(),
            databases, admission, floor, terminal,
            idle_beacon: reader.idle_beacon.clone(),
        })
    }

    pub async fn bound_database(&self, name: &str) -> Result<Option<Uuid>> {
        let Some(route) = self.registers.control_records().read_named_route(&self.cell, name).await? else { return Ok(None) };
        let observed = self.registers.control_records().name(&route.value.pool, name).await?;
        Ok(observed.and_then(|held| held.value.serving()).filter(|db| *db == route.value.database).map(|db| db.0))
    }

    /// Reads the generation only while the published name serves this database in the addressed pool.
    pub async fn name_birth_generation(&self, name: &str, pool: &str, database: Uuid) -> Result<Option<std::num::NonZeroU64>> {
        let records = self.registers.control_records();
        let db = Db(database);
        if records.name(&Pool::new(pool), name).await?.and_then(|bound| bound.value.serving()) != Some(db) {
            return Ok(None);
        }
        records.name_birth_generation(&self.cell, name, db).await
    }

    pub async fn read(&self, pool: &str, database: Uuid, writer_epoch: Option<u64>, history: Option<&SealHistory>) -> Result<ConfirmedHead> {
        head_evidence::read(self.logs.as_ref(), &self.registers, &self.cell, &Pool::new(pool), Db(database), writer_epoch, history).await
    }

    pub async fn open_fork_filter(
        &self, reader: &ForkFilterReader, pool: &str, database: Uuid, writer_epoch: Option<u64>,
    ) -> Result<Option<ForkFilterOpening>> {
        if reader.pool.as_str() != pool { return Err(keeper_refusal(Refusal::Unreachable)); }
        let db = Db(database);
        self.registers.control_records().require_clear_quarantine(&self.cell, db).await?;
        let pool = self.logs.of(&reader.pool).await?;
        let opening = reader.opener.record_keys().open_fork_filter(&pool.database(database)).await?;
        let current = head_evidence::observe(&pool, db).await?;
        if let Some(epoch) = writer_epoch {
            if matches!(current.head.value, Head::End { .. }) { return Err(Anomaly::ended()); }
            head_evidence::require_scope(&self.registers, &self.cell, &pool, db, &current, epoch).await?;
        }
        Ok(opening)
    }

    pub async fn serving_epoch(&self, pool: &str, database: Uuid) -> Result<ServingEpoch> {
        let log = self.logs.of(&Pool::new(pool)).await?.database(database);
        let (head, epoch) = match log.head_with_epoch().await {
            Ok(head) => head,
            Err(Refusal::NotFound) => return Ok(ServingEpoch::Absent),
            Err(error) => return Err(keeper_refusal(error)),
        };
        if head.pool != log.db.pool {
            return Ok(
                match self.registers.control_records().departure(&self.cell, &Pool::new(pool), Db(database)).await? {
                    crate::records::Departure::Moved(route) => {
                        ServingEpoch::Moved { pool: route.pool, route_generation: route.generation }
                    }
                    crate::records::Departure::Gone => ServingEpoch::Retired,
                }
            );
        }
        Ok(match head.value {
            Head::End { cause: logkeeper_contract::EndCause::Split { .. }, .. } => ServingEpoch::Ended,
            Head::End { .. } => ServingEpoch::Retired,
            _ => ServingEpoch::Current(epoch),
        })
    }

    pub fn pool_feed(&self, pool: &str) -> Option<&Arc<PoolFeed>> {
        let (own, feed) = self.pool_feed.as_ref()?;
        (own.as_str() == pool).then_some(feed)
    }

    pub async fn feed_verifier(&self, pool: &str) -> Result<Option<PoolFeedVerifier>> {
        if self.pool_feed(pool).is_none() {
            return Ok(None);
        }
        Ok(Some(PoolFeedVerifier::new(self.logs.of(&Pool::new(pool)).await?)))
    }

    pub async fn birth_feed_key(&self, database: Uuid) -> Result<Option<Vec<u8>>> {
        let named = self.registers.control_records().named(&self.cell, Db(database)).await?;
        Ok(named.map(|record| rtdb_log::feed_key::at_birth(&record.value.feed_key, database)))
    }

    pub async fn published_birth_feed_key(&self, database: Uuid) -> Result<Option<Vec<u8>>> {
        let binding = self.registers.control_records().binding(&self.cell, Db(database)).await?;
        Ok(binding.filter(|binding| !matches!(binding.access, Some(TenantAccess::Hidden)))
            .map(|binding| rtdb_log::feed_key::at_birth(&binding.birth.feed_key, database)))
    }

    /// Confirms whether `database` previously stood in `source_pool` and moved to another pool.
    /// Returns its birth feed key and destination pool only when `database` is visible and either
    /// `source_pool`'s name register or head register records a move of `database` out of `source_pool`.
    /// The birth feed key and current route of `database` when it left `source_pool` for a pool its route names now
    /// (round 28 G3: the route, never the source's head or name, says where it lives).
    pub async fn moved_from(&self, source_pool: &str, database: Uuid) -> Result<Option<(Vec<u8>, crate::records::RouteRecord)>> {
        let db = Db(database);
        let Some(named) = self.registers.control_records().binding(&self.cell, db).await? else {
            return Ok(None);
        };
        if matches!(named.access, Some(TenantAccess::Hidden)) {
            return Ok(None);
        }
        let birth_key = rtdb_log::feed_key::at_birth(&named.birth.feed_key, database);
        let source = Pool::new(source_pool);
        let source_name = match named.birth.name.as_deref() {
            Some(name) => self.registers.control_records().name(&source, name).await?,
            None => None,
        };
        let left = match source_name {
            Some(observed) if matches!(observed.value, NameRecord::Moved { db: moved, .. } if moved == db) => true,
            _ if self.registers.control_records().has_move_from(&self.cell, &source, db).await? => match self.logs.of(&source).await {
                Ok(pool_log) => match pool_log.database(database).head().await {
                    Ok(head) => head.pool != pool_log.scope.pool,
                    Err(Refusal::NotFound) => false,
                    Err(error) => return Err(keeper_refusal(error)),
                },
                Err(_) => false,
            },
            _ => false,
        };
        if !left {
            return Ok(None);
        }
        Ok(match self.registers.control_records().departure(&self.cell, &source, db).await? {
            crate::records::Departure::Moved(route) => Some((birth_key, route)),
            crate::records::Departure::Gone => None,
        })
    }

    pub async fn seal_history_read(&self, pool: &str, database: Uuid) -> Result<SealHistoryRead> {
        Ok(SealHistoryRead(self.logs.of(&Pool::new(pool)).await?.database(database)))
    }

    pub async fn restore_chain(
        &self, pool: &str, database: Uuid, writer_epoch: Option<u64>,
        history: &SealHistory, from_marker: Option<u64>, limit: usize,
    ) -> std::result::Result<crate::seal_history::RestoreChainPage, HistoryError> {
        let pool_log = self.logs.of(&Pool::new(pool)).await?;
        let db = Db(database);
        if let Some(epoch) = writer_epoch {
            let observed = head_evidence::observe(&pool_log, db).await?;
            if observed.head.pool != pool_log.scope.pool {
                let end = observed.head.value.recorded();
                    return Err(match self.registers.control_records().departure(&self.cell, &Pool::new(pool), db).await? {
                        crate::records::Departure::Moved(route) => {
                            HistoryError::Moved { pool: route.pool, route_generation: route.generation }
                        }
                        crate::records::Departure::Gone => HistoryError::Retired(end.0),
                    });
            }
            match &observed.head.value {
                Head::End { end, .. } => return Err(HistoryError::Retired(end.0)),
                _ => head_evidence::require_scope(&self.registers, &self.cell, &pool_log, db, &observed, epoch).await?,
            }
        }
        history.restore_chain(&pool_log.database(database), &self.registers, (&self.cell, &Pool::new(pool)), from_marker, limit).await
    }
}

pub struct SealHistoryRead(DatabaseLog);

impl SealHistoryRead {
    pub fn address(&self) -> &DbRef { &self.0.db }

    pub async fn page(
        &self, history: &SealHistory, start: HistoryStart, through: Lsn, limit: usize,
    ) -> std::result::Result<Vec<SealedFrames>, HistoryError> {
        history.page(&self.0, start, through, limit).await
    }
}

pub fn keeper_refusal(error: Refusal) -> Anomaly { rtdb_log::log_error(error) }

pub struct SuspensionEvidence<'a> {
    pub database: [u8; 16],
    pub writer_epoch: u64,
    pub retry_key: &'a [u8],
    pub position: u64,
    pub fence_head_version: u64,
    pub time_micros: Option<i64>,
    pub frame_digest: Option<[u8; 32]>,
    pub sealed: Option<&'a [u8]>,
}

impl<'a> From<&'a Suspension> for SuspensionEvidence<'a> {
    fn from(suspension: &'a Suspension) -> Self {
        Self {
            database: *suspension.scope.database_id.0.as_bytes(), writer_epoch: suspension.scope.writer_epoch,
            retry_key: &suspension.retry_key, position: suspension.fence.position, time_micros: suspension.fence.time_micros,
            fence_head_version: suspension.fence_head_version,
            frame_digest: suspension.frame_digest, sealed: suspension.sealed.as_deref(),
        }
    }
}

pub struct ResumptionEvidence<'a> {
    pub suspension: SuspensionEvidence<'a>,
    pub retry_key: &'a [u8],
    pub position: u64,
    pub time_micros: Option<i64>,
    pub sealed: Option<&'a [u8]>,
}

impl<'a> From<&'a Resume> for ResumptionEvidence<'a> {
    fn from(resume: &'a Resume) -> Self {
        Self {
            suspension: (&resume.suspension).into(), retry_key: &resume.retry_key,
            position: resume.resumed.position, time_micros: resume.resumed.time_micros, sealed: resume.sealed.as_deref(),
        }
    }
}
