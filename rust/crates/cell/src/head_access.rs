use std::{sync::Arc, time::Duration};

use bijection_effects::Monotonic;

use logkeeper_contract::{Head, Lsn, NO_ROOT, Refusal, Versioned};
use rtdb_domain::placement::DbRef;
use rtdb_fold_persisted::durable_roots::{ColdRoot, StoredRoots};
use rtdb_unit_store::unit_store::UnitStore;
use rtdb_log::{DatabaseLog, FreshProbe, KeeperTime, ended::HeadEnd, head_annex::{ControlKind, HeadAnnex}, refusal::is_retired_unborn, restorable_floor::RestorableFloor, scoped_head::HeadObservation};
use rtdb_store::register::Cell;
use rtdb_database::serving::AttachmentAccess;
use rtdb_cell_due::due_store::DueStore;
use {rtdb_value::error::{Anomaly, Result}, rtdb_log::sealed_frame::SealedFrames};
use rtdb_history::{frame_header::FrameCoordinates, lineage::ForkBirthProof};
use rtdb_writer::DatabaseOpener;
use rtdb_value::{coord::{DatabaseId, Version}, timestamp::Timestamp};
use uuid::Uuid;

use crate::PoolLogs;
use rtdb_database::{delivery::cleared::Cleared, read_capture::CapturedHead, read_files::DatabaseFiles};
use crate::cut_views::{CutView, CutViews, HeadSelector};
use crate::head_evidence::{self, BindingRefusal, ConfirmedHead, NameGone};
use rtdb_pool_feed::{FeedChange, FeedStanding, PoolFeed, PoolFeedVerifier};
use rtdb_history::continuation::{Continuation, LiveWriter, continuation};
use rtdb_cell_records::standing::{Service, Standing};
use rtdb_head_look::told_end::hears_end;
use rtdb_cell_records::seal_history::{HistoryError, HistoryStart, SealHistory};

mod audience;
pub use audience::{AdmittedDatabase, FootprintAudience, ForkOpening};
pub mod ended;
mod fork_reservation;
use ended::{OwnHead, ReadThrough};
mod remote_idle_beacon;
pub use remote_idle_beacon::RemoteIdleBeacon;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod due_page;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod filter_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod head_access_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod head_access_w34_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod judge_step;
mod row_deadlines;
mod fired_databases;
pub use fired_databases::FiredDatabasePage;
mod listed_deadlines;
pub use listed_deadlines::{ListedDeadline, StandingDeadlines};
mod route_view;
pub use route_view::RouteViewFollower;
use route_view::RouteView;
mod footprint;
mod logical_census;
mod floors;
mod owner_archive;
pub use owner_archive::{ArchiveOwnerCertificate, ArchiveOwnerCut, ArchiveOwnerProof, LiveOwner, OwnerArchive};
pub use floors::{Incarnation, IncarnationFloor, IncarnationFloors, MAX_INCARNATIONS, MAX_RESTORE_TARGETS, Retirement};
pub use footprint::{FootprintBound, FootprintInventory, FootprintUnknown, RetainedFootprint};
pub use logical_census::{Census, CensusAt, CensusContents, CensusCut, CensusHead};
pub use row_deadlines::{
    ARMED_DEADLINE_SCAN, DatabaseFiredDues, FIRED_DEADLINE_SCAN, FiredDueGate, FiredDuePage, FiredRowDue, PendingDuesRead, PendingResume, PendingRowDues, PendingRowDuesError, PendingRowPosition, PendingScope, PendingWatermark, WakeupDebtRead,
};
pub use rtdb_cell_due::fired_dues::{FiredDatabasePosition, FiredDue, FiredDuePosition, FiredSelection, FiredTables};
pub use rtdb_cell_due::listing_step::SILENT_DATABASES;
pub use rtdb_cell_due::due_queue::{ArmedDeadlinePage, ArmedDeadlinePosition, ArmedDueGate, ArmedRowDeadline};
pub use rtdb_store::register::{Db, Pool};
pub use rtdb_fold_persisted::census::Totals;
pub use rtdb_row_deadlines::{EventTimer, NamedSlot, TimerId};

fn standing_feed_input(standing: &Standing) -> head_access_step::StandingFeedInput {
    match standing {
        Standing::Ended(_) => head_access_step::StandingFeedInput::Ended,
        Standing::Live { quarantine: Some(_), .. } => head_access_step::StandingFeedInput::Quarantined,
        Standing::Live { service, quarantine: None, .. } => match service {
            Service::Serving { .. } => head_access_step::StandingFeedInput::Serving,
            Service::Suspending { .. } | Service::Suspended { .. } => head_access_step::StandingFeedInput::SuspendingOrSuspended,
            Service::Resuming { .. } => head_access_step::StandingFeedInput::Resuming,
        },
    }
}

/// Opens the control section of a head without an End and supplies the lifecycle state the pool feed needs. How a database
/// ended comes from the End of its head alone ([`head_evidence::feed_end`]).
pub fn decode_feed_standing(bytes: &[u8]) -> Result<FeedStanding> {
    let input = standing_feed_input(&Standing::decode(bytes)?);
    let Some(tag) = head_access_step::feed_standing_kind(input) else {
        return Err(Anomaly::from_code(
            rtdb_cell_records::errors::STANDING_STEP, "A head without an End states that its database ended",
        ));
    };
    Ok(match tag {
        head_access_step::FeedStandingTag::Quarantined => FeedStanding::Quarantined,
        head_access_step::FeedStandingTag::Serving => FeedStanding::Serving,
        head_access_step::FeedStandingTag::Suspended => FeedStanding::Suspended,
        head_access_step::FeedStandingTag::Resuming => FeedStanding::Resuming,
    })
}

pub struct HeadAccess {
    registers: DueStore,
    logs: Arc<dyn PoolLogs>,
    pool_feed: Option<(Pool, Arc<PoolFeed>)>,
    cell: Cell,
    route_view: Arc<RouteView>,
    owner_time_seats: std::sync::OnceLock<std::sync::Weak<crate::lifecycle::seats::Seats>>,
    /// The databases this node follows, which the judgement of listed deadlines shares. Absent in a process with none.
    pool_reads: std::sync::OnceLock<std::sync::Weak<crate::pool_reads::PoolReads>>,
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

/// The retained-history reads of one pool: sealed changes, owner archives and row deadlines. Each opens its seat
/// through the pool's one cut-view opener, so it shares the floor, mask admission and `views-full` bound of every
/// other one-off read (`CutView` CV0, CV4).
pub struct SealedChangesReader {
    views: CutViews,
    idle_beacon: Option<Arc<dyn IdleBeacon>>,
}

/// Requests the single-log Home's idle time through the authenticated peer route. `None` where the writer marked none.
#[async_trait::async_trait]
pub trait IdleBeacon: Send + Sync {
    async fn request(&self, database: DatabaseId, through: Version) -> Result<Option<rtdb_writer::writer::IdleMark>>;
}

impl SealedChangesReader {
    pub fn new(views: CutViews) -> Self {
        Self { views, idle_beacon: None }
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
    pub pinned_floor: RestorableFloor,
}

impl SealedHold {
    /// The terminal head-register version the hold was confirmed at, which a cut view opens (`HeadSelector::Sealed`).
    pub(crate) fn into_head(self) -> Versioned<Head> { self.head }
}

pub struct SealedDatabase {
    head: CapturedHead,
    view: CutView,
    log: DatabaseLog,
    pinned_floor: RestorableFloor,
}

impl SealedDatabase {
    pub fn head(&self) -> &CapturedHead { &self.head }


    /// Clears an encoded page for delivery: it may have taken long enough for a new closure to overtake its read. The erase
    /// that refuses it is in `report`.
    pub async fn clear_family<T>(&self, report: &rtdb_typed::read::ReadReport, page: T) -> Result<Cleared<T>> {
        let basis = rtdb_database::read_progress::InflightBasis::of(&self.head);
        self.view.handle().clear_family(&basis, Some(report), page).await
    }

    pub fn files(&self) -> DatabaseFiles { self.view.handle().files() }

    pub fn read_tokens(&self) -> rtdb_database::read_tokens::ReadTokens { self.view.handle().read_tokens() }

    /// The latest row-fold cut the retained root serves to the adapter.
    pub fn terminal(&self) -> u64 { self.head.cut().basis.position() }

    pub fn pinned_floor(&self) -> RestorableFloor { self.pinned_floor }

    /// Conservative X-7 keeper clock uncertainty bounds (`policy_floor ∪ observed_clock_bounds`)
    /// governing this terminally sealed database's log handle.
    pub fn fleet_clock_bounds(&self) -> rtdb_value::lapse::ClockBounds {
        self.log.fleet_clock_bounds()
    }

    /// What opens the cut at version `position`: its frame, or this database's birth record in the history it began with.
    /// `None` when neither the archive nor the keepers hold the frame.
    pub async fn cut_opening(&self, position: u64) -> Result<Option<rtdb_writer::cut_evidence::CutOpening>> {
        self.view.handle().read_parked_cut_opening(position, &self.log).await
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Binding {
    pub database: AdmittedDatabase,
    pub name: Option<String>,
    pub pool: String,
    pub feed_key: Vec<u8>,
}

impl Binding {
    /// Of a `binding` that the audience check of its reader answered.
    fn admitted(binding: head_evidence::Binding) -> Self {
        Self { database: AdmittedDatabase::admitted(binding.db.0), name: binding.name, pool: binding.pool.to_string(), feed_key: binding.feed_key }
    }
}

/// A database's pool and RTDB's route generation for that placement.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct DatabaseRoute {
    pub pool: Pool,
    pub generation: rtdb_cell_records::records::RouteGeneration,
}

pub enum Served<T> {
    Current(T),
    /// The database left the pool read: the route's pool and generation.
    Moved { pool: Pool, route_generation: rtdb_cell_records::records::RouteGeneration },
    /// The database ended, as its End says, or it has no head.
    Gone(NameGone),
}

pub type ServingEpoch = Served<u64>;

/// Where a database's committed history stands at one round sent after the read began.
pub enum CommittedEnd {
    /// Every commit acknowledged before the read began lies at or below this position.
    At(Lsn),
    Ended { address: DbRef, observed: Box<HeadObservation> },
}

/// The line of the database whose head is `observed` ([`HeadAccess::version_line`]). `roots` holds the root objects of its pool.
pub(crate) async fn observed_line(
    log: &DatabaseLog, observed: &HeadObservation, roots: Option<&UnitStore>,
) -> Result<Option<FrameCoordinates>> {
    let birth = observed.birth(&log.db).map_err(keeper_refusal)?;
    let head_kind = match &observed.head.value {
        Head::Open { .. } => head_access_step::HeadLineKind::Hot,
        Head::Sealed { .. } => head_access_step::HeadLineKind::Cold,
        Head::Ended { cut, .. } if cut.opaque_root_digest == NO_ROOT => head_access_step::HeadLineKind::EndWithoutRoot,
        Head::Ended { .. } => head_access_step::HeadLineKind::EndWithRoot,
    };
    match (head_access_step::observed_line_source(birth.is_some(), head_kind), birth, &observed.head.value) {
        (head_access_step::ObservedLineSource::SignedBirth, Some(birth), _) => birth.version_line(log.facts()).map(Some),
        (head_access_step::ObservedLineSource::FirstFrame, _, Head::Open { genesis, .. }) => log.first_frame_line(genesis).await,
        (head_access_step::ObservedLineSource::DecodeRoot, ..) => {
            let roots = roots.ok_or_else(|| Anomaly::from_code(
                rtdb_erasure::errors::SEAL_UNAVAILABLE, "The root that the database was born on is not readable here",
            ))?;
            let image = StoredRoots(roots).image_of_head(&log.db, &observed.head).await?
                .ok_or_else(|| keeper_refusal(Refusal::Corrupted))?;
            birth_root_line(&image.decode()?).map(Some)
        }
        _ => Ok(None),
    }
}

fn birth_root_line(root: &ColdRoot) -> Result<FrameCoordinates> {
    match root {
        ColdRoot::Imported(imported) => FrameCoordinates::aligned_at(Lsn(0), imported.birth_version()),
        ColdRoot::Fork(fork) => fork.line(),
        ColdRoot::Empty { .. } => Ok(FrameCoordinates::default()),
        // A flushed root follows a commit, whose writer put the birth into the head first.
        ColdRoot::Root(_) => Err(keeper_refusal(Refusal::Unreachable)),
    }
}

impl HeadAccess {
    pub fn new(
        registers: DueStore,
        logs: Arc<dyn PoolLogs>,
        pool_feed: Option<(Pool, Arc<PoolFeed>)>,
        cell: Cell,
    ) -> Self {
        Self { registers, logs, pool_feed, cell, route_view: Arc::default(),
            owner_time_seats: std::sync::OnceLock::new(), pool_reads: std::sync::OnceLock::new() }
    }

    pub fn cell(&self) -> &str { self.cell.as_str() }

    pub async fn swap_fence_lineage(
        &self, namespace: rtdb_typed::fence::FenceNamespace, proposal: &rtdb_cell_records::fences::FenceLineageProposal,
        database: &rtdb_database::serving::HostedDatabase,
    ) -> Result<rtdb_cell_records::fences::FenceLineageSwap> {
        let units = database.files().engine_files().object_store();
        rtdb_cell_records::fences::FenceLineages::new(self.registers.directory().shared().objects().clone(), self.cell.clone())
            .swap(namespace, proposal, rtdb_cell_records::fences::FenceSwapAuthority::Installation(units.as_ref())).await
    }

    /// Refuses once another region replaced this cell, or may have (`PoolLog::require_region`). A caller asks after it read
    /// what it confirms, for a caller of its own that goes on sending what it holds on that confirmation.
    pub async fn confirm_region(&self, pool: &str) -> Result<()> {
        self.logs.of(&Pool::new(pool)).await?.require_region().map(drop)
    }

    async fn enrollment_disposed(&self, records: &rtdb_cell_records::records::ControlRecords, db: Db) -> Result<bool> {
        use rtdb_log::ended::LogEnded;
        use rtdb_value::error::{IncorrectKind, Kind};

        let Some(route) = records.read_route(&self.cell, db).await? else {
            return Ok(self.registers.directory().shared().terminals().terminal_dropped(&self.cell, db).await?.is_some());
        };
        let head = match self.logs.of(&route.value.pool).await?.database(db.0).head().await {
            Ok(head) => head,
            Err(Refusal::NotFound) => return Ok(false),
            Err(error) => return Err(keeper_refusal(error)),
        };
        let read = LogEnded::read(self.registers.directory().shared(), &self.cell, db.0, &head).await;
        let is_not_ended = read.as_ref().is_err_and(|error| error.is(&Kind::Incorrect(IncorrectKind::NotEnded)));
        match (head_access_step::enrollment_head_verdict(read.is_ok(), is_not_ended), read) {
            (head_access_step::EnrollmentHeadVerdict::Disposed, _) => Ok(true),
            (head_access_step::EnrollmentHeadVerdict::NotDisposed, _) => Ok(false),
            (head_access_step::EnrollmentHeadVerdict::PropagateError, Err(error)) => Err(error),
            (head_access_step::EnrollmentHeadVerdict::PropagateError, Ok(_)) => Ok(true),
        }
    }

    pub async fn fence_enrollments(
        &self, namespace: rtdb_typed::fence::FenceNamespace, after: Option<rtdb_cell_records::fences::FenceEnrollment>, limit: usize,
    ) -> Result<Vec<rtdb_cell_records::fences::FenceEnrollmentStatus>> {
        use rtdb_cell_records::fences::{FenceEnrollmentStatus, FenceEnrollments};

        let records = self.registers.control_records();
        let directory = FenceEnrollments::new(records.store().clone(), self.cell.clone());
        let entries = directory.list(namespace, after, limit).await?;
        let mut statuses = Vec::with_capacity(entries.len());
        for enrollment in entries {
            let db = Db(enrollment.database.uuid());
            let name = records.binding(&self.cell, db).await?.and_then(|binding| binding.birth.name);
            let disposed = self.enrollment_disposed(&records, db).await?;
            statuses.push(FenceEnrollmentStatus { enrollment, name, disposed });
        }
        Ok(statuses)
    }

    fn classify_judged_head(head: &std::result::Result<Versioned<Head>, Refusal>) -> head_access_step::JudgedHeadOutcome {
        let is_end = head.as_ref().is_ok_and(|head| matches!(head.value, Head::Ended { .. }));
        let retired_unborn = head.as_ref().is_err_and(is_retired_unborn);
        let is_not_found = matches!(head, Err(Refusal::NotFound));
        head_access_step::judged_head_outcome(head.is_ok(), is_end, retired_unborn, is_not_found)
    }

    async fn judged_head_refusal<T>(
        &self,
        records: &rtdb_cell_records::records::ControlRecords,
        db: Db,
        pool: &Pool,
        told: std::result::Result<T, BindingRefusal>,
    ) -> Result<std::result::Result<T, BindingRefusal>> {
        let head = self.logs.of(pool).await?.database(db.0).head().await;
        match (Self::classify_judged_head(&head), head) {
            (head_access_step::JudgedHeadOutcome::ReadEnded, Ok(head)) => {
                Ok(Err(BindingRefusal::Gone(head_evidence::ended(records, &self.cell, db, &head).await?)))
            }
            (head_access_step::JudgedHeadOutcome::Unknown, _) => Ok(Err(BindingRefusal::Gone(NameGone::Unknown))),
            (head_access_step::JudgedHeadOutcome::KeepTold, _) => Ok(told),
            (head_access_step::JudgedHeadOutcome::PropagateError, Err(error)) => Err(keeper_refusal(error)),
            (_, _) => Ok(told),
        }
    }

    /// `told` with the End of `db`, where only its head tells of it. A birth record can stand long after the End, so a caller
    /// who is told to ask again learns from the head that the wait has an end.
    async fn judged<T>(
        &self, db: Db, told: std::result::Result<T, BindingRefusal>,
    ) -> Result<std::result::Result<T, BindingRefusal>> {
        if !matches!(told, Err(BindingRefusal::Gone(NameGone::UnderWay))) { return Ok(told); }
        let records = self.registers.control_records();
        let Some(birth) = records.named(&self.cell, db).await?.map(|birth| birth.value) else {
            return Ok(Err(BindingRefusal::Gone(NameGone::Unknown)));
        };
        let pool = match records.read_route(&self.cell, db).await? {
            Some(route) => Some(route.value.pool),
            None => birth.fork_reservation_pool.or(birth.provisioned.map(|reserved| reserved.pool)),
        };
        let Some(pool) = pool else { return Ok(told) };
        self.judged_head_refusal(&records, db, &pool, told).await
    }

    pub async fn binding(
        &self, database: Uuid, user: Option<rtdb_domain::tenant::TenantMember<'_>>, may_read: impl FnOnce(Option<&str>) -> Result<bool>,
    ) -> Result<std::result::Result<Binding, BindingRefusal>> {
        let told = head_evidence::binding(self.registers.directory(), &self.cell, Db(database), user, may_read).await?;
        Ok(self.judged(Db(database), told).await?.map(Binding::admitted))
    }

    /// The published logical database of an owner feed, with its route generation from the same directory read.
    pub async fn owner_feed_binding(
        &self, database: Uuid, user: Option<rtdb_domain::tenant::TenantMember<'_>>, name: Option<&str>,
    ) -> Result<std::result::Result<(Binding, rtdb_cell_records::records::RouteGeneration), BindingRefusal>> {
        let told = head_evidence::binding(self.registers.directory(), &self.cell, Db(database), user, |bound| {
            let name_eq = matches!((bound, name), (Some(bound), Some(expected)) if bound == expected);
            Ok(head_access_step::owner_feed_name_matches(bound.is_some(), name.is_some(), name_eq))
        }).await?;
        Ok(self.judged(Db(database), told).await?.map(|binding| {
            let generation = binding.route_generation;
            (Binding::admitted(binding), generation)
        }))
    }

    /// How `database` ended, for the holder of a grant. While its birth record stands, the end is read from its own head, for
    /// a caller whom the birth admits and whose grant `covers` its pool and the key it was born with. The pool is that of the
    /// route, or that of the head where a lost database has no route any more. Disposal keeps
    /// the pool and digests of the audience and of that key, and they are judged in the same way. A digest of the key can
    /// only be compared, so the caller names the key too (`named_key`). It admits nobody by itself: it is the id wherever
    /// the creator named none.
    /// `None` tells nothing: the database was never born, it is closed to the caller, it has not ended, its head names no
    /// end, or its end was recorded before the audience was kept.
    pub async fn told_end(
        &self, database: Uuid, member: Option<rtdb_domain::tenant::TenantMember<'_>>,
        covers: impl Fn(&Pool, &[u8]) -> Result<bool>, named_key: Option<&[u8]>,
    ) -> Result<Option<NameGone>> {
        let db = Db(database);
        let records = self.registers.control_records();
        let named = records.binding(&self.cell, db).await?;
        if named.as_ref().is_some_and(|named| named.access.is_hidden() || !named.access.admits(member)) { return Ok(None); }
        let through = match &named {
            Some(named) => self.read_through(&records, db, &named.birth).await?,
            None => None,
        };
        let (Some(named), Some(through)) = (named, through) else {
            return self.disposed_end(&records, db, member, covers, named_key).await;
        };
        let birth_key = rtdb_log::feed_key::at_birth(&named.birth.feed_key, database);
        self.headed_end(&records, db, birth_key, through, covers).await
    }

    /// [`Self::told_end`] from what the disposal kept, where no birth record stands or no pool is known.
    async fn disposed_end(
        &self, records: &rtdb_cell_records::records::ControlRecords, db: Db, member: Option<rtdb_domain::tenant::TenantMember<'_>>,
        covers: impl Fn(&Pool, &[u8]) -> Result<bool>, named_key: Option<&[u8]>,
    ) -> Result<Option<NameGone>> {
        let Some(birth_key) = named_key else { return Ok(None) };
        if let Some(ended) = records.ended(&self.cell, db).await? {
            let realm = rtdb_domain::names::CellName::try_from(self.cell.to_string())?;
            let covered = match &ended.access {
                Some(access) => covers(&access.pool, birth_key)?,
                None => false,
            };
            let heard = hears_end(ended.was_born_with(db, birth_key), ended.audience(db, &realm, member), covered);
            return Ok(heard.then(|| NameGone::of_end(db, &ended.end)));
        }
        Ok(None)
    }

    /// [`Self::told_end`] from the head that `through` leads to, for a caller whom the birth admits.
    async fn headed_end(
        &self, records: &rtdb_cell_records::records::ControlRecords, db: Db, birth_key: Vec<u8>, through: ReadThrough,
        covers: impl Fn(&Pool, &[u8]) -> Result<bool>,
    ) -> Result<Option<NameGone>> {
        if matches!(&through, ReadThrough::Route(pool) if !covers(pool, &birth_key)?) { return Ok(None); }
        let settled = match self.own_head(db, through.pool()).await {
            Ok(OwnHead::Settled(settled)) => settled,
            Ok(OwnHead::Absent | OwnHead::Unborn) => return Ok(None),
            Err(error) => return head_access_w34_step::tell_failure(covers(through.pool(), &birth_key)?, error),
        };
        if matches!(through, ReadThrough::Domain(_)) && !covers(&settled.pool, &birth_key)? { return Ok(None); }
        let end = head_evidence::database_end(records, &self.cell, db, &settled.head).await?;
        Ok(end.map(|end| NameGone::of_end(db, &end)))
    }

    /// Where a database lives (round 51 S2): its pool and generation, read from `route/<cell>/<db>` and confirmed
    /// against that pool's name, with the database's birth feed key for a capability's rights. Any node of the cell
    /// answers it; it wakes nothing and reads no log. A move whose route has not been rebound yet is
    /// `rtdb.multi/move-in-flight`, for a caller whose grant `covers` the route's pool and the birth key. Any other caller is
    /// `Unauthorized` before that.
    pub async fn route(
        &self, database: Uuid, admits: impl FnOnce(&AttachmentAccess) -> bool, may_read: impl FnOnce(Option<&str>) -> Result<bool>,
        covers: impl FnOnce(&Pool, &[u8]) -> Result<bool>,
    ) -> Result<std::result::Result<(Vec<u8>, DatabaseRoute), BindingRefusal>> {
        let told = head_evidence::binding_for(self.registers.directory(), &self.cell, Db(database), admits, may_read, covers).await?;
        Ok(self.judged(Db(database), told).await?.map(|binding| {
            let birth_key = rtdb_log::feed_key::at_birth(&binding.feed_key, database);
            (birth_key, DatabaseRoute { pool: binding.pool, generation: binding.route_generation })
        }))
    }

    pub fn route_view_follower(&self) -> RouteViewFollower {
        RouteViewFollower {
            records: self.registers.control_records(),
            cell: self.cell.clone(),
            view: Arc::clone(&self.route_view),
        }
    }


    /// Replay from durable storage once. A caught-up read parks on the node's shared route view.
    pub async fn route_changes(
        &self, pool: &Pool, after: rtdb_cell_records::records::RoutePosition, limit: usize, clock: &dyn Monotonic, wait: Duration,
    ) -> Result<rtdb_cell_records::records::RouteChanges> {
        let deadline = clock.now() + wait;
        let changes = self.registers.control_records().route_changes(&self.cell, pool, after, limit).await?;
        let is_empty_page = matches!(&changes, rtdb_cell_records::records::RouteChanges::Page(entries) if entries.is_empty());
        if head_access_step::route_changes_should_hold(clock.now() < deadline, is_empty_page) {
            return self.route_view.hold(pool, after, limit, clock, deadline).await;
        }
        Ok(changes)
    }

    /// One page of the cell's route register; the first page (`start` absent) settles the journal's tip first.
    pub async fn route_snapshot(
        &self, pool: &Pool, start: Option<(rtdb_cell_records::records::RoutePosition, String)>, limit: usize,
    ) -> Result<rtdb_cell_records::records::RouteSnapshot> {
        self.registers.control_records().route_snapshot(&self.cell, pool, start, limit).await
    }

    /// Authorizes a read of a sealed database, including after a drop during its retention hold,
    /// using the database's original pool and name recorded with its settled terminal decision.
    pub async fn sealed_binding(
        &self, database: Uuid, user: Option<rtdb_domain::tenant::TenantMember<'_>>, may_read: impl FnOnce(Option<&str>) -> Result<bool>,
    ) -> Result<std::result::Result<Binding, BindingRefusal>> {
        let db = Db(database);
        let records = self.registers.control_records();
        let named = match head_evidence::admitted_birth(&records, &self.cell, db, |access| access.admits(user), may_read).await? {
            Ok(named) => named,
            Err(refusal) => return Ok(Err(refusal)),
        };
        let terminal = self.registers.directory().shared().terminals().terminal(&self.cell, db).await?;
        let has_replay = terminal.as_ref().is_some_and(|terminal| terminal.value.record.replay().is_some());
        if let Some(terminal) = terminal
            && head_access_step::sealed_binding_uses_terminal(true, has_replay)
        {
            return Ok(Ok(Binding {
                database: AdmittedDatabase::admitted(database), name: named.name, pool: terminal.value.pool.to_string(), feed_key: named.feed_key,
            }));
        }
        let told = head_evidence::routed_binding(&records, &self.cell, db, named, |_, _| Ok(true)).await?;
        Ok(self.judged(db, told).await?.map(Binding::admitted))
    }

    /// Refuses a quarantined database. The record of the quarantine stands until the disposal, so a database that was dropped or
    /// lost under it passes, and the caller tells the end from the head.
    async fn require_unquarantined(&self, pool: &Pool, db: Db) -> Result<()> {
        let Err(quarantined) = self.registers.control_records().require_clear_quarantine(&self.cell, db).await else { return Ok(()) };
        let Ok(logs) = self.logs.of(pool).await else { return Err(quarantined) };
        // A head or an End that cannot be read excuses nothing.
        let Ok(head) = logs.database(db.0).head().await else { return Err(quarantined) };
        let Ok(end) = head_evidence::feed_end(&head) else { return Err(quarantined) };
        let is_lost = matches!(end, Some(HeadEnd::Lost { .. }));
        let is_drop = matches!(end, Some(HeadEnd::Dropped));
        if head_access_step::quarantine_end_excuses(is_lost, is_drop) {
            Ok(())
        } else {
            Err(quarantined)
        }
    }

    /// Confirms that `database` is terminally sealed with a retained closing root and an active
    /// keeper-witnessed retention hold, returning its terminal cut and frozen restorable floor.
    pub async fn confirm_sealed_hold(
        &self, reader: &SealedChangesReader, pool: &str, database: AdmittedDatabase,
    ) -> std::result::Result<SealedHold, SealedChangesError> {
        let database = database.uuid();
        if reader.views.pool().as_str() != pool {
            return Err(SealedChangesError::Read(keeper_refusal(Refusal::Unreachable)));
        }
        let db = Db(database);
        self.require_unquarantined(reader.views.pool(), db).await?;
        if reader.views.opener().disposed(database).await? {
            return Err(SealedChangesError::Disposed);
        }
        let log = self.logs.of(reader.views.pool()).await?.database(database);
        let head = self.head_in_pool(reader.views.pool(), &log, db).await?;
        self.require_sealed_end(db, &head).await?;
        self.standing_hold(reader, log, db, head).await
    }

    /// The checked head of `db`, which `pool` still holds.
    async fn head_in_pool(
        &self, pool: &Pool, log: &DatabaseLog, db: Db,
    ) -> std::result::Result<Versioned<Head>, SealedChangesError> {
        let head = match log.head().await {
            Ok(head) => head,
            Err(Refusal::NotFound) => {
                return Err(SealedChangesError::Gone(head_evidence::headless(&self.registers.control_records(), &self.cell, db).await?));
            }
            Err(error) => return Err(SealedChangesError::Read(keeper_refusal(error))),
        };
        log.check_head(&head.value).map_err(keeper_refusal)?;
        if !log.holds_pool(&head) {
                return Err(SealedChangesError::Gone(
                    match self.registers.control_records().departure(&self.cell, pool, db, &head).await? {
                        rtdb_cell_records::records::Departure::Moved(route) => {
                            NameGone::Moved { pool: route.pool, route_generation: route.generation }
                        }
                        rtdb_cell_records::records::Departure::Gone => {
                            head_evidence::ended(&self.registers.control_records(), &self.cell, db, &head).await?
                        }
                    },
                ));
        }
        Ok(head)
    }

    /// Refuses a head that is no terminal End with its closing root.
    async fn require_sealed_end(&self, db: Db, head: &Versioned<Head>) -> std::result::Result<(), SealedChangesError> {
        match head_evidence::feed_end(head)? {
            None => return Err(SealedChangesError::NotSealed),
            Some(HeadEnd::Lost { .. }) => {
                let gone = head_evidence::ended(&self.registers.control_records(), &self.cell, db, head).await?;
                return Err(SealedChangesError::Gone(gone));
            }
            Some(HeadEnd::Dropped) => return Err(SealedChangesError::Gone(NameGone::Dropped)),
            Some(HeadEnd::Decided(_) | HeadEnd::Split { .. }) => {}
        }
        if head.value.cut().is_none_or(|cut| cut.opaque_root_digest == NO_ROOT) { return Err(SealedChangesError::Disposed); }
        Ok(())
    }

    /// The hold of a sealed `head`, while its terminal evidence retains it by keeper time. A disposal can begin meanwhile.
    async fn standing_hold(
        &self, reader: &SealedChangesReader, log: DatabaseLog, db: Db, head: Versioned<Head>,
    ) -> std::result::Result<SealedHold, SealedChangesError> {
        let database = db.0;
        let Some(evidence) = crate::lifecycle::pool_heads::open_sealed_terminal(&log, db, &head).await? else {
            return Err(SealedChangesError::NotSealed);
        };
        let Some(retain_until) = evidence.retain_until_micros.map(Timestamp) else {
            return Err(SealedChangesError::HoldExpired);
        };
        let now = KeeperTime::new(&log).witness().await?;
        if rtdb_value::lapse::lapsed(retain_until, Some(now.witnessed_lower())) {
            return Err(SealedChangesError::HoldExpired);
        }
        if reader.views.opener().disposed(database).await? {
            return Err(SealedChangesError::Disposed);
        }
        let pinned_floor = RestorableFloor::from_head(&head).map_err(keeper_refusal)?;
        Ok(SealedHold { head, pinned_floor })
    }

    /// Opens a terminally sealed database within its retention hold, read-only, for changes inspection and typed
    /// snapshot reads from its pinned floor through its terminal cut, refreshing all lineage erase and custody
    /// revocation masks afresh.
    pub async fn open_sealed_changes(
        &self, reader: &SealedChangesReader, pool: &str, database: AdmittedDatabase,
    ) -> std::result::Result<SealedDatabase, SealedChangesError> {
        let hold = self.confirm_sealed_hold(reader, pool, database).await?;
        let database = database.uuid();
        let log = self.logs.of(reader.views.pool()).await?.database(database);
        let mut pinned_floor = hold.pinned_floor;
        let view = reader.views.open_cut_view(DatabaseId::from(database), HeadSelector::Sealed(hold)).await?;
        let head = view.admission().mask(&view.handle().applied_head().await?);
        let position = view.admission().floor_in_force();
        if position > pinned_floor.position {
            pinned_floor = RestorableFloor { position, time_micros: None };
        }
        Ok(SealedDatabase { head, view, log, pinned_floor })
    }

    /// Checks pin expiry against a fresh keeper witness for a passive archive read.
    pub async fn feed_pin_witness(&self, pool: &str, database: Uuid) -> Result<rtdb_value::lapse::WitnessedLower> {
        let log = self.logs.of(&Pool::new(pool)).await?.database(database);
        Ok(KeeperTime::new(&log).witness().await?.witnessed_lower())
    }

    /// A fresh keeper witness `(floor, ceiling)` of a database's log, µs, for a routed answer that an archive gives.
    pub async fn archive_round(&self, pool: &str, database: Uuid) -> Result<(i64, i64)> {
        let log = self.logs.of(&Pool::new(pool)).await?.database(database);
        let now = KeeperTime::new(&log).witness().await?;
        Ok((now.lower().0, now.upper().0))
    }

    pub fn install_owner_time_seats(&self, seats: &Arc<crate::lifecycle::seats::Seats>) {
        let _ = self.owner_time_seats.set(Arc::downgrade(seats));
    }

    pub fn install_pool_reads(&self, reads: &Arc<crate::pool_reads::PoolReads>) {
        let _ = self.pool_reads.set(Arc::downgrade(reads));
    }

    /// Requests a time witness from the seated Home of an admitted owner read.
    pub async fn advance_idle_owner_time(
        &self, pool: &str, archive: &OwnerArchive, after: Version, through: Version,
    ) -> Result<bool> {
        if !head_access_step::idle_request(
            archive.terminal, archive.home.cut().basis.version().0, after.0, archive.applied.0, through.0,
        ) {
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
        if !matches!(observed.value, Head::Open { .. }) {
            return Ok(false);
        }
        let mark = beacon.request(DatabaseId::from(database), through).await?;
        Ok(head_access_step::idle_advance(archive.applied.0, mark.map(|mark| mark.at.0)))
    }

    /// Opens an owner archive without waking Home or taking either writer seat.
    pub async fn open_owner_archive(
        &self, reader: &SealedChangesReader, pool: &str, database: AdmittedDatabase,
    ) -> std::result::Result<OwnerArchive, SealedChangesError> {
        if reader.views.pool().as_str() != pool { return Err(keeper_refusal(Refusal::Unreachable).into()); }
        self.open_owner_feed_archive(reader, pool, database).await
    }

    /// Opens the logical database's placement and proof history across its authorized pool.
    /// The caller checks the route and only serves rows from an owner whose installed head is in this pool.
    pub async fn open_owner_feed_archive(
        &self, reader: &SealedChangesReader, home_pool: &str, admitted: AdmittedDatabase,
    ) -> std::result::Result<OwnerArchive, SealedChangesError> {
        let database = admitted.uuid();
        self.require_unquarantined(&Pool::new(home_pool), Db(database)).await?;
        if reader.views.opener().disposed(database).await? { return Err(SealedChangesError::Disposed); }
        let log = self.logs.of(&Pool::new(home_pool)).await?.database(database);
        let observed = log.head().await.map_err(keeper_refusal)?;
        log.check_head(&observed.value).map_err(keeper_refusal)?;
        let terminal = matches!(observed.value, Head::Ended { .. });
        let db_id = DatabaseId::from(database);
        let (view, mut floor) = if terminal {
            let hold = self.confirm_sealed_hold(reader, home_pool, admitted).await?;
            let floor = hold.pinned_floor;
            (reader.views.open_cut_view(db_id, HeadSelector::Sealed(hold)).await?, floor)
        } else {
            let floor = RestorableFloor::from_head(&observed).map_err(keeper_refusal)?;
            let home = Pool::new(home_pool);
            let views = reader.views.in_pool(home.clone(), self.logs.of(&home).await?);
            (views.open_cut_view(db_id, HeadSelector::Observed(observed.clone())).await?, floor)
        };
        let position = view.admission().floor_in_force();
        if head_access_step::archive_floor_raises(position, floor.position) {
            floor = RestorableFloor { position, time_micros: None };
        }
        let home = view.handle().applied_head().await?;
        let applied = home.applied_version();
        let home = view.admission().mask(&home);
        let source = reader.views.opener().archive_source(database).await?;
        let archive = rtdb_writer::cut_evidence::HomeArchive::new(log, source);
        Ok(OwnerArchive {
            home, home_pool: Pool::new(home_pool), applied, view, opener: reader.views.opener().clone(),
            archive, floor, terminal,
            idle_beacon: reader.idle_beacon.clone(),
        })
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

    /// What is told of `database`, which has a route to `pool`, to a caller who may read `name`, where that name has no
    /// birth generation for it. `published` is the name it was born with. Only its End tells how it ended. A name that never
    /// belonged to it tells what an unknown database is told.
    pub async fn unnamed(&self, name: &str, published: Option<&str>, pool: &str, database: Uuid) -> Result<NameGone> {
        let (db, pool) = (Db(database), Pool::new(pool));
        let records = self.registers.control_records();
        let state = records.name(&pool, name).await?.map(|observed| observed.value);
        let state_matches = state.as_ref().is_some_and(|state| state.database() == db);
        if !head_access_step::unnamed_belongs_to_database(published == Some(name), state_matches) {
            return Ok(NameGone::Unknown);
        }
        match self.logs.of(&pool).await?.database(database).head().await {
            Ok(head) if matches!(head.value, Head::Ended { .. }) =>
                return head_evidence::ended(&records, &self.cell, db, &head).await,
            Ok(_) | Err(Refusal::NotFound) => {}
            Err(error) if is_retired_unborn(&error) => return Ok(NameGone::Unknown),
            Err(error) => return Err(keeper_refusal(error)),
        }
        Ok(head_evidence::told_by_name(db, state.as_ref()))
    }

    pub async fn read(&self, pool: &str, database: AdmittedDatabase, writer_epoch: Option<u64>, history: Option<&SealHistory>) -> Result<ConfirmedHead> {
        head_evidence::read(self.logs.as_ref(), self.registers.directory(), &self.cell, &Pool::new(pool), Db(database.uuid()), writer_epoch, history).await
    }

    /// The committed end by the one reader rule. A cached or registered Open head names only its segment's start.
    pub async fn committed_end(&self, pool: &str, database: Uuid) -> Result<CommittedEnd> {
        let logs = self.logs.of(&Pool::new(pool)).await?;
        let log = logs.database(database);
        let address = log.db.clone();
        match FreshProbe::new(log).cut().await {
            Ok(cut) => Ok(CommittedEnd::At(cut.position())),
            // An End is final, so an observation after the refused round still names it.
            Err(error) => {
                let observed = head_evidence::observe(&logs, Db(database)).await?;
                if matches!(observed.head.value, Head::Ended { .. }) {
                    Ok(CommittedEnd::Ended { address, observed: Box::new(observed) })
                } else {
                    Err(error)
                }
            }
        }
    }

    pub async fn open_fork_filter(
        &self, reader: &ForkFilterReader, pool: &str, child: ForkOpening, writer_epoch: Option<u64>,
    ) -> Result<Option<ForkBirthProof>> {
        let database = child.uuid();
        if reader.pool.as_str() != pool { return Err(keeper_refusal(Refusal::Unreachable)); }
        let db = Db(database);
        self.require_unquarantined(&reader.pool, db).await?;
        let pool = self.logs.of(&reader.pool).await?;
        let opening = reader.opener.record_keys().open_fork_filter(&pool.database(database)).await?;
        let current = head_evidence::observe(&pool, db).await?;
        match filter_step::filter_head(matches!(current.head.value, Head::Ended { .. }), pool.database(database).holds_pool(&current.head)) {
            filter_step::FilterHead::Opens => {}
            filter_step::FilterHead::Ended => return Err(Anomaly::ended()),
            filter_step::FilterHead::Elsewhere => return Err(keeper_refusal(Refusal::NotInScope)),
        }
        if let Some(epoch) = writer_epoch {
            head_evidence::require_scope(&pool, db, &current, epoch).await?;
        }
        Ok(opening)
    }

    pub async fn serving_epoch(&self, pool: &str, database: AdmittedDatabase) -> Result<ServingEpoch> {
        self.served(pool, database, |_, observed, _| Ok(observed.writer_epoch.0)).await
    }

    /// Whether the writer that serves `database` continues the one of `asked`, in the incarnation that the restore at
    /// `restored_at` opened (`None` is the birth), with the epoch that serves. One observation of the head answers it all.
    pub async fn writer_continuation(
        &self, pool: &str, database: AdmittedDatabase, asked: u64, restored_at: Option<u64>,
    ) -> Result<Served<(u64, Continuation)>> {
        self.served(pool, database, |log, observed, standing| {
            let live = LiveWriter {
                epoch: observed.writer_epoch.0, retired_through: standing.writer_admission().retired_through(),
                restored_at: observed.last_restore(&log.db)?.map(|restore| restore.marker_position().0),
            };
            Ok((live.epoch, continuation(asked, restored_at, live)))
        }).await
    }

    /// Reads one head and answers `read` of it if the database serves here.
    async fn served<T>(
        &self, pool: &str, database: AdmittedDatabase,
        read: impl FnOnce(&DatabaseLog, &HeadObservation, &Standing) -> Result<T>,
    ) -> Result<Served<T>> {
        let database = database.uuid();
        let log = self.logs.of(&Pool::new(pool)).await?.database(database);
        let observed = match log.observe_head().await {
            Ok(observed) => observed,
            Err(Refusal::NotFound) => return Ok(Served::Gone(
                head_evidence::headless(&self.registers.control_records(), &self.cell, Db(database)).await?,
            )),
            Err(error) => return Err(keeper_refusal(error)),
        };
        let (head, epoch) = (&observed.head, observed.writer_epoch);
        log.check_head(&head.value).map_err(keeper_refusal)?;
        log.require_not_moving(head).await.map_err(keeper_refusal)?;
        if !log.holds_pool(head) {
            return Ok(
                match self.registers.control_records().departure(&self.cell, &Pool::new(pool), Db(database), head).await? {
                    rtdb_cell_records::records::Departure::Moved(route) => {
                        Served::Moved { pool: route.pool, route_generation: route.generation }
                    }
                    rtdb_cell_records::records::Departure::Gone => Served::Gone(
                        head_evidence::ended(&self.registers.control_records(), &self.cell, Db(database), head).await?,
                    ),
                }
            );
        }
        Ok(match &head.value {
            Head::Ended { .. } => Served::Gone(
                head_evidence::ended(&self.registers.control_records(), &self.cell, Db(database), head).await?,
            ),
            Head::Open { .. } | Head::Sealed { .. } => {
                let standing = Standing::read_live(&log, head).await?;
                standing.require_reader_scope(&log.db, epoch, epoch.0)?;
                Served::Current(read(&log, &observed, &standing)?)
            }
        })
    }

    /// The lineage policy recorded with the database's birth.
    pub async fn lineage_policy(&self, database: AdmittedDatabase) -> Result<rtdb_history::lineage::LineagePolicy> {
        self.registers.control_records().lineage_policy(&self.cell, Db(database.uuid())).await
    }

    /// The database's recorded lineage policy and audience, with its published signed birth.
    /// A birth that signs another lineage policy, statement, audience or database is refused.
    pub async fn signed_binding(
        &self, pool: &str, database: AdmittedDatabase,
    ) -> Result<(rtdb_cell_records::records::DatabaseBinding, Option<rtdb_log::sealed_frame::SealedBirth>)> {
        let database = database.uuid();
        let db = Db(database);
        let binding = self.registers.control_records().binding(&self.cell, db).await?.ok_or_else(|| Anomaly::from_code(
            rtdb_cell_records::errors::LINEAGE_POLICY_UNRECORDED, format!("{db} has no birth record"),
        ))?;
        let terms = binding.terms(db)?.signed(binding.birth.seed(db)?.salt());
        let log = self.logs.of(&Pool::new(pool)).await?.database(database);
        let birth = match log.scoped_heads() {
            Some(heads) => heads.birth(&log.db).await.map_err(keeper_refusal)?,
            None => None,
        };
        if let Some(signed) = &birth {
            let opened = signed.opened_birth(&rtdb_history::frame_facts::AlignedFacts)?;
            let writer_ok = signed.witness.genesis.verify_kept_writer_binding(log.verifier.as_ref());
            if !head_access_step::signed_binding_terms_valid(
                opened.lineage_policy() == binding.birth.lineage_policy,
                opened.terms() == terms,
                writer_ok,
            ) {
                return Err(keeper_refusal(Refusal::Corrupted));
            }
        }
        Ok((binding, birth))
    }

    pub fn pool_feed(&self, pool: &str) -> Option<&Arc<PoolFeed>> {
        let own_feed = self.pool_feed.as_ref();
        let same_pool = own_feed.is_some_and(|(own, _)| own.as_str() == pool);
        if head_access_step::pool_feed_matches_pool(own_feed.is_some(), same_pool) {
            own_feed.map(|(_, feed)| feed)
        } else {
            None
        }
    }

    pub async fn feed_verifier(&self, pool: &str) -> Result<Option<PoolFeedVerifier>> {
        if self.pool_feed(pool).is_none() {
            return Ok(None);
        }
        Ok(Some(PoolFeedVerifier::new(self.logs.of(&Pool::new(pool)).await?)))
    }

    async fn feed_head_key_and_seal(
        &self,
        log: &DatabaseLog,
        database: Uuid,
        observed: &HeadObservation,
    ) -> Result<Option<(Vec<u8>, Option<(Arc<logkeeper_contract::SegmentGenesis>, logkeeper_contract::BatchSeal)>)>> {
        match &observed.head.value {
            Head::Open { genesis, .. } => {
                let seal = log.latest_seal_from(observed).await.map_err(keeper_refusal)?;
                Ok(Some((genesis.feed_key.as_bytes().to_vec(), seal.map(|seal| (Arc::new(genesis.clone()), seal)))))
            }
            Head::Sealed { .. } | Head::Ended { .. } => Ok(self.birth_feed_key(database).await?.map(|key| (key, None))),
        }
    }

    fn feed_head_standing(head: &Versioned<Head>, annex: &HeadAnnex) -> Result<FeedStanding> {
        match &head.value {
            Head::Ended { .. } => head_evidence::feed_end(head)?
                .map(FeedStanding::Ended)
                .ok_or_else(|| keeper_refusal(Refusal::Corrupted)),
            Head::Open { .. } | Head::Sealed { .. } =>
                decode_feed_standing(&annex.control_body(ControlKind::Standing).map_err(keeper_refusal)?),
        }
    }

    /// A followed database's head, read from its register, with the last batch a quorum of its segment's keepers holds
    /// committed. No keeper range owner takes part. `None` when the pool no longer holds the database.
    pub async fn read_feed_head(&self, pool: &str, database: Uuid) -> Result<Option<FeedChange>> {
        let log = self.logs.of(&Pool::new(pool)).await?.database(database);
        let observed = match log.observe_head().await {
            Ok(observed) => observed,
            Err(Refusal::NotFound) => return Ok(None),
            Err(error) => return Err(keeper_refusal(error)),
        };
        if !log.holds_pool(&observed.head) {
            return Ok(None);
        }
        let head = &observed.head;
        let Some((feed_key, seal)) = self.feed_head_key_and_seal(&log, database, &observed).await? else {
            return Ok(None);
        };
        let annex = HeadAnnex::decode(&head.annex).ok_or_else(|| keeper_refusal(Refusal::Corrupted))?;
        let standing = Self::feed_head_standing(head, &annex)?;
        // An unreadable birth refuses the read. Left out, a fork would be told as a database that was never forked.
        let birth = observed.birth(&log.db).map_err(keeper_refusal)?
            .map(|birth| birth.encode()).transpose()?.map(bytes::Bytes::from);
        Ok(Some(FeedChange {
            db: log.db.clone(),
            feed_key: feed_key.into(),
            head_version: head.version.0,
            kind: rtdb_pool_feed::classify_head(&head.value, &annex, &standing, None)?,
            head: head.value.clone(),
            source_id: 0,
            source_seq: 0,
            seal,
            birth,
        }))
    }

    /// How far the versions of `database` lie above the positions of its log, which registers and seals name. It never
    /// changes. A database restored from another region counts on from the version it was restored at, in a new log.
    ///
    /// `None` while the first writer has started and committed nothing: the log then has no frame that states it.
    /// `history` holds the root that a parked database without a signed birth was born on. Without it such a database is refused.
    pub async fn version_line(&self, pool: &str, database: Uuid, history: Option<&SealHistory>) -> Result<Option<FrameCoordinates>> {
        let log = self.logs.of(&Pool::new(pool)).await?.database(database);
        let observed = log.observe_head().await.map_err(keeper_refusal)?;
        observed_line(&log, &observed, history.map(SealHistory::store)).await
    }

    pub async fn birth_feed_key(&self, database: Uuid) -> Result<Option<Vec<u8>>> {
        let named = self.registers.control_records().named(&self.cell, Db(database)).await?;
        Ok(named.map(|record| rtdb_log::feed_key::at_birth(&record.value.feed_key, database)))
    }

    /// `database` and the key it was born with, if its audience admits `member`.
    pub async fn admitted_birth_feed_key(
        &self, database: Uuid, member: Option<rtdb_domain::tenant::TenantMember<'_>>,
    ) -> Result<Option<(AdmittedDatabase, Vec<u8>)>> {
        let binding = self.registers.control_records().binding(&self.cell, Db(database)).await?;
        Ok(binding.filter(|binding| binding.access.admits(member))
            .map(|binding| (AdmittedDatabase::admitted(database), rtdb_log::feed_key::at_birth(&binding.birth.feed_key, database))))
    }

    /// The birth key of the child `database`, for a caller that opens its fork filter. The audience of the child decides. A
    /// fork that is not attached has none yet, so there the audience of its parent does, whose rows the filter selects.
    pub async fn fork_opening_birth_feed_key(
        &self, database: Uuid, member: Option<rtdb_domain::tenant::TenantMember<'_>>,
    ) -> Result<Option<(ForkOpening, Vec<u8>)>> {
        let records = self.registers.control_records();
        let Some(child) = records.binding(&self.cell, Db(database)).await? else { return Ok(None) };
        let admitted = self.fork_admits(&records, &child.access, &child.birth, member).await?;
        Ok(admitted.then(|| (ForkOpening::admitted(database), rtdb_log::feed_key::at_birth(&child.birth.feed_key, database))))
    }

    /// Reopens the current live keeper head after directory coverage has been checked. An ended head answers how it ended.
    pub async fn confirm_database_route(&self, database: Uuid, route: &DatabaseRoute) -> Result<std::result::Result<(), NameGone>> {
        let log = self.logs.of(&route.pool).await?.database(database);
        let head = log.head().await.map_err(keeper_refusal)?;
        log.check_head(&head.value).map_err(keeper_refusal)?;
        log.require_not_moving(&head).await.map_err(keeper_refusal)?;
        if matches!(&head.value, Head::Ended { .. }) {
            return Ok(Err(head_evidence::ended(&self.registers.control_records(), &self.cell, Db(database), &head).await?));
        }
        let current = self.registers.control_records().read_route(&self.cell, Db(database)).await?;
        let pool_eq = current.as_ref().is_some_and(|current| current.value.pool == route.pool);
        let gen_eq = current.as_ref().is_some_and(|current| current.value.generation == route.generation);
        if !head_access_step::route_confirmation_matches(log.holds_pool(&head), current.is_some(), pool_eq, gen_eq) {
            return Err(Anomaly::from_code(rtdb_cell_records::errors::MOVE_IN_FLIGHT, "The database route changed during confirmation"));
        }
        Ok(Ok(()))
    }

    async fn moved_departure_from_log(
        &self,
        records: &rtdb_cell_records::records::ControlRecords,
        source: &Pool,
        db: Db,
        log: &DatabaseLog,
    ) -> Result<Option<rtdb_cell_records::records::RouteRecord>> {
        let head = match log.head().await {
            Ok(head) => head,
            Err(Refusal::NotFound) => return Ok(None),
            Err(error) => return Err(keeper_refusal(error)),
        };
        log.check_head(&head.value).map_err(keeper_refusal)?;
        Ok(match records.departure(&self.cell, source, db, &head).await? {
            rtdb_cell_records::records::Departure::Moved(route) => Some(route),
            rtdb_cell_records::records::Departure::Gone => None,
        })
    }

    /// Reopens the source departure and current verified destination for a caller whom the birth `admits` and whose grant
    /// `covers` the route's pool and the birth key. Anybody else gets `None`, before the head is read.
    pub async fn moved_from(
        &self, source_pool: &str, database: Uuid, admits: impl FnOnce(&AttachmentAccess) -> bool,
        covers: impl FnOnce(&Pool, &[u8]) -> Result<bool>,
    ) -> Result<Option<rtdb_cell_records::records::RouteRecord>> {
        let db = Db(database);
        let records = self.registers.control_records();
        let source = Pool::new(source_pool);
        let Some(named) = records.binding(&self.cell, db).await? else { return Ok(None); };
        if named.access.is_hidden() || !admits(&named.access) { return Ok(None); }
        if !records.has_move_from(&self.cell, &source, db).await? {
            return Ok(None);
        }
        let Some(route) = records.read_route(&self.cell, db).await? else { return Ok(None); };
        // The database came back, or its next move out of `source` is not published yet.
        if route.value.pool == source { return Ok(None); }
        if !covers(&route.value.pool, &rtdb_log::feed_key::at_birth(&named.birth.feed_key, database))? { return Ok(None); }
        let log = self.logs.of(&route.value.pool).await?.database(database);
        self.moved_departure_from_log(&records, &source, db, &log).await
    }

    pub async fn seal_history_read(&self, pool: &str, database: AdmittedDatabase) -> Result<SealHistoryRead> {
        Ok(SealHistoryRead(self.logs.of(&Pool::new(pool)).await?.database(database.uuid())))
    }

    pub async fn restore_chain(
        &self, pool: &str, database: AdmittedDatabase, writer_epoch: Option<u64>,
        history: &SealHistory, from_marker: Option<u64>, limit: usize,
    ) -> std::result::Result<rtdb_cell_records::seal_history::RestoreChainPage, HistoryError> {
        let database = database.uuid();
        let pool_log = self.logs.of(&Pool::new(pool)).await?;
        let db = Db(database);
        if let Some(epoch) = writer_epoch {
            let observed = head_evidence::observe(&pool_log, db).await?;
            if !pool_log.database(database).holds_pool(&observed.head) {
                let end = observed.head.value.recorded();
                    return Err(match self.registers.control_records().departure(&self.cell, &Pool::new(pool), db, &observed.head).await? {
                        rtdb_cell_records::records::Departure::Moved(route) => {
                            HistoryError::Moved { pool: route.pool, route_generation: route.generation }
                        }
                        rtdb_cell_records::records::Departure::Gone => HistoryError::Retired(end.0),
                    });
            }
            match &observed.head.value {
                Head::Ended { cut, .. } => return Err(HistoryError::Retired(cut.through.0)),
                _ => head_evidence::require_scope(&pool_log, db, &observed, epoch).await?,
            }
        }
        history.restore_chain(&pool_log.database(database), self.registers.directory(), (&self.cell, &Pool::new(pool)), from_marker, limit).await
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

#[cfg(test)]
mod tests {
    use rtdb_cell_records::records::{NameRecord, NamedRecord};
    use rtdb_database::attached::TenantAccess;

    use super::*;
    use crate::test_support::{cell_logs::CellLogs, hosted_cell::HostedCell};

    struct OnePool(rtdb_log::PoolLog);

    #[async_trait::async_trait]
    impl PoolLogs for OnePool {
        async fn of(&self, _: &Pool) -> Result<rtdb_log::PoolLog> { Ok(self.0.clone()) }
    }

    fn gone<T>(told: Result<std::result::Result<T, BindingRefusal>>) -> NameGone {
        match told.unwrap() {
            Err(BindingRefusal::Gone(gone)) => gone,
            Err(BindingRefusal::Unauthorized) => panic!("the caller may read the database"),
            Ok(_) => panic!("no name binds the database"),
        }
    }

    #[tokio::test]
    async fn a_binding_that_no_record_ends_tells_the_end_of_its_head() {
        let host = HostedCell::new(Arc::new(|| Timestamp(10)));
        let scope = CellLogs::scope();
        let (cell, pool) = (Cell::new(scope.cell.as_str()), Pool::new(scope.pool.name.as_str()));
        let registers = DueStore::in_memory();
        let records = registers.control_records();
        let db = Db(Uuid::from_u128(44));
        let statement = rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap();
        let birth = NamedRecord { birth_access: Some(TenantAccess::Open), ..NamedRecord::new("stopped", statement) };
        records.create_named(&cell, db, &birth).await.unwrap();
        records.claim_route(&cell, "stopped", &pool, db, true).await.unwrap();
        let access = HeadAccess::new(registers, Arc::new(OnePool(host.logs().observer_pool())), None, cell);

        assert_eq!(gone(access.binding(db.0, None, |_| Ok(true)).await), NameGone::UnderWay, "no head stands yet");
        host.create(db.0).await;
        assert_eq!(gone(access.binding(db.0, None, |_| Ok(true)).await), NameGone::UnderWay, "the name is bound last");
        host.logs().end(db.0).await.unwrap();
        assert_eq!(gone(access.binding(db.0, None, |_| Ok(true)).await), NameGone::Dropped);
        assert_eq!(gone(access.owner_feed_binding(db.0, None, Some("stopped")).await), NameGone::Dropped);
    }

    #[tokio::test]
    async fn after_disposal_the_birth_key_alone_tells_no_other_tenant_and_no_other_pool_of_the_end() {
        use rtdb_cell_records::records::{DatabaseEnd, EndedAccess, EndedAt, EndedDatabase};
        use rtdb_domain::{names::CellName, tenant::{TenantMember, TenantSelector, TenantSelectors}};

        let host = HostedCell::new(Arc::new(|| Timestamp(10)));
        let scope = CellLogs::scope();
        let (cell, pool) = (Cell::new(scope.cell.as_str()), Pool::new(scope.pool.name.as_str()));
        let registers = DueStore::in_memory();
        let records = registers.control_records();
        let realm = CellName::try_from(cell.to_string()).unwrap();
        let tenant = |cell, byte| TenantMember::CapabilityKey { cell, key_digest: [byte; 32] };
        let audience = TenantSelectors::provision(TenantSelector::from_member(&realm, tenant(&realm, 1)).unwrap(), None).unwrap();
        let (db, old) = (Db(Uuid::from_u128(47)), Db(Uuid::from_u128(48)));
        let birth = NamedRecord::new("orders", rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap());
        let admitted = AttachmentAccess::from_birth(realm.clone(), TenantAccess::restricted(audience, Default::default()));
        let ended = EndedDatabase::of(db, &birth, DatabaseEnd::Dropped, EndedAt::default(), EndedAccess::of(db, &pool, &admitted));
        records.record_end(&cell, db, &ended).await.unwrap();
        let mut unrecorded = EndedDatabase::of(old, &birth, DatabaseEnd::Dropped, EndedAt::default(), EndedAccess::of(old, &pool, &admitted));
        unrecorded.access = None;
        records.record_end(&cell, old, &unrecorded).await.unwrap();
        let access = HeadAccess::new(registers, Arc::new(OnePool(host.logs().observer_pool())), None, cell);

        // Neither birth named a key, so whoever knows the id names the right one.
        let told = async |db: Db, member, granted: &str| {
            access.told_end(db.0, member, |pool, _| Ok(pool.as_str() == granted), Some(db.0.as_bytes())).await.unwrap()
        };
        let own = Some(tenant(&realm, 1));
        assert_eq!(told(db, own, pool.as_str()).await, Some(NameGone::Dropped));
        assert_eq!(told(db, Some(tenant(&realm, 2)), pool.as_str()).await, None, "another tenant");
        assert_eq!(told(db, None, pool.as_str()).await, None);
        assert_eq!(told(db, own, "elsewhere").await, None, "a grant of another pool");
        assert_eq!(told(old, own, pool.as_str()).await, None, "a record that names no audience");
        assert_eq!(told(Db(Uuid::from_u128(49)), own, pool.as_str()).await, None, "an unknown id has the same answer");
    }

    #[tokio::test]
    async fn a_name_that_does_not_serve_a_live_database_tells_of_no_drop() {
        let host = HostedCell::new(Arc::new(|| Timestamp(10)));
        let scope = CellLogs::scope();
        let (cell, pool) = (Cell::new(scope.cell.as_str()), Pool::new(scope.pool.name.as_str()));
        let registers = DueStore::in_memory();
        let records = registers.control_records();
        let (db, other) = (Db(Uuid::from_u128(45)), Db(Uuid::from_u128(46)));
        let statement = rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap();
        let birth = NamedRecord { birth_access: Some(TenantAccess::Open), ..NamedRecord::new("orders", statement) };
        records.create_named(&cell, db, &birth).await.unwrap();
        records.claim_route(&cell, "orders", &pool, db, true).await.unwrap();
        host.create(db.0).await;
        let access = HeadAccess::new(registers, Arc::new(OnePool(host.logs().observer_pool())), None, cell);
        let told = async |name: &str, published: Option<&str>| access.unnamed(name, published, pool.as_str(), db.0).await.unwrap();
        let put = async |record: NameRecord| {
            let observed = records.name(&pool, "orders").await.unwrap();
            records.put_name(&pool, "orders", observed.as_ref(), &record).await.unwrap();
        };

        assert_eq!(told("elsewhere", None).await, NameGone::Unknown, "a name that never belonged to it tells nothing");
        assert_eq!(told("orders", Some("orders")).await, NameGone::UnderWay, "the name is bound last");
        for left in [NameRecord::Moved { db, pool: Pool::new("dest") }, NameRecord::Dropped { db }] {
            put(left).await;
            assert_eq!(told("orders", None).await, NameGone::UnderWay, "a live head is no drop");
        }
        put(NameRecord::bound(other)).await;
        assert_eq!(told("orders", Some("orders")).await, NameGone::Rebound(*other.0.as_bytes()));
        host.logs().end(db.0).await.unwrap();
        assert_eq!(told("orders", Some("orders")).await, NameGone::Dropped);
        assert_eq!(told("elsewhere", None).await, NameGone::Unknown);
    }
}
