use std::{sync::Arc, time::Duration};

use bijection_effects::Monotonic;

use rtdb_domain::placement::DbRef;
use rtdb_log::{CommittedPacket, StorageRefusal};
use rtdb_store::register::Cell;
use rtdb_history::attachment::access::AttachmentAccess;
use crate::maintenance::due_store::DueStore;
use rtdb_cell_membership::pool_envelope::{PoolEnvelope, PoolEnvelopeSource};
use rtdb_fold_contract::restorable_floor::RestorableFloor;
use rtdb_value::error::{Anomaly, Result};
use rtdb_frame_evidence::frame_header::FrameCoordinates;
use rtdb_identity::cell_authority::EvidenceVerifier;
use rtdb_reclaim_ledger::receipt_seals::KeptRestore;
pub use rtdb_writer::DatabaseOpener;
use rtdb_storage_encoding::coord::{DatabaseId, Lsn, Version};
use rtdb_value::timestamp::Timestamp;
use uuid::Uuid;

use rtdb_cell_registers::pool_logs::{PoolLogs, ScopedLog};
use rtdb_database::delivery::cleared::Cleared;
use rtdb_adapter_feeds::{read_capture::CapturedHead, read_files::DatabaseFiles};
use crate::cut_views::{CutView, CutViews, HeadSelector};
use crate::head_evidence::{self, BindingRefusal, ConfirmedHead, NameGone};
use rtdb_pool_feed::{FeedChange, PoolFeed};
use rtdb_history::continuation::{Continuation, LiveWriter, continuation};
use rtdb_cell_registers::standing::{HeadLife, Standing, TerminalDecision};
use rtdb_cell_registers::feed_standing::read_feed_change;
use rtdb_cell_records::head_look::told_end::hears_end;
use crate::floor_evidence::{FloorEvidence, birth_packet, recorded_floor, stated_birth};
use crate::observed::{LogPlace, Observed};
use rtdb_cell_registers::records::{ControlRecords, Departure, EndingOrder, RetainedHistory, RouteGeneration};
use rtdb_cell_records::seal_history::{HistoryError, RestoreChainPage};
pub use crate::seal_history::SealHistoryRead;
use crate::seal_history::StoredSealHistory;

/// One committed tip bracketed by the same standing revision.
pub struct LineageObservation {
    pub birth: CommittedPacket,
    pub writer_epoch: u64,
    pub head: Version,
    pub retained: RetainedHistory,
}

/// A database whose access policy admitted the caller. Only the access policy checks of [`HeadAccess`] make one, so a read that
/// takes it cannot be asked for a database that nobody checked.
///
/// It says nothing of the caller's grant: whether that covers the database and holds the right is judged apart. It ages like
/// any answer, so a call checks again before it releases what it read.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct AdmittedDatabase(Uuid);

impl AdmittedDatabase {
    fn admitted(database: Uuid) -> Self { Self(database) }

    /// A database whose access policy was not asked, for tests of what comes after the check.
    #[cfg(any(test, feature = "test-support"))]
    pub fn unasked(database: Uuid) -> Self { Self(database) }

    pub fn uuid(self) -> Uuid { self.0 }
}

pub mod ended;
use ended::{OwnHead, ReadThrough};
mod remote_idle_beacon;
pub use remote_idle_beacon::RemoteIdleBeacon;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(crate) mod head_access_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod head_access_w34_step;
mod route_view;
pub use route_view::RouteViewFollower;
use route_view::RouteView;
mod floors;
mod owner_archive;
pub use owner_archive::{ArchiveOwnerCertificate, ArchiveOwnerCut, ArchiveOwnerProof, LiveOwner, OwnerArchive};
pub use floors::{Incarnation, IncarnationFloor, IncarnationFloors, MAX_INCARNATIONS, MAX_RESTORE_TARGETS, Retirement};
pub use rtdb_store::register::{Db, Pool};

pub struct HeadAccess {
    registers: DueStore,
    logs: Arc<dyn PoolLogs>,
    pool_feed: Option<(Pool, Arc<PoolFeed>)>,
    cell: Cell,
    route_view: Arc<RouteView>,
    owner_time_seats: std::sync::OnceLock<std::sync::Weak<crate::lifecycle::seats::Seats>>,
    /// The databases this node follows, which the judgement of listed deadlines shares. Absent in a process with none.
    pool_reads: std::sync::OnceLock<std::sync::Weak<crate::pool_reads::PoolReads>>,
    pool_envelope: Option<PoolEnvelopeSource>,
}

/// The retained-history reads of one pool: sealed changes, owner archives and row deadlines. Each opens its seat
/// through the pool's one cut-view opener, so it shares the floor, mask admission and `views-full` bound of every
/// other one-off read (`CutView` CV0, CV4).
pub struct SealedChangesReader {
    views: CutViews,
    /// Checks who signed the time of an idle record.
    log_identities: Arc<dyn EvidenceVerifier>,
    idle_beacon: Option<Arc<dyn IdleBeacon>>,
}

/// Requests the single-log Home's idle time through the authenticated peer route. `None` where the writer marked none.
#[async_trait::async_trait]
pub trait IdleBeacon: Send + Sync {
    async fn request(&self, database: DatabaseId, through: Version) -> Result<Option<rtdb_writer::writer::IdleMark>>;
}

impl SealedChangesReader {
    pub fn new(views: CutViews, log_identities: Arc<dyn EvidenceVerifier>) -> Self {
        Self { views, log_identities, idle_beacon: None }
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

pub use crate::cut_views::SealedHold;

pub struct SealedDatabase {
    head: CapturedHead,
    view: CutView,
    log: ScopedLog,
    pinned_floor: RestorableFloor,
}

impl SealedDatabase {
    pub fn head(&self) -> &CapturedHead { &self.head }

    /// Clears an encoded page for delivery: it may have taken long enough for a new closure to overtake its read.
    pub async fn clear_family<T>(&self, page: T) -> Result<Cleared<T>> {
        let basis = rtdb_database::read_progress::InflightBasis::of(&self.head);
        self.view.handle().clear_family(&basis, page).await
    }

    pub fn files(&self) -> DatabaseFiles { self.view.handle().files() }

    pub fn read_tokens(&self) -> rtdb_adapter_feeds::read_tokens::ReadTokens { self.view.handle().read_tokens() }

    /// The latest row-fold cut the retained root serves to the adapter.
    pub fn terminal(&self) -> u64 { self.head.cut().basis.position() }

    pub fn pinned_floor(&self) -> RestorableFloor { self.pinned_floor }

    /// What opens the cut at version `position`: its frame, or this database's birth record in the history it began with.
    /// `None` when neither the archive nor the log holds the frame.
    pub async fn cut_opening(&self, position: u64) -> Result<Option<rtdb_writer::cut_evidence::CutOpening>> {
        self.view.handle().read_cut_opening(position).await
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
    pub generation: rtdb_cell_registers::records::RouteGeneration,
}

pub enum Served<T> {
    Current(T),
    /// The database left the pool read: the route's pool and generation.
    Moved { pool: Pool, route_generation: rtdb_cell_registers::records::RouteGeneration },
    /// The database ended, as its standing says, or it has none.
    Gone(NameGone),
}

pub type ServingEpoch = Served<u64>;

/// Where a database's committed history stands at one round sent after the read began.
pub enum CommittedEnd {
    /// Every commit acknowledged before the read began lies at or below this position.
    At(Lsn),
    Ended { address: DbRef, observed: Box<Observed> },
}

use crate::observed_line::observed_line;

impl HeadAccess {
    /// `database` as `pool` has it, with the log it was read over. An id without a birth is refused.
    async fn observe(&self, pool: &Pool, database: Uuid) -> Result<(ScopedLog, Observed)> {
        let log = self.logs.of(pool).await?;
        let observed = head_evidence::observe(&self.registers.control_records(), &self.cell, &log, Db(database)).await?;
        Ok((log, observed))
    }

    async fn ended_or_moved(&self, here: &Pool, observed: &Observed) -> Result<()> {
        use head_access_step::FloorAction;

        observed.record.value.require_not_moving()?;
        match head_access_step::floor_action(!observed.left(), observed.standing.is_ended()) {
            FloorAction::Departure =>
                Err(self.registers.control_records().departure(&self.cell, here, observed.db, observed.life()).await?.refusal()),
            FloorAction::Ended => Err(Anomaly::ended()),
            FloorAction::Read => Ok(()),
        }
    }

    /// Reads the admission floor and durable collection bound from the same standing.
    pub async fn retained_floor(&self, pool: &str, database: AdmittedDatabase) -> Result<RetainedHistory> {
        let here = Pool::new(pool);
        let (_, observed) = self.observe(&here, database.uuid()).await?;
        self.ended_or_moved(&here, &observed).await?;
        Ok(observed.record.value.retained().clone())
    }

    /// The standing fixes the writer and retention. Its revision must survive the asynchronous log read.
    pub async fn lineage(
        &self, pool: &str, database: AdmittedDatabase, history: Option<&StoredSealHistory>,
    ) -> Result<LineageObservation> {
        let here = Pool::new(pool);
        let (log, observed) = self.observe(&here, database.uuid()).await?;
        self.ended_or_moved(&here, &observed).await?;
        let absent = crate::floor_evidence::floor_unavailable;
        if !head_access_step::lineage_readable(matches!(observed.log, LogPlace::Writing(_)), observed.is_parked()) {
            return Err(absent());
        }
        let birth = birth_packet(&log, &observed, history).await?.ok_or_else(absent)?;
        let first = birth.frames().first().ok_or_else(absent)?;
        let line = rtdb_frame_evidence::stored_frame::StoredFrame::decode(&first.body)?.opening.header.coordinates()?;
        let head = line.version(observed.position(&log).await?)?;
        let after = self.registers.control_records().read_standing(&self.cell, observed.db).await?.ok_or_else(absent)?;
        if !head_access_step::head_stood_still(observed.version(), after.value.revision()) { return Err(absent()); }
        Ok(LineageObservation {
            birth, writer_epoch: observed.writer_epoch(), head, retained: observed.record.value.retained().clone(),
        })
    }

    /// Resolve a route only after checking attachment access and the exact database key.
    pub async fn metadata_binding(
        &self, database: Uuid, admits: impl FnOnce(&AttachmentAccess) -> bool, covers: impl FnOnce(&Pool, &[u8]) -> Result<bool>,
    ) -> Result<std::result::Result<(Binding, RouteGeneration), BindingRefusal>> {
        let told = head_evidence::binding_for(self.registers.directory(), &self.cell, Db(database), admits, |_| Ok(true), covers).await?;
        Ok(self.judged(Db(database), told).await?.map(|binding| {
            let generation = binding.route_generation;
            (Binding::admitted(binding), generation)
        }))
    }

    pub fn new(
        registers: DueStore,
        logs: Arc<dyn PoolLogs>,
        pool_feed: Option<(Pool, Arc<PoolFeed>)>,
        cell: Cell,
    ) -> Self {
        Self { registers, logs, pool_feed, cell, route_view: Arc::default(),
            owner_time_seats: std::sync::OnceLock::new(), pool_reads: std::sync::OnceLock::new(), pool_envelope: None }
    }

    /// Answers the envelope of the pool that this node serves from `source`.
    pub fn with_pool_envelope(self, source: PoolEnvelopeSource) -> Self { Self { pool_envelope: Some(source), ..self } }

    /// The limits and headroom of the pool that this node serves, from memory. `None` for a node that has none to publish now.
    pub fn pool_envelope(&self) -> Option<PoolEnvelope> { self.pool_envelope.as_ref()?.read() }

    pub fn cell(&self) -> &str { self.cell.as_str() }

    /// `told` with the end of `db`, where only its standing tells of it. A birth record can stand long after the end, so a caller
    /// who is told to ask again learns from the standing that the wait has an end.
    async fn judged<T>(
        &self, db: Db, told: std::result::Result<T, BindingRefusal>,
    ) -> Result<std::result::Result<T, BindingRefusal>> {
        if !matches!(told, Err(BindingRefusal::Gone(NameGone::UnderWay))) { return Ok(told); }
        let records = self.registers.control_records();
        if records.named(&self.cell, db).await?.is_none() { return Ok(Err(BindingRefusal::Gone(NameGone::Unknown))); }
        let Some(record) = records.read_standing(&self.cell, db).await? else { return Ok(told) };
        if !record.value.standing()?.is_ended() { return Ok(told); }
        Ok(Err(BindingRefusal::Gone(head_evidence::ended(&records, &self.cell, db).await?)))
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
    ) -> Result<std::result::Result<(Binding, rtdb_cell_registers::records::RouteGeneration), BindingRefusal>> {
        let told = head_evidence::binding(self.registers.directory(), &self.cell, Db(database), user, |bound| {
            let name_eq = matches!((bound, name), (Some(bound), Some(expected)) if bound == expected);
            Ok(head_access_step::owner_feed_name_matches(bound.is_some(), name.is_some(), name_eq))
        }).await?;
        Ok(self.judged(Db(database), told).await?.map(|binding| {
            let generation = binding.route_generation;
            (Binding::admitted(binding), generation)
        }))
    }

    /// How `database` ended, for the holder of a grant. While its birth record stands, the end is read from its standing,
    /// for a caller whom the birth admits and whose grant `covers` its pool and the key it was born with. The pool is that of the
    /// route, or the one whose log holds a lost database that has no route any more. Disposal keeps
    /// the pool and digests of the audience and of that key, and they are judged in the same way. A digest of the key can
    /// only be compared, so the caller names the key too (`named_key`). It admits nobody by itself: it is the id wherever
    /// the creator named none.
    /// `None` tells nothing: the database was never born, it is closed to the caller, it has not ended, or its end was recorded before the audience was kept.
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
        let birth_key = rtdb_domain::feed_key::at_birth(&named.birth.feed_key, database);
        self.headed_end(&records, db, birth_key, through, covers).await
    }

    /// [`Self::told_end`] from what the disposal kept, where no birth record stands or no pool is known.
    async fn disposed_end(
        &self, records: &ControlRecords, db: Db, member: Option<rtdb_domain::tenant::TenantMember<'_>>,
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

    /// [`Self::told_end`] from the standing, for a caller whom the birth admits.
    async fn headed_end(
        &self, records: &ControlRecords, db: Db, birth_key: Vec<u8>, through: ReadThrough,
        covers: impl Fn(&Pool, &[u8]) -> Result<bool>,
    ) -> Result<Option<NameGone>> {
        if matches!(&through, ReadThrough::Route(pool) if !covers(pool, &birth_key)?) { return Ok(None); }
        let settled = match self.own_head(records, db, &through).await {
            Ok(OwnHead::Settled(settled)) => settled,
            Ok(OwnHead::Absent | OwnHead::Unborn) => return Ok(None),
            Err(error) => return head_access_w34_step::tell_failure(covers(through.pool(), &birth_key)?, error),
        };
        if matches!(through, ReadThrough::Domain { .. }) && !covers(&settled.pool, &birth_key)? { return Ok(None); }
        let end = head_evidence::database_end(records, &self.cell, db).await?;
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
            let birth_key = rtdb_domain::feed_key::at_birth(&binding.feed_key, database);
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
        &self, pool: &Pool, after: rtdb_cell_registers::records::RoutePosition, limit: usize, clock: &dyn Monotonic, wait: Duration,
    ) -> Result<rtdb_cell_registers::records::RouteChanges> {
        let deadline = clock.now() + wait;
        let changes = self.registers.control_records().route_changes(&self.cell, pool, after, limit).await?;
        let is_empty_page = matches!(&changes, rtdb_cell_registers::records::RouteChanges::Page(entries) if entries.is_empty());
        if head_access_step::route_changes_should_hold(clock.now() < deadline, is_empty_page) {
            return self.route_view.hold(pool, after, limit, clock, deadline).await;
        }
        Ok(changes)
    }

    /// One page of the cell's route register; the first page (`start` absent) settles the journal's tip first.
    pub async fn route_snapshot(
        &self, pool: &Pool, start: Option<(rtdb_cell_registers::records::RoutePosition, String)>, limit: usize,
    ) -> Result<rtdb_cell_registers::records::RouteSnapshot> {
        self.registers.control_records().route_snapshot(&self.cell, pool, start, limit).await
    }

    /// Authorizes a read of a sealed database, also when its name serves another database already during its retention hold.
    /// The route names its pool until the disposal.
    pub async fn sealed_binding(
        &self, database: Uuid, user: Option<rtdb_domain::tenant::TenantMember<'_>>, may_read: impl FnOnce(Option<&str>) -> Result<bool>,
    ) -> Result<std::result::Result<Binding, BindingRefusal>> {
        let db = Db(database);
        let records = self.registers.control_records();
        let named = match head_evidence::admitted_birth(&records, &self.cell, db, |access| access.admits(user), may_read).await? {
            Ok(named) => named,
            Err(refusal) => return Ok(Err(refusal)),
        };
        let sealed = records.read_standing(&self.cell, db).await?
            .is_some_and(|record| matches!(record.value.end_order(), Some(EndingOrder::Successor(_))));
        let route = records.read_route(&self.cell, db).await?;
        if let Some(route) = route.filter(|_| sealed) {
            return Ok(Ok(Binding {
                database: AdmittedDatabase::admitted(database), name: named.name, pool: route.value.pool.to_string(), feed_key: named.feed_key,
            }));
        }
        let told = head_evidence::routed_binding(&records, &self.cell, db, named, |_, _| Ok(true)).await?;
        Ok(self.judged(db, told).await?.map(Binding::admitted))
    }

    /// Refuses a quarantined database. The record of the quarantine stands until the disposal, so a database that was dropped or
    /// lost under it passes, and the caller tells the end from the standing.
    async fn require_unquarantined(&self, db: Db) -> Result<()> {
        let records = self.registers.control_records();
        let Err(quarantined) = records.require_clear_quarantine(&self.cell, db).await else { return Ok(()) };
        // A standing that cannot be read excuses nothing.
        let Ok(Some(record)) = records.read_standing(&self.cell, db).await else { return Err(quarantined) };
        let Ok(Standing::Ended(end)) = record.value.standing() else { return Err(quarantined) };
        let is_lost = matches!(end, TerminalDecision::Lost { .. });
        let is_drop = matches!(end, TerminalDecision::Dropped { .. });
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
        if reader.views.pool().as_str() != pool { return Err(StorageRefusal::Transient.anomaly().into()); }
        let db = Db(database);
        self.require_unquarantined(db).await?;
        if reader.views.opener().disposed(database).await? {
            return Err(SealedChangesError::Disposed);
        }
        let log = self.logs.of(reader.views.pool()).await?;
        let observed = self.held_in_pool(reader.views.pool(), &log, db).await?;
        self.require_sealed_end(&log, &observed).await?;
        self.standing_hold(reader, &log, observed).await
    }

    /// `db`, which `pool` still holds.
    async fn held_in_pool(&self, pool: &Pool, log: &ScopedLog, db: Db) -> std::result::Result<Observed, SealedChangesError> {
        let records = self.registers.control_records();
        let Some(observed) = Observed::read(&records, &self.cell, log, db).await? else {
            return Err(SealedChangesError::Gone(head_evidence::headless(&records, &self.cell, db).await?));
        };
        if !observed.left() { return Ok(observed); }
        Err(SealedChangesError::Gone(match records.departure(&self.cell, pool, db, observed.life()).await? {
            Departure::Moved(route) => NameGone::Moved { pool: route.pool, route_generation: route.generation },
            Departure::Gone => head_evidence::ended(&records, &self.cell, db).await?,
        }))
    }

    /// Refuses a database that no terminal seal ended, and one whose closing root is gone.
    async fn require_sealed_end(&self, log: &ScopedLog, observed: &Observed) -> std::result::Result<(), SealedChangesError> {
        match &observed.standing {
            Standing::Live { .. } => return Err(SealedChangesError::NotSealed),
            Standing::Ended(TerminalDecision::Lost { .. } | TerminalDecision::Dropped { .. } | TerminalDecision::Unborn) => {
                let gone = head_evidence::ended(&self.registers.control_records(), &self.cell, observed.db).await?;
                return Err(SealedChangesError::Gone(gone));
            }
            Standing::Ended(TerminalDecision::Sealed { .. }) => {}
        }
        let root = log.log.durable_root(DatabaseId::from(observed.db.0)).await.map_err(StorageRefusal::anomaly)?;
        if root.is_none() { return Err(SealedChangesError::Disposed); }
        Ok(())
    }

    /// The hold of a sealed database, while the order that ended it retains it by keeper time. A disposal can begin meanwhile.
    async fn standing_hold(
        &self, reader: &SealedChangesReader, log: &ScopedLog, observed: Observed,
    ) -> std::result::Result<SealedHold, SealedChangesError> {
        let Some(EndingOrder::Successor(evidence)) = observed.record.value.end_order() else {
            return Err(SealedChangesError::NotSealed);
        };
        let Some(retain_until) = evidence.retain_until_micros.map(Timestamp) else {
            return Err(SealedChangesError::HoldExpired);
        };
        let now = log.log.trusted_time().await?;
        if rtdb_domain::lapse::lapsed(retain_until, Some(now.into())) {
            return Err(SealedChangesError::HoldExpired);
        }
        if reader.views.opener().disposed(observed.db.0).await? {
            return Err(SealedChangesError::Disposed);
        }
        let pinned_floor = recorded_floor(&observed);
        Ok(SealedHold::new(observed, pinned_floor))
    }

    /// Opens a terminally sealed database within its retention hold, read-only, for changes inspection and typed
    /// snapshot reads from its pinned floor through its terminal cut, refreshing all lineage erase and custody
    /// revocation masks afresh.
    pub async fn open_sealed_changes(
        &self, reader: &SealedChangesReader, pool: &str, database: AdmittedDatabase,
    ) -> std::result::Result<SealedDatabase, SealedChangesError> {
        let hold = self.confirm_sealed_hold(reader, pool, database).await?;
        let database = database.uuid();
        let log = self.logs.of(reader.views.pool()).await?;
        let pinned = hold.pinned_floor;
        let view = reader.views.open_cut_view(DatabaseId::from(database), HeadSelector::Sealed(hold)).await?;
        let head = view.admission().mask(&view.handle().applied_head().await?);
        let (position, time_micros) = head_evidence::cut_check_step::effective_floor(
            pinned.position, pinned.time_micros, view.admission().floor_in_force(),
        );
        let pinned_floor = RestorableFloor { position, time_micros };
        Ok(SealedDatabase { head, view, log, pinned_floor })
    }

    /// A fresh interval from the serving pool for a routed archive answer.
    pub async fn archive_round(&self, pool: &str) -> Result<rtdb_domain::time::TimeWindow> {
        self.logs.of(&Pool::new(pool)).await?.log.time_window().await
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
        let (_, observed) = self.observe(&Pool::new(pool), database).await?;
        if !matches!(observed.log, LogPlace::Writing(_)) {
            return Ok(false);
        }
        let mark = beacon.request(DatabaseId::from(database), through).await?;
        Ok(head_access_step::idle_advance(archive.applied.0, mark.map(|mark| mark.at.0)))
    }

    /// Opens an owner archive without waking Home or taking either writer seat.
    pub async fn open_owner_archive(
        &self, reader: &SealedChangesReader, pool: &str, database: AdmittedDatabase,
    ) -> std::result::Result<OwnerArchive, SealedChangesError> {
        if reader.views.pool().as_str() != pool { return Err(StorageRefusal::Transient.anomaly().into()); }
        self.open_owner_feed_archive(reader, pool, database).await
    }

    /// Opens the logical database's placement and proof history across its authorized pool.
    /// The caller checks the route and only serves rows from an owner that this pool holds.
    pub async fn open_owner_feed_archive(
        &self, reader: &SealedChangesReader, home_pool: &str, admitted: AdmittedDatabase,
    ) -> std::result::Result<OwnerArchive, SealedChangesError> {
        let database = admitted.uuid();
        self.require_unquarantined(Db(database)).await?;
        if reader.views.opener().disposed(database).await? { return Err(SealedChangesError::Disposed); }
        let home = Pool::new(home_pool);
        let (log, observed) = self.observe(&home, database).await?;
        let terminal = observed.standing.is_ended();
        let db_id = DatabaseId::from(database);
        let (view, mut floor) = if terminal {
            let hold = self.confirm_sealed_hold(reader, home_pool, admitted).await?;
            let floor = hold.pinned_floor;
            (reader.views.open_cut_view(db_id, HeadSelector::Sealed(hold)).await?, floor)
        } else {
            self.ended_or_moved(&home, &observed).await?;
            let floor = recorded_floor(&observed);
            let views = reader.views.in_pool(home, log.clone());
            (views.open_cut_view(db_id, HeadSelector::Observed(observed)).await?, floor)
        };
        let position = view.admission().floor_in_force();
        if head_access_step::archive_floor_raises(position, floor.position) {
            floor = RestorableFloor { position, time_micros: None };
        }
        let home = view.handle().applied_head().await?;
        let applied = home.applied_version();
        let home = view.admission().mask(&home);
        let source = reader.views.opener().archive_source(database).await?;
        let archive = rtdb_writer::cut_evidence::HomeArchive::new(
            Arc::clone(&log.log), source, Arc::clone(&reader.log_identities),
        );
        Ok(OwnerArchive {
            home, home_pool: Pool::new(home_pool), applied, view, opener: reader.views.opener().clone(),
            archive, log, records: self.registers.control_records(), cell: self.cell.clone(), database, floor, terminal,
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
    /// birth generation for it. `published` is the name it was born with. Only its standing tells how it ended. A name that never
    /// belonged to it tells what an unknown database is told.
    pub async fn unnamed(&self, name: &str, published: Option<&str>, pool: &str, database: Uuid) -> Result<NameGone> {
        let (db, pool) = (Db(database), Pool::new(pool));
        let records = self.registers.control_records();
        let state = records.name(&pool, name).await?.map(|observed| observed.value);
        let state_matches = state.as_ref().is_some_and(|state| state.database() == db);
        if !head_access_step::unnamed_belongs_to_database(published == Some(name), state_matches) {
            return Ok(NameGone::Unknown);
        }
        let Some(record) = records.read_standing(&self.cell, db).await? else { return Ok(head_evidence::told_by_name(db, state.as_ref())) };
        // Where the database lives, the name tells what it can.
        if !record.value.standing()?.is_ended() { return Ok(head_evidence::told_by_name(db, state.as_ref())); }
        head_evidence::ended(&records, &self.cell, db).await
    }

    pub async fn read(&self, pool: &str, database: AdmittedDatabase, writer_epoch: Option<u64>, history: Option<&StoredSealHistory>) -> Result<ConfirmedHead> {
        head_evidence::read(self.logs.as_ref(), self.registers.directory(), &self.cell, &Pool::new(pool), Db(database.uuid()), writer_epoch, history).await
    }

    /// The committed end by the one reader rule. The standing is read first, so every commit acknowledged before is below the end
    /// that the log then answers.
    pub async fn committed_end(&self, pool: &str, database: Uuid) -> Result<CommittedEnd> {
        let here = Pool::new(pool);
        let (log, observed) = self.observe(&here, database).await?;
        if observed.standing.is_ended() {
            return Ok(CommittedEnd::Ended { address: log.scope.db(database), observed: Box::new(observed) });
        }
        self.ended_or_moved(&here, &observed).await?;
        Ok(CommittedEnd::At(observed.position(&log).await?))
    }

    pub async fn serving_epoch(&self, pool: &str, database: AdmittedDatabase) -> Result<ServingEpoch> {
        self.served(pool, database, |observed| Ok(observed.writer_epoch())).await
    }

    /// Whether the writer that serves `database` continues the one of `asked`, in the incarnation that the restore at
    /// `restored_at` opened (`None` is the birth), with the epoch that serves. One observation of the database answers it all.
    pub async fn writer_continuation(
        &self, pool: &str, database: AdmittedDatabase, asked: u64, restored_at: Option<u64>,
    ) -> Result<Served<(u64, Continuation)>> {
        self.served(pool, database, |observed| {
            let live = LiveWriter {
                epoch: observed.writer_epoch(), retired_through: observed.standing.retired_through(),
                restored_at: observed.record.value.last_restore().committed.map(|restore| restore.frame),
            };
            Ok((live.epoch, continuation(asked, restored_at, live)))
        }).await
    }

    /// Reads the database once and answers `read` of it if it serves here.
    async fn served<T>(&self, pool: &str, database: AdmittedDatabase, read: impl FnOnce(&Observed) -> Result<T>) -> Result<Served<T>> {
        let (records, here, db) = (self.registers.control_records(), Pool::new(pool), Db(database.uuid()));
        let log = self.logs.of(&here).await?;
        let Some(observed) = Observed::read(&records, &self.cell, &log, db).await? else {
            return Ok(Served::Gone(head_evidence::headless(&records, &self.cell, db).await?));
        };
        observed.record.value.require_not_moving()?;
        if observed.standing.is_ended() { return Ok(Served::Gone(head_evidence::ended(&records, &self.cell, db).await?)); }
        match &observed.log {
            LogPlace::Absent => return Ok(match records.departure(&self.cell, &here, db, observed.life()).await? {
                Departure::Moved(route) => Served::Moved { pool: route.pool, route_generation: route.generation },
                Departure::Gone => Served::Gone(head_evidence::ended(&records, &self.cell, db).await?),
            }),
            LogPlace::Over { .. } => return Err(head_evidence::end_unsettled(db)),
            LogPlace::Returning => return Err(crate::observed::coming_back(db)),
            LogPlace::Writing(_) | LogPlace::Parked { .. } => {}
        }
        head_evidence::require_scope(&log, &observed, observed.writer_epoch())?;
        Ok(Served::Current(read(&observed)?))
    }

    /// The database's recorded lineage policy and audience, with the packet that holds its birth, where one is kept.
    /// A birth that signs another lineage policy, statement, audience or database is refused.
    pub async fn signed_binding(
        &self, pool: &str, database: AdmittedDatabase, history: Option<&StoredSealHistory>,
    ) -> Result<(rtdb_cell_registers::records::DatabaseBinding, Option<CommittedPacket>)> {
        let database = database.uuid();
        let db = Db(database);
        let binding = self.registers.control_records().binding(&self.cell, db).await?.ok_or_else(|| Anomaly::from_code(
            rtdb_cell_registers::errors::BIRTH_UNRECORDED, format!("{db} has no birth record"),
        ))?;
        let terms = binding.terms(db)?.signed(binding.birth.seed(db)?.salt());
        let (log, observed) = self.observe(&Pool::new(pool), database).await?;
        let packet = birth_packet(&log, &observed, history).await?;
        if let Some(packet) = &packet
            && let Some(birth) = stated_birth(&log, &observed, Some(packet)).await?
            && !head_access_step::signed_binding_terms_valid(birth.database() == database.into(), birth.terms() == terms)
        {
            return Err(StorageRefusal::IntegrityFault.anomaly());
        }
        Ok((binding, packet))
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

    /// A followed database's standing, with the last record that the log has committed. `None` when the pool no longer holds the database.
    pub async fn read_feed_head(&self, pool: &str, database: Uuid) -> Result<Option<FeedChange>> {
        let Some(feed_key) = self.birth_feed_key(database).await? else { return Ok(None) };
        let scoped = self.logs.of(&Pool::new(pool)).await?;
        read_feed_change(&self.registers.control_records(), scoped.log.as_ref(), scoped.scope.db(database), feed_key.into(), None).await
    }

    /// How far the versions of `database` lie above the positions of its log, which registers and packets name. It never
    /// changes. A database restored from another region counts on from the version it was restored at, in a new log.
    ///
    /// `None` while the first writer has started and committed nothing: the log then has no record that states it.
    /// `history` holds the root of a parked database without a kept birth. Without it such a database is refused.
    pub async fn version_line(&self, pool: &str, database: Uuid, history: Option<&StoredSealHistory>) -> Result<Option<FrameCoordinates>> {
        let (log, observed) = self.observe(&Pool::new(pool), database).await?;
        observed_line(&log, &observed, history.map(StoredSealHistory::store)).await
    }

    pub async fn birth_feed_key(&self, database: Uuid) -> Result<Option<Vec<u8>>> {
        let named = self.registers.control_records().named(&self.cell, Db(database)).await?;
        Ok(named.map(|record| rtdb_domain::feed_key::at_birth(&record.value.feed_key, database)))
    }

    /// `database` and the key it was born with, if its audience admits `member`.
    pub async fn admitted_birth_feed_key(
        &self, database: Uuid, member: Option<rtdb_domain::tenant::TenantMember<'_>>,
    ) -> Result<Option<(AdmittedDatabase, Vec<u8>)>> {
        let binding = self.registers.control_records().binding(&self.cell, Db(database)).await?;
        Ok(binding.filter(|binding| binding.access.admits(member))
            .map(|binding| (AdmittedDatabase::admitted(database), rtdb_domain::feed_key::at_birth(&binding.birth.feed_key, database))))
    }

    /// Reads the live database again after directory coverage has been checked. One that ended answers how it ended.
    pub async fn confirm_database_route(&self, database: Uuid, route: &DatabaseRoute) -> Result<std::result::Result<(), NameGone>> {
        let (_, observed) = self.observe(&route.pool, database).await?;
        observed.record.value.require_not_moving()?;
        let records = self.registers.control_records();
        if observed.standing.is_ended() { return Ok(Err(head_evidence::ended(&records, &self.cell, observed.db).await?)); }
        let current = records.read_route(&self.cell, observed.db).await?;
        let pool_eq = current.as_ref().is_some_and(|current| current.value.pool == route.pool);
        let gen_eq = current.as_ref().is_some_and(|current| current.value.generation == route.generation);
        if !head_access_step::route_confirmation_matches(!observed.left(), current.is_some(), pool_eq, gen_eq) {
            return Err(Anomaly::from_code(rtdb_cell_registers::errors::MOVE_IN_FLIGHT, "The database route changed during confirmation"));
        }
        Ok(Ok(()))
    }

    /// Reopens the source departure and current verified destination for a caller whom the birth `admits` and whose grant
    /// `covers` the route's pool and the birth key. Anybody else gets `None`, before the standing is read.
    pub async fn moved_from(
        &self, source_pool: &str, database: Uuid, admits: impl FnOnce(&AttachmentAccess) -> bool,
        covers: impl FnOnce(&Pool, &[u8]) -> Result<bool>,
    ) -> Result<Option<rtdb_cell_registers::records::RouteRecord>> {
        let db = Db(database);
        let records = self.registers.control_records();
        let source = Pool::new(source_pool);
        let Some(named) = records.binding(&self.cell, db).await? else { return Ok(None); };
        if named.access.is_hidden() || !admits(&named.access) { return Ok(None); }
        if !records.has_move_from(&self.cell, &source, db).await? {
            return Ok(None);
        }
        let current = records.read_route(&self.cell, db).await?.map(|route| (route.value.pool == source, route));
        let Some(route) = head_access_step::destination_step(current) else { return Ok(None) };
        if !covers(&route.value.pool, &rtdb_domain::feed_key::at_birth(&named.birth.feed_key, database))? { return Ok(None); }
        self.confirmed_departure(&records, &source, db).await
    }

    async fn confirmed_departure(
        &self, records: &ControlRecords, source: &Pool, db: Db,
    ) -> Result<Option<rtdb_cell_registers::records::RouteRecord>> {
        let Some(record) = records.read_standing(&self.cell, db).await? else { return Ok(None) };
        let life = if record.value.standing()?.is_ended() { HeadLife::Ended } else { HeadLife::Live };
        Ok(match records.departure(&self.cell, source, db, life).await? {
            Departure::Moved(route) => Some(route),
            Departure::Gone => None,
        })
    }

    pub async fn seal_history_read(&self, pool: &str, database: AdmittedDatabase) -> Result<SealHistoryRead> {
        let pool = Pool::new(pool);
        let log = self.logs.of(&pool).await?;
        Ok(SealHistoryRead::new(self.registers.control_records(), self.cell.clone(), pool, log, Db(database.uuid())))
    }

    pub async fn restore_chain(
        &self, pool: &str, database: AdmittedDatabase, writer_epoch: Option<u64>,
        history: &StoredSealHistory, from_marker: Option<u64>, limit: usize,
    ) -> std::result::Result<RestoreChainPage<KeptRestore, FloorEvidence>, HistoryError<RouteGeneration>> {
        self.seal_history_read(pool, database).await?.restore_chain(history, writer_epoch, from_marker, limit).await
    }
}

#[cfg(test)]
mod tests {
    use rtdb_cell_registers::records::{NameRecord, NamedRecord};
    use rtdb_history::attachment::tenant_access::TenantAccess;

    use super::*;
    use crate::test_support::{cell_logs::CellLogs, hosted_cell::HostedCell};

    struct OnePool(ScopedLog);

    #[test]
    fn lineage_needs_a_writing_or_parked_log_and_an_unchanged_revision() {
        assert!(head_access_step::lineage_readable(true, false));
        assert!(head_access_step::lineage_readable(false, true));
        assert!(!head_access_step::lineage_readable(false, false));
        assert!(head_access_step::head_stood_still(7, 7));
        assert!(!head_access_step::head_stood_still(7, 8));
    }

    #[test]
    fn a_foreign_floor_requires_departure_evidence_even_for_an_ended_database() {
        use head_access_step::{FloorAction, floor_action};

        assert!(matches!(floor_action(false, true), FloorAction::Departure));
        assert!(matches!(floor_action(false, false), FloorAction::Departure));
        assert!(matches!(floor_action(true, true), FloorAction::Ended));
        assert!(matches!(floor_action(true, false), FloorAction::Read));
    }

    #[async_trait::async_trait]
    impl PoolLogs for OnePool {
        async fn of(&self, _: &Pool) -> Result<ScopedLog> { Ok(self.0.clone()) }
    }

    fn gone<T>(told: Result<std::result::Result<T, BindingRefusal>>) -> NameGone {
        match told.unwrap() {
            Err(BindingRefusal::Gone(gone)) => gone,
            Err(BindingRefusal::Unauthorized) => panic!("the caller may read the database"),
            Ok(_) => panic!("no name binds the database"),
        }
    }

    #[tokio::test]
    async fn a_binding_that_no_record_ends_tells_the_end_of_its_standing() {
        let registers = DueStore::in_memory();
        let host = HostedCell::reclaiming_in(Arc::new(|| Timestamp(10)), registers.directory().shared().clone());
        let scope = CellLogs::scope();
        let (cell, pool) = (Cell::new(scope.cell.as_str()), Pool::new(scope.pool.name.as_str()));
        let records = registers.control_records();
        let db = Db(Uuid::from_u128(44));
        let statement = rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap();
        let birth = NamedRecord { birth_access: Some(TenantAccess::Open), ..NamedRecord::new("stopped", statement) };
        records.create_named(&cell, db, &birth).await.unwrap();
        records.claim_route(&cell, "stopped", &pool, db, true).await.unwrap();
        let access = HeadAccess::new(registers, Arc::new(OnePool(host.logs().observer_pool())), None, cell);

        assert_eq!(gone(access.binding(db.0, None, |_| Ok(true)).await), NameGone::UnderWay, "no standing is there yet");
        host.create(db.0).await;
        assert_eq!(gone(access.binding(db.0, None, |_| Ok(true)).await), NameGone::UnderWay, "the name is bound last");
        host.logs().end(db.0).await.unwrap();
        assert_eq!(gone(access.binding(db.0, None, |_| Ok(true)).await), NameGone::Dropped);
        assert_eq!(gone(access.owner_feed_binding(db.0, None, Some("stopped")).await), NameGone::Dropped);
    }

    #[tokio::test]
    async fn after_disposal_the_birth_key_alone_tells_no_other_tenant_and_no_other_pool_of_the_end() {
        use rtdb_cell_registers::records::{DatabaseEnd, EndedAccess, EndedAt, EndedDatabase};
        use rtdb_domain::{names::CellName, tenant::{TenantMember, PrincipalIdentity, DatabaseAudience}};

        let registers = DueStore::in_memory();
        let host = HostedCell::reclaiming_in(Arc::new(|| Timestamp(10)), registers.directory().shared().clone());
        let scope = CellLogs::scope();
        let (cell, pool) = (Cell::new(scope.cell.as_str()), Pool::new(scope.pool.name.as_str()));
        let records = registers.control_records();
        let realm = CellName::try_from(cell.to_string()).unwrap();
        let tenant = |cell, byte| TenantMember::CapabilityKey { cell, key_digest: [byte; 32] };
        let audience = DatabaseAudience::provision(PrincipalIdentity::from_member(&realm, tenant(&realm, 1)).unwrap(), None).unwrap();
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
        let registers = DueStore::in_memory();
        let host = HostedCell::reclaiming_in(Arc::new(|| Timestamp(10)), registers.directory().shared().clone());
        let scope = CellLogs::scope();
        let (cell, pool) = (Cell::new(scope.cell.as_str()), Pool::new(scope.pool.name.as_str()));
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
            assert_eq!(told("orders", None).await, NameGone::UnderWay, "a live database is no drop");
        }
        put(NameRecord::bound(other)).await;
        assert_eq!(told("orders", Some("orders")).await, NameGone::Rebound(*other.0.as_bytes()));
        host.logs().end(db.0).await.unwrap();
        assert_eq!(told("orders", Some("orders")).await, NameGone::Dropped);
        assert_eq!(told("elsewhere", None).await, NameGone::Unknown);
    }
}
