use std::sync::Arc;

use logkeeper_contract::{DbRef, EndCause, Head, Lsn, PoolId, Refusal, Versioned};
use rtdb_log::{DatabaseLog, KeeperWitness, WitnessSource as _, head_feed::{HeadFeed, notifier::FeedListener}, restorable_floor::RestorableFloor, writer_seal::WriterSeal};
use rtdb_store::directory::{Cell, Db, Pool};
use crate::registers::{Registers, name::NameRecord};
use rtdb_store::directory::registers::{named::TenantAccess, suspension::{Resume, Suspension, SuspensionRecord, SuspensionRegisters}, terminal::TerminalEvidence};
use {rtdb_value::error::{Anomaly, Result}, rtdb_log::sealed_frame::SealedFrames};
use rtdb_log::frame_header::ForkFilterOpening;
use rtdb_writer::DomainStorage;
use rtdb_log::feed_key::FeedInterval;
use uuid::Uuid;

use crate::PoolLogs;
use crate::database_handle::{DatabaseHandle, read_capture::CapturedHead, read_files::DatabaseFiles};
use crate::grant_roots::GrantRotations;
use crate::head_evidence::{self, BindingRefusal, ConfirmedHead, NameGone};
use crate::pool_watch::{ChangeKind, HeadChange, KeeperWatch, PoolWatchLog};
use crate::seal_history::{HistoryError, HistoryStart, SealHistory};

mod row_deadlines;
mod footprint;
mod logical_census;
pub use footprint::{FootprintBound, FootprintInventory, FootprintUnknown, RetainedFootprint};
pub use logical_census::{Census, CensusAt, CensusContents, CensusHead, HeldSuspension};
pub use row_deadlines::{PendingRowDues, PendingRowDuesError, PendingRowPosition, PendingRowSelection};

pub struct HeadAccess {
    registers: Registers,
    logs: Arc<dyn PoolLogs>,
    head_feed: Option<(Pool, Arc<HeadFeed>)>,
    keeper_watch: Option<Arc<dyn KeeperWatch>>,
    cell: Cell,
}

pub struct ForkFilterReader {
    pool: Pool,
    storage: DomainStorage,
}

impl ForkFilterReader {
    pub fn new(pool: Pool, storage: DomainStorage) -> Self {
        Self { pool, storage }
    }
}

pub struct DomainRowFeed {
    pool: Pool,
    storage: DomainStorage,
}

impl DomainRowFeed {
    pub fn new(pool: Pool, storage: DomainStorage) -> Self {
        Self { pool, storage }
    }
}

pub struct SealedChangesReader {
    pool: Pool,
    storage: DomainStorage,
}

impl SealedChangesReader {
    pub fn new(pool: Pool, storage: DomainStorage) -> Self {
        Self { pool, storage }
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

    pub fn files(&self) -> DatabaseFiles { self.handle.files() }

    pub fn terminal(&self) -> u64 { self.terminal }

    pub fn pinned_floor(&self) -> RestorableFloor { self.pinned_floor }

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

fn verified_exact(log: &DatabaseLog, witness: WriterSeal, position: u64) -> Option<WriterSeal> {
    let at = Lsn(position);
    let seal = witness.seal.as_ref()?;
    (witness.genesis.db.same_database(&log.db)
        && seal.holds(at)
        && seal.span_valid(witness.genesis.base)
        && seal.verifies_batch(&witness.genesis.header()))
        .then_some(witness)
}
pub struct Binding {
    pub database: Uuid,
    pub pool: String,
    pub feed_key: Vec<u8>,
}

pub enum ServingEpoch {
    Current(u64),
    Moved(String),
    Retired,
    Absent,
    Ended,
}

impl HeadAccess {
    pub fn new(
        registers: Registers, logs: Arc<dyn PoolLogs>, head_feed: Option<(Pool, Arc<HeadFeed>)>,
        keeper_watch: Option<Arc<dyn KeeperWatch>>, cell: Cell,
    ) -> Self {
        Self { registers, logs, head_feed, keeper_watch, cell }
    }

    pub fn cell(&self) -> &str { self.cell.as_str() }

    pub async fn binding(
        &self, database: Uuid, user: Option<&str>, may_read: impl FnOnce(&str) -> bool,
    ) -> Result<std::result::Result<Binding, BindingRefusal>> {
        Ok(head_evidence::binding(&self.registers, &self.cell, Db(database), user, may_read)
            .await?.map(|binding| Binding { database: binding.db.0, pool: binding.pool.to_string(), feed_key: binding.feed_key }))
    }

    /// Authorizes a read of a sealed database, including after a drop during its retention hold,
    /// using the database's original pool and name recorded with its settled terminal decision.
    pub async fn sealed_binding(
        &self, database: Uuid, user: Option<&str>, may_read: impl FnOnce(&str) -> bool,
    ) -> Result<std::result::Result<Binding, BindingRefusal>> {
        let db = Db(database);
        let named = self.registers.shared().named_records().binding(&self.cell, db).await?;
        if let Some(provisioned) = named.as_ref().and_then(|named| named.provisioned.as_ref()) {
            if matches!(provisioned.access, TenantAccess::Hidden) {
                return Ok(Err(BindingRefusal::Gone(NameGone::Unknown)));
            }
            if !provisioned.access.admits(user) {
                return Ok(Err(BindingRefusal::Unauthorized));
            }
        }
        if let Some(terminal) = self.registers.shared().terminals().terminal(&self.cell, db).await?
            && terminal.value.record.replay().is_some()
        {
            if !may_read(&terminal.value.name) {
                return Ok(Err(BindingRefusal::Unauthorized));
            }
            let feed_key = named.map_or_else(Vec::new, |named| named.feed_key);
            return Ok(Ok(Binding { database, pool: terminal.value.pool.to_string(), feed_key }));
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
        self.registers.shared().quarantines().require_clear(&self.cell, db).await?;
        if reader.storage.disposed(database).await? {
            return Err(SealedChangesError::Disposed);
        }
        let log = self.logs.of(&reader.pool)?.database(database);
        let head = match log.head().await {
            Ok(head) => head,
            Err(Refusal::NotFound) => return Err(SealedChangesError::Gone(NameGone::Unknown)),
            Err(error) => return Err(SealedChangesError::Read(keeper_refusal(error))),
        };
        log.check_head(&head.value).map_err(keeper_refusal)?;
        let terminal = match &head.value {
            Head::Hot { .. } | Head::Cold(..) => return Err(SealedChangesError::NotSealed),
            Head::End { cause: EndCause::Moved { to }, .. } => {
                return Err(SealedChangesError::Gone(NameGone::Moved(to.0.as_str().to_owned())));
            }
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
        let now = KeeperWitness::new(&log).bounded_time().await?;
        if now.lower >= retain_until {
            return Err(SealedChangesError::HoldExpired);
        }
        if reader.storage.disposed(database).await? {
            return Err(SealedChangesError::Disposed);
        }
        let pinned_floor = RestorableFloor::from_head(&head).map_err(keeper_refusal)?;
        Ok(SealedHold { head, terminal, pinned_floor })
    }

    /// Opens a terminally sealed database within its retention hold for read-only changes inspection,
    /// refreshing all lineage erase and custody revocation masks afresh.
    pub async fn open_sealed_changes(
        &self, reader: &SealedChangesReader, pool: &str, database: Uuid,
    ) -> std::result::Result<SealedDatabase, SealedChangesError> {
        let hold = self.confirm_sealed_hold(reader, pool, database).await?;
        let log = self.logs.of(&reader.pool)?.database(database);
        let opened = reader.storage.sealed_reader_at_head(log.clone(), hold.head).await?;
        let head = CapturedHead::from(opened.head());
        let handle = DatabaseHandle::open(opened);
        Ok(SealedDatabase {
            head, handle, log, registers: self.registers.clone(), cell: self.cell.clone(),
            terminal: hold.terminal, pinned_floor: hold.pinned_floor,
        })
    }

    pub async fn bound_database(&self, name: &str) -> Result<Option<Uuid>> {
        let Some(route) = self.registers.routes().route(&self.cell, name).await? else { return Ok(None) };
        let observed = self.registers.names().name(&route.value.pool, name).await?;
        Ok(observed.and_then(|held| held.value.serving()).map(|db| db.0))
    }

    pub async fn read(&self, pool: &str, database: Uuid, writer_epoch: Option<u64>, history: Option<&SealHistory>) -> Result<ConfirmedHead> {
        head_evidence::read(self.logs.as_ref(), &self.registers, &self.cell, &Pool::new(pool), Db(database), writer_epoch, history).await
    }

    pub async fn open_fork_filter(
        &self, reader: &ForkFilterReader, pool: &str, database: Uuid, writer_epoch: Option<u64>,
    ) -> Result<Option<ForkFilterOpening>> {
        if reader.pool.as_str() != pool { return Err(keeper_refusal(Refusal::Unreachable)); }
        let db = Db(database);
        self.registers.shared().quarantines().require_clear(&self.cell, db).await?;
        let pool = self.logs.of(&reader.pool)?;
        let opening = reader.storage.open_fork_filter(&pool.database(database)).await?;
        let current = head_evidence::observe(&pool, db).await?;
        if let Some(epoch) = writer_epoch {
            if matches!(current.head.value, Head::End { .. }) { return Err(Anomaly::ended()); }
            head_evidence::require_scope(&self.registers, &self.cell, &pool, db, &current, epoch).await?;
        }
        Ok(opening)
    }

    pub async fn serving_epoch(&self, pool: &str, database: Uuid) -> Result<ServingEpoch> {
        let log = self.logs.of(&Pool::new(pool))?.database(database);
        let (head, epoch) = match log.head_with_epoch().await {
            Ok(head) => head,
            Err(Refusal::NotFound) => return Ok(ServingEpoch::Absent),
            Err(error) => return Err(keeper_refusal(error)),
        };
        Ok(match head.value {
            Head::End { cause: logkeeper_contract::EndCause::Split { .. }, .. } => ServingEpoch::Ended,
            Head::End { cause: logkeeper_contract::EndCause::Moved { to: (pool, _) }, .. } => ServingEpoch::Moved(pool.as_str().to_owned()),
            Head::End { .. } => ServingEpoch::Retired,
            _ => ServingEpoch::Current(epoch),
        })
    }

    fn head_feed(&self, pool: &str) -> Option<&Arc<HeadFeed>> {
        let (own, feed) = self.head_feed.as_ref()?;
        (own.as_str() == pool).then_some(feed)
    }

    pub fn watch_log(&self, pool: &str) -> Result<Option<PoolWatchLog>> {
        let Some(feed) = self.head_feed(pool) else { return Ok(None) };
        Ok(Some(PoolWatchLog::new(self.logs.of(&Pool::new(pool))?, Arc::clone(feed))))
    }

    pub fn feed_signal(&self, pool: &str, ranges: Arc<[FeedInterval]>) -> Option<FeedSignal> {
        let feed = self.head_feed(pool)?;
        Some(FeedSignal(feed.notifier().listen_ranges(&PoolId::new(pool)?, ranges)))
    }

    pub fn database_feed_signal(&self, pool: &str, key: &[u8], database: Uuid) -> Option<FeedSignal> {
        let feed = self.head_feed(pool)?;
        Some(FeedSignal(feed.notifier().listen_database(&PoolId::new(pool)?, key, database.as_u128())))
    }

    pub fn grant_rotations(&self, pool: &str) -> Option<GrantRotations> {
        let feed = self.head_feed(pool)?;
        let pool = self.logs.of(&Pool::new(pool)).ok()?.scope.pool;
        Some(GrantRotations::new(Arc::clone(feed), pool))
    }

    pub fn keeper_watch(&self) -> Option<&dyn KeeperWatch> {
        self.keeper_watch.as_deref()
    }

    pub async fn birth_feed_key(&self, database: Uuid) -> Result<Option<Vec<u8>>> {
        let named = self.registers.shared().named_records().named(&self.cell, Db(database)).await?;
        Ok(named.map(|record| rtdb_log::feed_key::at_birth(&record.value.feed_key, database)))
    }

    /// Confirms whether `database` previously stood in `source_pool` and moved to another pool.
    /// Returns its birth feed key and destination pool only when `database` is visible and either
    /// `source_pool`'s name register or head register records a move of `database` out of `source_pool`.
    pub async fn moved_from(&self, source_pool: &str, database: Uuid) -> Result<Option<(Vec<u8>, String)>> {
        let db = Db(database);
        let Some(named) = self.registers.shared().named_records().binding(&self.cell, db).await? else {
            return Ok(None);
        };
        if named.provisioned.as_ref().is_some_and(|provisioned| matches!(provisioned.access, TenantAccess::Hidden)) {
            return Ok(None);
        }
        let birth_key = rtdb_log::feed_key::at_birth(&named.feed_key, database);
        let source = Pool::new(source_pool);
        if let Some(observed) = self.registers.names().name(&source, &named.name).await?
            && let NameRecord::Moved { db: moved, pool } = observed.value
            && moved == db
        {
            return Ok(Some((birth_key, pool.to_string())));
        }
        if let Ok(pool_log) = self.logs.of(&source) {
            match pool_log.database(database).head().await {
                Ok(head) => {
                    if let Head::End { cause: EndCause::Moved { to: (dest, _) }, .. } = head.value {
                        return Ok(Some((birth_key, dest.as_str().to_owned())));
                    }
                }
                Err(Refusal::NotFound) => {}
                Err(error) => return Err(keeper_refusal(error)),
            }
        }
        Ok(None)
    }

    pub fn seal_history_read(&self, pool: &str, database: Uuid) -> Result<SealHistoryRead> {
        Ok(SealHistoryRead(self.logs.of(&Pool::new(pool))?.database(database)))
    }

    pub async fn restore_chain(
        &self, pool: &str, database: Uuid, writer_epoch: Option<u64>,
        history: &SealHistory, from_marker: Option<u64>, limit: usize,
    ) -> std::result::Result<crate::seal_history::RestoreChainPage, HistoryError> {
        let pool_log = self.logs.of(&Pool::new(pool))?;
        let db = Db(database);
        if let Some(epoch) = writer_epoch {
            let observed = head_evidence::observe(&pool_log, db).await?;
            match &observed.head.value {
                Head::End { cause: EndCause::Moved { to: (dest, _) }, .. } => {
                    return Err(HistoryError::Moved(dest.as_str().to_owned()));
                }
                Head::End { end, .. } => return Err(HistoryError::Retired(end.0)),
                _ => head_evidence::require_scope(&self.registers, &self.cell, &pool_log, db, &observed, epoch).await?,
            }
        }
        history.restore_chain(&pool_log.database(database), &self.registers, from_marker, limit).await
    }

    pub fn domain_row_feed(&self, feed: DomainRowFeed) -> Arc<dyn crate::pool_watch::row_feed::RowFeedReader> {
        Arc::new(crate::pool_watch::row_feed::DomainRowFeedReader::new(
            feed.pool,
            self.cell.clone(),
            self.registers.clone(),
            Arc::clone(&self.logs),
            feed.storage,
        ))
    }
}

pub struct FeedSignal(FeedListener);

impl FeedSignal {
    pub async fn changed(&mut self) { self.0.changed().await; }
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

pub enum SuspensionChange {
    Suspended(Suspension),
    Resumed { resume: Resume, successor_epoch: u64 },
}

pub fn suspension_change(change: &HeadChange) -> Result<Option<SuspensionChange>> {
    let database = Db(rtdb_log::log_address::database(&change.db));
    Ok(match SuspensionRegisters::decode_feed_change(&change.detail)? {
        SuspensionRecord::Suspended { suspension, .. }
            if change.kind == ChangeKind::Suspended && suspension.scope.database_id == database =>
            Some(SuspensionChange::Suspended(suspension)),
        SuspensionRecord::Resumed { resume, successor_epoch, .. }
            if change.kind == ChangeKind::Resumed && resume.suspension.scope.database_id == database =>
            Some(SuspensionChange::Resumed { resume, successor_epoch }),
        _ => None,
    })
}
