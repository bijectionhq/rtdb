use std::sync::Arc;

use logkeeper_contract::{DbRef, Head, Lsn, PoolId, Refusal};
use rtdb_log::{DatabaseLog, head_feed::{HeadFeed, notifier::FeedListener}};
use rtdb_store::directory::{Cell, Db, Pool};
use crate::registers::Registers;
use rtdb_store::directory::registers::suspension::{Resume, Suspension, SuspensionRecord, SuspensionRegisters};
use {rtdb_value::error::{Anomaly, Result}, rtdb_log::sealed_frame::SealedFrames};
use rtdb_log::frame_header::ForkFilterOpening;
use rtdb_writer::DomainStorage;
use rtdb_log::feed_key::FeedInterval;
use uuid::Uuid;

use crate::PoolLogs;
use crate::grant_roots::GrantRotations;
use crate::head_evidence::{self, BindingRefusal, ConfirmedHead};
use crate::pool_watch::{ChangeKind, HeadChange, KeeperWatch, PoolWatchLog};
use crate::seal_history::{HistoryError, HistoryStart, SealHistory};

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

pub struct Binding {
    pub database: Uuid,
    pub pool: String,
    pub feed_key: Vec<u8>,
}

pub enum ServingEpoch {
    Current(u64),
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

    pub fn seal_history_read(&self, pool: &str, database: Uuid) -> Result<SealHistoryRead> {
        Ok(SealHistoryRead(self.logs.of(&Pool::new(pool))?.database(database)))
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
    pub time_micros: Option<i64>,
    pub frame_digest: Option<[u8; 32]>,
    pub sealed: Option<&'a [u8]>,
}

impl<'a> From<&'a Suspension> for SuspensionEvidence<'a> {
    fn from(suspension: &'a Suspension) -> Self {
        Self {
            database: *suspension.scope.database_id.0.as_bytes(), writer_epoch: suspension.scope.writer_epoch,
            retry_key: &suspension.retry_key, position: suspension.fence.position, time_micros: suspension.fence.time_micros,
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
