//! The PostgreSQL source's driver: it reads a snapshot and then the change stream, and hands each batch to the
//! database's writer through its ingest port (`dev/doc/multi-external-sources.md`).

use std::{sync::Arc, time::Duration};
use async_trait::async_trait;
use rtdb_columnar::{MemoryBudget, MemoryReservation};
use rtdb_index::fold_meta::{PgPosition, SourceCursor, SourcePosition};
use rtdb_tx::external_source::{IngestBatch, IngestPort, IngestRow, Ingested, SourceStart};
use rtdb_types::{Anomaly, AnomalyCategory, Result, Timestamp};
use tokio::sync::watch;
use tokio_util::sync::CancellationToken;
use crate::{decoder::DecodedTransaction, ConfirmationState, DirectMirror, Lsn, PgChange, PgIndexer, Remote, SourceConfig, config::DIRECT_MIRROR_TYPE, snapshot::{SnapshotReader, drop_slot, publication_exists}, stream::ChangeStream, wire::protocol};

#[derive(Clone, Debug)]
pub struct ReconnectPolicy { pub initial_delay: Duration, pub maximum_delay: Duration, pub jitter: f64, pub reset_after: Duration }
impl Default for ReconnectPolicy { fn default() -> Self { Self { initial_delay: Duration::from_secs(1), maximum_delay: Duration::from_secs(30), jitter: 0.5, reset_after: Duration::from_secs(600) } } }
impl ReconnectPolicy {
    pub fn validate(&self) -> Result<()> { if self.initial_delay.is_zero() || self.maximum_delay < self.initial_delay || self.reset_after.is_zero() || !self.jitter.is_finite() || !(0.0..=1.0).contains(&self.jitter) { Err(Anomaly::incorrect("xtdb.postgres/invalid-reconnect-policy", "Reconnect delays and jitter are out of range")) } else { Ok(()) } }
    pub fn delay_after(&self, failures: u32, random: f64) -> Duration {
        if failures == 0 { return Duration::ZERO; }
        let factor = 1u32.checked_shl(failures.saturating_sub(1)).unwrap_or(u32::MAX);
        let delay = self.initial_delay.saturating_mul(factor).min(self.maximum_delay);
        delay.mul_f64(1.0 - self.jitter * random.clamp(0.0, 1.0))
    }
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SourcePhase { Starting, Snapshot, Connecting, Streaming, Stopped }
#[derive(Clone, Debug)]
pub struct SourceStatus { pub phase: SourcePhase, pub events: u64, pub commits: u64, pub last_commit_time: Option<Timestamp>, pub last_commit_lag_seconds: Option<f64>, pub received: Lsn, pub held: Lsn, pub confirmed: Lsn }
struct Applied { events: usize, commit_time: Option<Timestamp> }

#[derive(Clone)]
pub struct SourceObserver(Arc<SourceObservation>);
struct SourceObservation {
    status: watch::Receiver<SourceStatus>, remote: Remote, slot: String, memory: Arc<MemoryBudget>, assignment: CancellationToken, _reservation: Arc<MemoryReservation>,
}
impl SourceObserver {
    pub fn status(&self) -> SourceStatus { let mut status = self.0.status.borrow().clone(); if self.0.assignment.is_cancelled() { status.phase = SourcePhase::Stopped; } status }
    pub fn watch_status(&self) -> watch::Receiver<SourceStatus> { self.0.status.clone() }
    pub async fn wal_lag_bytes(&self) -> Result<Option<i64>> {
        if self.0.assignment.is_cancelled() || !matches!(self.0.status.borrow().phase, SourcePhase::Snapshot | SourcePhase::Connecting | SourcePhase::Streaming) { return Ok(None); }
        tokio::select! {
            biased;
            _ = self.0.assignment.cancelled() => Ok(None),
            result = async {
                let _query_charge = self.0.memory.reserve(self.0.slot.len().checked_mul(8).and_then(|bytes| bytes.checked_add(1024)).ok_or_else(observer_overflow)?)?;
                let mut connection = crate::wire::Connection::open(&self.0.remote, false, Arc::clone(&self.0.memory)).await?;
                let query = format!("SELECT pg_wal_lsn_diff(pg_current_wal_lsn(), confirmed_flush_lsn)::bigint FROM pg_replication_slots WHERE slot_name = {}", crate::config::literal(&self.0.slot)?);
                let result = connection.query(&query).await?;
                result.rows.first().map(|row| row.cell(0)).transpose()?.flatten().map(|value| value.parse().map_err(crate::wire::protocol)).transpose()
            } => result,
        }
    }
}

pub struct SourceDriver {
    remote: Remote, config: SourceConfig, indexer: Arc<dyn PgIndexer>, memory: Arc<MemoryBudget>, reconnect: ReconnectPolicy, status: watch::Sender<SourceStatus>, sampling: CancellationToken,
    metrics: Option<Arc<dyn crate::SourceMetrics>>,
}
impl SourceDriver {
    pub fn new(remote: Remote, config: SourceConfig, memory: Arc<MemoryBudget>, indexer: Option<Arc<dyn PgIndexer>>) -> Result<Self> {
        remote.validate()?; config.validate()?;
        let indexer = match indexer {
            Some(indexer) => indexer,
            None if config.indexer.type_url == DIRECT_MIRROR_TYPE => Arc::new(DirectMirror),
            None => return Err(Anomaly::incorrect("xtdb.postgres/unknown-indexer", "A registered native indexer is required for this source configuration")),
        };
        let status = watch::channel(SourceStatus { phase: SourcePhase::Starting, events: 0, commits: 0, last_commit_time: None, last_commit_lag_seconds: None, received: Lsn(0), held: Lsn(0), confirmed: Lsn(0) }).0;
        Ok(Self { remote, config, indexer, memory, reconnect: ReconnectPolicy::default(), status, sampling: CancellationToken::new(), metrics: None })
    }
    pub fn with_metrics(mut self, metrics: Arc<dyn crate::SourceMetrics>) -> Self { self.metrics = Some(metrics); self }
    pub fn with_reconnect_policy(mut self, policy: ReconnectPolicy) -> Result<Self> { policy.validate()?; self.reconnect = policy; Ok(self) }
    pub fn watch_status(&self) -> watch::Receiver<SourceStatus> { self.status.subscribe() }
    pub fn observer(&self) -> Result<SourceObserver> {
        let bytes = [&self.remote.hostname, &self.remote.database, &self.remote.username, &self.remote.password, &self.config.slot_name]
            .into_iter().try_fold(2048usize, |bytes, value| bytes.checked_add(value.len()).ok_or_else(observer_overflow))?;
        let reservation = self.memory.reserve(bytes)?;
        Ok(SourceObserver(Arc::new(SourceObservation { status: self.status.subscribe(), remote: self.remote.clone(), slot: self.config.slot_name.clone(),
            memory: Arc::clone(&self.memory), assignment: self.sampling.clone(), _reservation: reservation })))
    }
    async fn run_inner(&self, start: SourceStart, port: &dyn IngestPort) -> Result<()> {
        if !publication_exists(&self.remote, &self.config, Arc::clone(&self.memory)).await? { return Err(Anomaly::incorrect("xtdb.postgres/missing-publication", "Publication does not exist on the upstream; create it before attaching the source")); }
        let (bound_at, resume) = match start.cursor {
            None => (start.bound_at, self.snapshot(start.bound_at, port).await?),
            // An exported snapshot dies with the session that exported it, so a snapshot this driver did not finish is
            // read afresh under a new binding rather than resumed against a different one.
            Some(SourceCursor::Pg(PgPosition::Snapshot { .. })) => {
                let restarted = port.restart(start.bound_at, None).await?;
                (restarted.bound_at, self.snapshot(restarted.bound_at, port).await?)
            }
            Some(SourceCursor::Pg(PgPosition::Stream { lsn })) => (start.bound_at, Lsn(lsn.saturating_sub(1))),
            Some(SourceCursor::Partitions(_)) => return Err(Anomaly::incorrect("rtdb/source-cursor-kind", "A PostgreSQL source reads an LSN cursor")),
        };
        self.stream(bound_at, port, resume).await
    }
    /// The rows `transaction` maps to, each at `position`.
    pub(crate) fn rows(&self, transaction: &DecodedTransaction, position: PgPosition) -> Result<Vec<IngestRow>> {
        let committed_at = transaction.commit_time.ok_or_else(|| protocol("A PostgreSQL change has no commit time"))?;
        let changes = transaction.to_rows(&self.memory)?;
        let mut rows = Vec::with_capacity(changes.operations.len());
        for operation in &changes.operations {
            let change = PgChange { table: &operation.table, kind: operation.kind, row: &operation.row, committed_at };
            rows.extend(self.indexer.index(&change)?.into_iter().map(|write| IngestRow { position: SourcePosition::Pg(position), write }));
        }
        Ok(rows)
    }
    async fn ingest(&self, port: &dyn IngestPort, batch: IngestBatch, events: usize, commit_time: Option<Timestamp>) -> Result<()> {
        if let Ingested::Committed { .. } = port.ingest(batch).await? {
            self.record_applied(Applied { events, commit_time });
        }
        Ok(())
    }
    /// Reads the snapshot under the binding made at `bound_at`, batch by batch, and answers the LSN the stream resumes
    /// after. Each batch's cursor is the next batch's position; the last moves the cursor to the stream.
    async fn snapshot(&self, bound_at: u64, port: &dyn IngestPort) -> Result<Lsn> {
        self.status.send_modify(|status| status.phase = SourcePhase::Snapshot);
        drop_slot(&self.remote, &self.config, Arc::clone(&self.memory)).await?;
        let mut snapshot = SnapshotReader::open(&self.remote, &self.config, Arc::clone(&self.memory)).await?;
        let lsn = snapshot.lsn;
        let mut batch_seq = 0u64;
        while let Some(transaction) = snapshot.next_batch().await? {
            let rows = self.rows(&transaction, PgPosition::Snapshot { lsn: lsn.0, batch_seq })?;
            batch_seq += 1;
            let end = SourceCursor::Pg(PgPosition::Snapshot { lsn: lsn.0, batch_seq });
            self.ingest(port, IngestBatch { bound_at, rows, end }, transaction.row_count(), transaction.commit_time).await?;
        }
        let end = SourceCursor::Pg(PgPosition::Stream { lsn: lsn.0.saturating_add(1) });
        port.ingest(IngestBatch { bound_at, rows: Vec::new(), end }).await?;
        snapshot.finish().await?;
        Ok(lsn)
    }
    /// Streams the changes committed after `resume`. Upstream is acknowledged only through what the writer committed,
    /// which the keepers acknowledged before the port answered.
    async fn stream(&self, bound_at: u64, port: &dyn IngestPort, resume: Lsn) -> Result<()> {
        let mut confirmation = ConfirmationState::new(resume, Some(resume));
        let mut failures = 0u32; let mut random = uuid::Uuid::new_v4().as_u128() as u64;
        loop {
            self.status.send_modify(|status| status.phase = SourcePhase::Connecting);
            random = random.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
            let delay = self.reconnect.delay_after(failures, (random >> 11) as f64 / ((1u64 << 53) as f64));
            tokio::time::sleep(delay).await;
            let mut stream = match ChangeStream::open(&self.remote, &self.config, confirmation.held(), Arc::clone(&self.memory)).await {
                Ok(stream) => stream,
                Err(error) if retryable(&error) => { failures = failures.saturating_add(1); continue; }
                Err(error) => return Err(error),
            };
            let opened = tokio::time::Instant::now();
            let mut interval = tokio::time::interval(self.remote.status_interval); interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            self.status.send_modify(|status| status.phase = SourcePhase::Streaming);
            let mut force = true;
            let failure = loop {
                let permit = confirmation.acknowledgement();
                if force || permit.through() > confirmation.confirmed() {
                    if let Err(error) = stream.acknowledge(&permit).await { break error; }
                    confirmation.confirmed_through(permit.through());
                }
                self.status.send_modify(|status| { status.received = confirmation.received(); status.held = confirmation.held(); status.confirmed = confirmation.confirmed(); });
                force = tokio::select! {
                    update = stream.read() => match update {
                        Ok(update) => {
                            confirmation.received_through(update.received);
                            if let Some(transaction) = update.transaction.filter(|transaction| transaction.lsn > confirmation.held()) {
                                failures = 0;
                                let lsn = transaction.lsn;
                                let rows = self.rows(&transaction, PgPosition::Stream { lsn: lsn.0 })?;
                                let end = SourceCursor::Pg(PgPosition::Stream { lsn: lsn.0.saturating_add(1) });
                                self.ingest(port, IngestBatch { bound_at, rows, end }, transaction.row_count(), transaction.commit_time).await?;
                                confirmation.submitted(lsn);
                                confirmation.adopted(Some(lsn));
                            }
                            update.reply_requested
                        }
                        Err(error) => break error,
                    },
                    _ = interval.tick() => true,
                };
            };
            drop(stream);
            if !retryable(&failure) { return Err(failure); }
            if opened.elapsed() >= self.reconnect.reset_after { failures = 0; }
            failures = failures.saturating_add(1);
        }
    }
    fn record_applied(&self, applied: Applied) {
        let lag = applied.commit_time.map(|time| commit_lag_seconds(chrono::Utc::now().timestamp_millis(), time));
        self.status.send_modify(|status| { status.events = status.events.saturating_add(applied.events as u64); status.commits = status.commits.saturating_add(1); status.last_commit_time = applied.commit_time; status.last_commit_lag_seconds = lag; });
        if let Some(metrics) = &self.metrics { metrics.applied(applied.events, lag); }
    }
}

#[async_trait]
impl rtdb_tx::external_source::SourceDriver for SourceDriver {
    /// Reads upstream from `start` until `cancellation` fires, handing each batch to `port`.
    async fn run(self: Box<Self>, start: SourceStart, port: Arc<dyn IngestPort>, cancellation: CancellationToken) -> Result<()> {
        let _sampling_region = self.sampling.clone().drop_guard();
        let _metrics_region = self.metrics.as_ref().map(|metrics| metrics.assigned(self.observer()?)).transpose()?;
        let result = tokio::select! { _ = cancellation.cancelled() => Ok(()), result = self.run_inner(start, port.as_ref()) => result };
        self.status.send_modify(|status| status.phase = SourcePhase::Stopped);
        result
    }
}

/// Whether upstream holds changes past `cursor` that the slot has not had acknowledged, asked of the slot's position
/// alone; always for a binding with no cursor or a snapshot it did not finish.
pub async fn upstream_past(remote: &Remote, config: &SourceConfig, memory: Arc<MemoryBudget>, cursor: Option<&SourceCursor>) -> Result<bool> {
    let Some(SourceCursor::Pg(PgPosition::Stream { .. })) = cursor else { return Ok(true) };
    let mut connection = crate::wire::Connection::open(remote, false, memory).await?;
    let query = format!("SELECT pg_wal_lsn_diff(pg_current_wal_lsn(), confirmed_flush_lsn) > 0 FROM pg_replication_slots WHERE slot_name = {}", crate::config::literal(&config.slot_name)?);
    let result = connection.query(&query).await?;
    Ok(result.rows.first().map(|row| row.cell(0)).transpose()?.flatten() != Some("f"))
}
fn observer_overflow() -> Anomaly { Anomaly::incorrect("xtdb.postgres/allocation-overflow", "PostgreSQL metric observation allocation exceeds range") }
fn commit_lag_seconds(now_millis: i64, commit: Timestamp) -> f64 { now_millis.wrapping_sub(commit.0.div_euclid(1000)) as f64 / 1000.0 }
fn retryable(error: &Anomaly) -> bool { error.category == AnomalyCategory::Unavailable && error.code.starts_with("xtdb.postgres/") }

#[cfg(test)]
mod metric_tests {
    use super::*;
    #[test]
    fn postgres_commit_lag_uses_millisecond_floor_before_subtraction() {
        assert_eq!(commit_lag_seconds(2, Timestamp(1_001)), 0.001);
        assert_eq!(commit_lag_seconds(0, Timestamp(-1)), 0.001);
        assert_eq!(commit_lag_seconds(1, Timestamp(2_001)), -0.001);
    }
    #[test]
    fn retained_source_observer_shares_charge_and_stops_reporting_streaming_after_assignment_cancel() {
        let memory = MemoryBudget::new(1 << 20);
        let mut remote = Remote::new("unused.invalid".into(), "db".into(), "user".into(), "password".into()); remote.ssl = crate::SslMode::Disable;
        let driver = SourceDriver::new(remote, SourceConfig {
            slot_name: "slot".into(),
            publication_name: "publication".into(),
            indexer: prost_types::Any { type_url: DIRECT_MIRROR_TYPE.into(), value: Vec::new() },
            ignore_tables: Default::default(),
        }, Arc::clone(&memory), None).unwrap();
        driver.status.send_modify(|status| status.phase = SourcePhase::Streaming);
        let before = memory.used_bytes();
        let observer = driver.observer().unwrap();
        let retained = memory.used_bytes();
        let clone = observer.clone(); assert_eq!(memory.used_bytes(), retained);
        driver.sampling.cancel(); assert_eq!(observer.status().phase, SourcePhase::Stopped);
        drop(observer); assert_eq!(memory.used_bytes(), retained);
        drop(clone); assert_eq!(memory.used_bytes(), before);
    }
}
