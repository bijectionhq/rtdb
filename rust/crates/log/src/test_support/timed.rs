//! A three-store cluster whose nodes share a test-controlled time interval.

use std::{sync::{Arc, Mutex}, time::Duration};

use bijection_effects::{Entropy, Monotonic};
use bytes::Bytes;
use futures::future::BoxFuture;
use logkeeper::{Log, LogBackend, LogId, LogRef, Refusal, TrustedTime};
use logkeeper_contract::{EvidenceVerifier, SignKind, Signer};
use logkeeper_testkit::SimMonotonic;
use rtdb_domain::{names::{CellName, DomainName}, placement::{PoolId, Scope}};
use rtdb_storage_encoding::coord::DatabaseId;
use rtdb_value::error::Result;

use super::cluster::{Access, MemoryCluster, MemoryNode};
use crate::{Adapter, LostCut, MutationError, Operator, OperatorError, RtdbLog, SourceId, State, StorageRefusal, StoreAdmin, StoreId};

#[derive(Clone)]
pub struct ProvenTime(Arc<Mutex<TrustedTime>>);

impl ProvenTime {
    pub fn new(skew_us: u64) -> Self {
        Self(Arc::new(Mutex::new(TrustedTime { bound_us: 0, skew_us })))
    }

    /// Move the lower bound while keeping the same uncertainty.
    pub fn set(&self, micros: i64) { self.0.lock().unwrap().bound_us = micros.try_into().unwrap(); }

    pub fn set_interval(&self, lower: i64, upper: i64) {
        assert!(lower <= upper, "the keepers prove an interval");
        let bound_us = u64::try_from(lower).unwrap();
        *self.0.lock().unwrap() = TrustedTime { bound_us, skew_us: upper.abs_diff(lower) };
    }
}

/// Refuse the next step from this point on, as a segment still needed for a read would.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum TrimPause {
    Checkpoint,
    Retirement,
}

fn still_needed<'a, T: 'a>(cursor: &logkeeper::LogCursor) -> BoxFuture<'a, std::result::Result<T, logkeeper::WriteError>> {
    let why = logkeeper::Precondition::StillNeeded { through: cursor.through() };
    Box::pin(async move { Err(logkeeper::WriteError::Refused(logkeeper::Refusal::Precondition(why))) })
}

struct Timed {
    log: Log,
    time: ProvenTime,
    trim_pause: Arc<Mutex<Option<TrimPause>>>,
}

impl LogBackend for Timed {
    fn client(&self) -> &Log { &self.log }
    fn log_ref_of(&self, id: LogId) -> LogRef { self.log.log_ref_of(id) }
    fn reader(&self) -> logkeeper::LogReader { self.log.reader() }
    fn writer(&self) -> logkeeper::LogWriter { self.log.writer() }
    fn admin(&self) -> logkeeper::Admin { self.log.admin() }

    fn trusted_time(&self) -> BoxFuture<'_, std::result::Result<TrustedTime, Refusal>> {
        let sample = *self.time.0.lock().unwrap();
        Box::pin(async move { Ok(sample) })
    }

    fn install_checkpoint<'a>(
        &'a self, cursor: &'a logkeeper::LogCursor, root: logkeeper::Digest32,
    ) -> BoxFuture<'a, std::result::Result<logkeeper::DurableRoot, logkeeper::WriteError>> {
        if *self.trim_pause.lock().unwrap() == Some(TrimPause::Checkpoint) { return still_needed(cursor); }
        LogBackend::install_checkpoint(&self.log, cursor, root)
    }

    fn advance_trim<'a>(
        &'a self, cursor: &'a logkeeper::LogCursor, root: logkeeper::Digest32,
    ) -> BoxFuture<'a, std::result::Result<logkeeper::TrimProgress, logkeeper::WriteError>> {
        if self.trim_pause.lock().unwrap().is_some() { return still_needed(cursor); }
        LogBackend::advance_trim(&self.log, cursor, root)
    }
}

struct TestOperator(Signer);

#[async_trait::async_trait]
impl Operator for TestOperator {
    async fn destruction_signature(
        &self, cell: &CellName, _: &DomainName, source: SourceId, store: StoreId,
    ) -> std::result::Result<[u8; 64], OperatorError> {
        let mut message = Vec::new();
        crate::admin::append_store(&mut message, cell, source, store);
        Ok(self.0.sign(SignKind::StoreDestroyed, &message))
    }
}

#[derive(Clone)]
pub struct TimedCluster {
    media: MemoryCluster,
    scope: Scope,
    time: ProvenTime,
    clock: Arc<dyn Monotonic>,
    entropy: Arc<dyn Entropy>,
    operator: Arc<TestOperator>,
    trim_pause: Arc<Mutex<Option<TrimPause>>>,
}

impl TimedCluster {
    pub fn new(quiet: Duration, entropy: Arc<dyn Entropy>, time: ProvenTime) -> Self {
        Self::with_monotonic(quiet, Arc::new(SimMonotonic::new()), entropy, time)
    }

    pub fn with_monotonic(quiet: Duration, clock: Arc<dyn Monotonic>, entropy: Arc<dyn Entropy>, time: ProvenTime) -> Self {
        let scope = Scope {
            cell: "test".to_owned().try_into().unwrap(),
            pool: PoolId::new("domain".to_owned().try_into().unwrap(), "test".to_owned().try_into().unwrap()),
        };
        let mut media = MemoryCluster::new(
            scope.cell.as_str(), scope.pool.domain.as_str(), 3, quiet, 1_800_000_000_000_000,
        ).unwrap();
        let operator = Arc::new(TestOperator(Signer::from_seed(&[45; 32])));
        media.config.operator_key = Some(operator.0.public_key());
        Self { media, scope, time, clock, entropy, operator, trim_pause: Arc::new(Mutex::new(None)) }
    }

    pub fn set_interval(&self, lower: i64, upper: i64) { self.time.set_interval(lower, upper); }

    pub fn pause_trim_at(&self, step: Option<TrimPause>) { *self.trim_pause.lock().unwrap() = step; }

    pub fn identities(&self) -> Arc<dyn EvidenceVerifier> { self.media.identities() }

    pub fn log(&self, node: u8) -> Arc<dyn RtdbLog> {
        let id = u128::from(node) + 1;
        let mut key = [0x4e; 32];
        key[16..].copy_from_slice(&id.to_be_bytes());
        let log = self.media.client(&self.scope, MemoryNode {
            id, key, access: Access::Writer, monotonic: self.clock.clone(), entropy: self.entropy.clone(), wall: self.media.wall(),
        }).unwrap();
        Arc::new(Adapter::bind(Timed { log, time: self.time.clone(), trim_pause: Arc::clone(&self.trim_pause) }))
    }

    /// Close at the committed tip without retiring the segment keys.
    pub async fn close(&self, database: DatabaseId) -> Result<()> {
        let log = self.log(0);
        let writer = log.open_writer(database).await.map_err(MutationError::anomaly)?;
        let through = log.tip(database).await.map_err(StorageRefusal::anomaly)?;
        writer.0.end(logkeeper::Lsn(through.0), Bytes::new()).await.map_err(|why| MutationError::from(why).anomaly())?;
        Ok(())
    }

    /// Destroy two stores of the open generation, attest their exact incarnations and replace the lost disks.
    /// Use the caller's admin handle so it relinquishes any writer it holds.
    pub async fn declare_loss(&self, log: &dyn RtdbLog, database: DatabaseId) -> Result<LostCut> {
        let state = log.state(database).await.map_err(StorageRefusal::anomaly)?
            .ok_or_else(|| StorageRefusal::NotFound.anomaly())?;
        let State::Writing(generation) = state else { return Err(StorageRefusal::Invalid.anomaly()) };
        let keepers = &self.media.keepers;
        let destroyed: Vec<_> = keepers.members().into_iter()
            .filter(|member| keepers.state(member.keeper, generation.segment()).is_some()).take(2).collect();
        if destroyed.len() != 2 { return Err(StorageRefusal::IntegrityFault.anomaly()); }
        let admin = log.admin();
        let stores = StoreAdmin(admin.0.changing().map_err(MutationError::anomaly)?.admin()).with_operator(self.operator.clone()).map_err(StorageRefusal::anomaly)?;
        for member in &destroyed {
            keepers.stop(member.keeper);
            stores.declare_store_destroyed(&self.scope.pool.domain, SourceId(member.keeper.0), StoreId(member.store.0))
                .await.map_err(MutationError::anomaly)?;
        }
        let lost = admin.declare_loss(database).await.map_err(MutationError::anomaly)?;
        for member in destroyed { keepers.replace_store(member.keeper); }
        Ok(lost)
    }
}
