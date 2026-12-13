//! Passive log follower in `rtdb-tx` (Pass E §3.4 Item 7, X6).
//!
//! `Follower` is a passive value that drives replay over [`Committed`] without
//! spawning tasks, holding channels, or duplicating record folding. A [`Replica`]
//! Active Object outside `rtdb-writer` drives it to publish an applied head for
//! readers, and moves the `Follower` by value into `Writer::open` on promotion.

use std::time::Duration;

use logkeeper_contract::Lsn;
use rtdb_fold_persisted::{
    catalog::roots::Catalogs,
    head::HeadState,
    durable_roots::ColdRoot,
};
use rtdb_log::segment_log::SegmentLog;
use rtdb_value::{
    coord::WriterEpoch,
    error::{Anomaly, Result},
};

use crate::replay::{Committed, ReplayError};

#[async_trait::async_trait]
pub trait ReplayHandover: Send + Sync {
    fn replay_selector(&self) -> Option<std::sync::Arc<dyn crate::replay::SelectPlacedReplay>>;

    async fn resume(
        &self, log: &mut SegmentLog, catalogs: &Catalogs, retention: Duration, at: Lsn, through: Lsn, kind: rtdb_log::segment_log::ExtensionKind, prefix: Committed,
    ) -> std::result::Result<Committed, ReplayError>;
}

/// Passive replay fold for a single database, owned by a `Replica` while
/// following and moved into `Writer::open` on promotion.
pub struct Follower {
    db_log: SegmentLog,
    catalogs: Catalogs,
    receipt_retention: Duration,
    committed: Option<Committed>,
    regressed: Option<Anomaly>,
    handover: Option<std::sync::Arc<dyn ReplayHandover>>,
}

impl Follower {
    /// Creates an empty follower positioned before the first log record.
    pub fn new(db_log: SegmentLog, catalogs: Catalogs, receipt_retention: Duration) -> Self {
        Self {
            db_log,
            catalogs,
            receipt_retention,
            committed: None,
            regressed: None,
            handover: None,
        }
    }

    /// Creates a follower initialized from an already-folded [`Committed`] state.
    pub fn from_committed(
        committed: Committed,
        db_log: SegmentLog,
        catalogs: Catalogs,
        receipt_retention: Duration,
    ) -> Self {
        let committed = committed.with_frame_facts(db_log.facts());
        Self {
            db_log,
            catalogs,
            receipt_retention,
            committed: Some(committed),
            regressed: None,
            handover: None,
        }
    }

    /// Opens a follower from a `Cold` head's root without reading the log yet.
    pub async fn from_cold(
        cold: &ColdRoot,
        db_log: SegmentLog,
        catalogs: Catalogs,
        receipt_retention: Duration,
    ) -> Result<Self> {
        let committed = Committed::from_cold(db_log.database, &catalogs, receipt_retention, cold).await?;
        Ok(Self::from_committed(committed, db_log, catalogs, receipt_retention))
    }

    pub fn with_handover(mut self, handover: std::sync::Arc<dyn ReplayHandover>) -> Self {
        self.handover = Some(handover);
        self
    }

    fn replay_selector(&self) -> Option<std::sync::Arc<dyn crate::replay::SelectPlacedReplay>> {
        self.handover.as_deref().and_then(ReplayHandover::replay_selector)
    }

    async fn resume_extension(
        &mut self, result: std::result::Result<Committed, ReplayError>,
    ) -> std::result::Result<Committed, ReplayError> {
        match (result, &self.handover) {
            (Err(ReplayError::Extension { at, through, kind, resume }), Some(handover)) =>
                handover.resume(&mut self.db_log, &self.catalogs, self.receipt_retention, at, through, kind, *resume).await,
            (result, _) => result,
        }
    }

    /// Advances the follower to the current log head.
    ///
    /// On a transient failure, preserves any safe prefix resumed by replay.
    /// On log regression or writer equivocation, latches the sticky fault.
    pub async fn catch_up_head(&mut self) -> Result<&Committed> {
        self.require_clear()?;
        if self.db_log.seat().is_none() && self.committed.is_some() {
            return Ok(self.committed.as_ref().expect("checked above"));
        }
        let previous = self.committed.take();
        let result = Committed::read_head(&self.db_log, &self.catalogs, self.receipt_retention, previous, self.replay_selector()).await;
        let result = self.resume_extension(result).await;
        self.finish_step(result)
    }

    /// Advances the follower through `end` (inclusive).
    pub async fn catch_up_to(&mut self, end: Lsn) -> Result<&Committed> {
        self.require_clear()?;
        let previous = self.committed.take();
        let result = Committed::read_through(&self.db_log, &self.catalogs, self.receipt_retention, end, previous, self.replay_selector()).await;
        let result = self.resume_extension(result).await;
        self.finish_step(result)
    }

    /// The current folded state, if at least one root or log prefix has been loaded.
    pub fn committed(&self) -> Option<&Committed> {
        self.committed.as_ref()
    }

    /// The current applied [`HeadState`], if loaded.
    pub fn head(&self) -> Option<&HeadState> {
        self.committed.as_ref().map(|committed| committed.transactions.head())
    }

    /// The highest applied log position (`Lsn(0)` before any record or root is loaded).
    pub fn position(&self) -> Lsn {
        self.committed.as_ref().map_or(Lsn(0), |committed| committed.head)
    }

    /// The highest writer epoch observed in the folded log.
    pub fn epoch(&self) -> WriterEpoch {
        self.committed.as_ref().map_or(WriterEpoch(0), |committed| committed.epoch)
    }

    /// Sticky log-regression or equivocation fault, if observed.
    pub fn regressed(&self) -> Option<&Anomaly> {
        self.regressed.as_ref()
    }

    /// The underlying segment log handle.
    pub fn db_log(&self) -> &SegmentLog {
        &self.db_log
    }

    /// Consumes the follower, returning its folded [`Committed`] state for promotion into a writer.
    pub fn into_committed(self) -> Option<Committed> {
        self.committed
    }

    fn require_clear(&self) -> Result<()> {
        if let Some(error) = &self.regressed {
            return Err(error.clone());
        }
        Ok(())
    }

    fn finish_step(&mut self, result: std::result::Result<Committed, ReplayError>) -> Result<&Committed> {
        match result {
            Ok(committed) => {
                self.committed = Some(committed);
                Ok(self.committed.as_ref().expect("just installed"))
            }
            Err(ReplayError::Failed { error, resume }) => {
                self.committed = resume.map(|boxed| *boxed);
                if error.is(&rtdb_value::error::Kind::Interrupted(rtdb_value::error::InterruptedKind::Equivocated)) {
                    self.regressed = Some(error.clone());
                }
                Err(error)
            }
            Err(ReplayError::Extension { kind, resume, .. }) => {
                self.committed = Some(*resume);
                Err(kind.anomaly())
            }
            Err(ReplayError::Regressed(error)) => {
                self.regressed = Some(error.clone());
                Err(error)
            }
        }
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use std::sync::Arc;

    use rtdb_budget::memory::MemoryBudget;
    use rtdb_fold_persisted::{
        catalog::{NoSuccessors, PageCache, Successors, roots::{FollowedSuccessors, ForkBatchTime}},
        history::DbHead, meta::HeadLimits,
    };
    use rtdb_unit_store::cache::BufferPool;
    use rtdb_value::{coord::Version, timestamp::Timestamp};
    use uuid::Uuid;

    use super::*;

    struct NoneFollowed;
    impl FollowedSuccessors for NoneFollowed {
        fn of(&self, _: &DbHead) -> Arc<dyn Successors> { Arc::new(NoSuccessors) }
    }

    struct BatchTimes;
    #[async_trait::async_trait]
    impl ForkBatchTime for BatchTimes {
        async fn version_at(&self, head: &HeadState, storage: &Arc<BufferPool>, time: Timestamp) -> Result<Version> {
            rtdb_fold_persisted::persisted::batch_at(head, storage, time).await
        }
    }

    pub(crate) fn test_catalogs() -> Catalogs {
        let memory = MemoryBudget::new(1 << 24);
        Catalogs {
            head_extension: &rtdb_fold_persisted::BaseHead,
            batch_times: Arc::new(BatchTimes),
            monotonic: rtdb_effects::system::monotonic(),
            store: rtdb_unit_store::memory::writer(),
            cache: PageCache::new(memory.scope_with_limit(1 << 20)),
            memory,
            fold_meta_limits: HeadLimits::default(),
            lineage_keys: rtdb_keys::memory::lineage_keys(),
            successors: Arc::new(NoneFollowed),
        }
    }

    #[test]
    fn new_follower_starts_empty_and_latches_regression() {
        let db = Uuid::from_u128(42);
        let mut follower = Follower::new(SegmentLog::new(db), test_catalogs(), Duration::from_secs(60));
        assert_eq!(follower.position(), Lsn(0));
        assert_eq!(follower.epoch(), WriterEpoch(0));
        assert!(follower.head().is_none());
        assert!(follower.regressed().is_none());

        let fault = Anomaly::from_code(rtdb_value::error::Code::new("rtdb/log-regressed", rtdb_value::error::Kind::Fault(rtdb_value::error::FaultKind::Internal)), "log regressed");
        let Err(err) = follower.finish_step(Err(ReplayError::Regressed(fault.clone()))) else {
            panic!("regression should return error");
        };
        assert_eq!(err.code.name, "rtdb/log-regressed");
        assert_eq!(follower.regressed().map(|e| e.code.name), Some("rtdb/log-regressed"));
        assert_eq!(follower.require_clear().unwrap_err().code.name, "rtdb/log-regressed");
        assert!(follower.into_committed().is_none());
    }
}
