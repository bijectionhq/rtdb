//! Passive log follower in `rtdb-tx` (Pass E §3.4 Item 7, X6).
//!
//! `Follower` is a passive value that drives replay over [`Committed`] without
//! spawning tasks, holding channels, or duplicating record folding. A [`Replica`]
//! Active Object outside `rtdb-writer` drives it to publish an applied head for
//! readers, and moves the `Follower` by value into `Writer::open` on promotion.

use std::{sync::Arc, time::Duration};

use rtdb_storage_encoding::coord::Lsn;
use rtdb_fold_persisted::{
    catalog::roots::Catalogs,
    head::HeadState,
    durable_roots::{ColdRoot, Opened},
};
use rtdb_log::RtdbLog;
use rtdb_storage_encoding::coord::WriterEpoch;
use rtdb_value::error::{Anomaly, Result};

use crate::{record_codec::RecordCodec, replay::{Committed, RecordedCut, ReplayError}};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod step;
use step::{Recovery, Stop};

/// Passive replay fold for a single database, owned by a `Replica` while
/// following and moved into `Writer::open` on promotion.
pub struct Follower {
    log: Arc<dyn RtdbLog>,
    codec: Arc<RecordCodec>,
    catalogs: crate::replay::ReplayCatalogs,
    receipt_retention: Duration,
    committed: Option<Committed>,
    regressed: Option<Anomaly>,
}

impl Follower {
    /// Creates an empty follower positioned before the first log record.
    pub fn new(
        log: Arc<dyn RtdbLog>, codec: Arc<RecordCodec>, catalogs: crate::replay::ReplayCatalogs, receipt_retention: Duration,
    ) -> Self {
        Self {
            log,
            codec,
            catalogs,
            receipt_retention,
            committed: None,
            regressed: None,
        }
    }

    /// Creates a follower initialized from an already-folded [`Committed`] state.
    pub fn from_committed(
        committed: Committed,
        log: Arc<dyn RtdbLog>,
        codec: Arc<RecordCodec>,
        catalogs: crate::replay::ReplayCatalogs,
        receipt_retention: Duration,
    ) -> Self {
        Self {
            log,
            codec,
            catalogs,
            receipt_retention,
            committed: Some(committed),
            regressed: None,
        }
    }

    /// Opens a follower from a `Cold` head's root without reading the log yet.
    pub async fn from_cold(
        cold: &Opened<ColdRoot>,
        log: Arc<dyn RtdbLog>,
        codec: Arc<RecordCodec>,
        catalogs: crate::replay::ReplayCatalogs,
        receipt_retention: Duration,
    ) -> Result<Self> {
        let committed = Committed::from_cold(codec.database(), &catalogs, receipt_retention, cold).await?;
        Ok(Self::from_committed(committed, log, codec, catalogs, receipt_retention))
    }

    /// Advances the follower to the current log head.
    ///
    /// On a transient failure, preserves any safe prefix resumed by replay.
    /// On log regression or writer equivocation, latches the sticky fault.
    pub async fn catch_up_head(&mut self) -> Result<&Committed> {
        step::permit(self.regressed.clone())?;
        let previous = self.committed.take();
        let result = Committed::read_head(self.log.as_ref(), &self.codec, &self.catalogs, self.receipt_retention, previous)
            .await.map(|(state, _)| state);
        self.finish_step(result)
    }

    /// Advances the follower through `end` (inclusive).
    pub async fn catch_up_to(&mut self, end: Lsn) -> Result<&Committed> {
        step::permit(self.regressed.clone())?;
        let previous = self.committed.take();
        let result = Committed::read_through(
            self.log.as_ref(), &self.codec, &self.catalogs, self.receipt_retention, end, previous,
        ).await;
        self.finish_step(result)
    }

    /// The current folded state, if at least one root or log prefix has been loaded.
    pub fn committed(&self) -> Option<&Committed> {
        self.committed.as_ref()
    }

    /// Compact WAL batch codec backed by the follower's replayed schema registry, if loaded.
    pub fn wal_batch_codec(&self) -> Option<crate::log_entry::WalBatchCodec> {
        self.committed.as_ref().map(Committed::wal_batch_codec)
    }

    pub fn set_recorded_cut(&mut self, cut: Option<RecordedCut>) {
        if let Some(state) = self.committed.as_mut() {
            state.set_recorded_cut(cut);
        }
    }

    /// The current applied [`HeadState`], if loaded.
    pub fn head(&self) -> Option<&HeadState> {
        self.committed.as_ref().map(|committed| committed.transactions.head())
    }

    fn progress(&self) -> (u64, u64) {
        step::progress(self.committed.as_ref().map(|state| (state.head.0, state.epoch.0)))
    }

    /// The highest applied log position (`Lsn(0)` before any record or root is loaded).
    pub fn position(&self) -> Lsn {
        Lsn(self.progress().0)
    }

    /// The highest writer epoch observed in the folded log.
    pub fn epoch(&self) -> WriterEpoch {
        WriterEpoch(self.progress().1)
    }

    /// Sticky log-regression or equivocation fault, if observed.
    pub fn regressed(&self) -> Option<&Anomaly> {
        self.regressed.as_ref()
    }

    pub fn log(&self) -> &Arc<dyn RtdbLog> {
        &self.log
    }

    pub fn codec(&self) -> &Arc<RecordCodec> {
        &self.codec
    }

    fn finish_step(&mut self, result: std::result::Result<Committed, ReplayError>) -> Result<&Committed> {
        let (error, stop) = match result {
            Ok(committed) => return Ok(self.committed.insert(committed)),
            Err(ReplayError::Failed { error, resume }) => {
                let equivocated = error.is(&rtdb_value::error::Kind::Interrupted(rtdb_value::error::InterruptedKind::Equivocated));
                (error, Stop::Failed { equivocated, resume })
            }
            Err(ReplayError::Extension { kind, resume, .. }) => (kind.anomaly(), Stop::Extension(resume)),
            Err(ReplayError::Regressed(error)) => (error, Stop::Regressed),
        };
        let resume = match step::recovery(stop) {
            Recovery::Retry(prefix) => prefix,
            Recovery::Latch(prefix) => {
                self.regressed = Some(error.clone());
                prefix
            }
        };
        self.committed = resume.map(|boxed| *boxed);
        Err(error)
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use rtdb_budget::memory::MemoryBudget;
    use rtdb_catalog::{NoSuccessors, Successors};
    use rtdb_fold_persisted::{catalog::{PageCache, roots::FollowedSuccessors}, history::DbHead, meta::HeadLimits};
    use uuid::Uuid;

    use super::*;

    struct NoneFollowed;
    impl FollowedSuccessors for NoneFollowed {
        fn of(&self, _: &DbHead) -> Arc<dyn Successors> { Arc::new(NoSuccessors) }
    }

    fn unread(database: Uuid) -> Follower {
        let medium = rtdb_local_log::Medium::Memory(
            Arc::new(rtdb_local_log::LogDisk::new(0, rtdb_local_log::DiskFaults::NONE)), None,
        );
        let client = rtdb_local_log::Client::open(
            &medium, bijection_effects::Key32::new([7; 32]), rtdb_local_log::own_installation(&[1; 16]).unwrap(),
            rtdb_effects::system::effects(), rtdb_local_log::Opening::Create,
        ).unwrap();
        let codec = Arc::new(RecordCodec::aligned(database));
        Follower::new(Arc::new(client.backend()), codec, test_catalogs(), Duration::from_secs(60))
    }

    pub(crate) fn test_catalogs() -> crate::replay::ReplayCatalogs {
        let memory = MemoryBudget::new(1 << 24);
        let store = rtdb_unit_store::memory::writer();
        crate::replay::ReplayCatalogs {
            reports: Arc::default(),
            roots: Catalogs {
                head_extension: &rtdb_fold_persisted::BaseHead,
                monotonic: rtdb_effects::system::monotonic(),
                erase_reader: Arc::new(rtdb_erase_ledger::erase_ledger::ErasureReader::new(Arc::clone(&store), "test".into(), Uuid::nil(), None)),
                store,
                cache: PageCache::new(memory.scope_with_limit(1 << 20)),
                head_memory: Arc::clone(&memory),
                memory,
                fold_meta_limits: HeadLimits::default(),
                lineage_keys: rtdb_keys::memory::lineage_keys(),
                successors: Arc::new(NoneFollowed),
            },
        }
    }

    #[test]
    fn new_follower_starts_empty_and_latches_regression() {
        let db = Uuid::from_u128(42);
        let mut follower = unread(db);
        assert_eq!(follower.position(), Lsn(0));
        assert_eq!(follower.epoch(), WriterEpoch(0));
        assert!(follower.head().is_none());
        assert!(follower.regressed().is_none());

        let transient = ReplayError::Failed { error: crate::errors::invalid_record(), resume: None };
        assert!(follower.finish_step(Err(transient)).is_err());
        assert!(step::permit(follower.regressed()).is_ok());

        let fault = rtdb_log::errors::regressed("log regressed");
        let Err(err) = follower.finish_step(Err(ReplayError::Regressed(fault.clone()))) else {
            panic!("regression should return error");
        };
        assert_eq!(err.code.name, "rtdb/log-regressed");
        assert_eq!(follower.regressed().map(|e| e.code.name), Some("rtdb/log-regressed"));
        assert_eq!(step::permit(follower.regressed()).unwrap_err().code.name, "rtdb/log-regressed");

        let mut other = unread(db);
        let error = Anomaly::from_code(rtdb_log::errors::WRITER_EQUIVOCATED, "writer equivocated");
        assert!(other.finish_step(Err(ReplayError::Failed { error, resume: None })).is_err());
        assert_eq!(step::permit(other.regressed()).unwrap_err().code, rtdb_log::errors::WRITER_EQUIVOCATED);
    }
}
