use std::{collections::BTreeSet, sync::Arc};

use rtdb_fold::{HeadState, persisted::{ReadKey, ReadSet}, table_catalog::Admission};
use rtdb_tx::transact::{
    custody_writer_matches, custody_writer_read_key, EpochCloseRetirementRequest, FactCloseRetirementRequest, Lookup, NativeClosureCoverage,
    OriginalClosureRequest, OriginalEpochClose, OriginalFactClose, OriginalNativeReadiness,
};
use rtdb_types::{MemoryBudget, Result, Timestamp, custody_release::CustodyWriterFence};
use tokio_util::sync::CancellationToken;

use crate::{custody_retirement::release_unavailable, read_capture::CapturedHead, read_files::DatabaseFiles};

/// Reads original custody settlements from the admitted head and its file capability.
pub struct SettlementRead<'a> {
    head: &'a HeadState,
    files: &'a DatabaseFiles,
    memory: &'a Arc<MemoryBudget>,
    cancellation: &'a CancellationToken,
}

impl<'a> SettlementRead<'a> {
    pub fn new(
        head: &'a CapturedHead, files: &'a DatabaseFiles, memory: &'a Arc<MemoryBudget>, cancellation: &'a CancellationToken,
    ) -> Self {
        Self { head: head.fold(), files, memory, cancellation }
    }

    pub async fn writer_matches(&self, writer: &CustodyWriterFence, now: Timestamp) -> Result<bool> {
        let key = custody_writer_read_key(writer, self.head.snapshot.lineage_keys());
        self.lookup(BTreeSet::from([key]), |set| custody_writer_matches(writer, self.head, set, now)).await
    }

    pub async fn authenticate_fact_close(&self, request: &FactCloseRetirementRequest) -> Result<Option<OriginalFactClose>> {
        self.lookup(BTreeSet::new(), |set| OriginalFactClose::authenticate_at(self.head, set, request)).await
    }

    pub async fn authenticate_epoch_close(&self, request: &EpochCloseRetirementRequest) -> Result<Option<OriginalEpochClose>> {
        self.lookup(BTreeSet::new(), |set| OriginalEpochClose::authenticate_at(self.head, set, request)).await
    }

    pub async fn fact_coverage(&self, original: &OriginalFactClose) -> Result<Option<NativeClosureCoverage>> {
        self.lookup(BTreeSet::new(), |set| original.native_coverage_at_head(self.head, set)).await
    }

    pub async fn epoch_coverage(&self, original: &OriginalEpochClose) -> Result<Option<NativeClosureCoverage>> {
        self.lookup(BTreeSet::new(), |set| original.native_coverage_at_head(self.head, set)).await
    }

    pub async fn native_readiness(
        &self, close: &OriginalClosureRequest, observed_at: u64, partition: [u8; 16],
    ) -> Result<Option<OriginalNativeReadiness>> {
        self.lookup(BTreeSet::new(), |set| close.native_readiness_at(self.head, set, observed_at, partition)).await
    }

    async fn lookup<T>(
        &self, first: BTreeSet<ReadKey>, read: impl FnMut(&ReadSet) -> Result<Lookup<T>>,
    ) -> Result<T> {
        let mut admission = Admission::read(self.memory)?;
        self.cancellation.run_until_cancelled(self.files.lookup_custody(self.head, &mut admission, first, read))
            .await.ok_or_else(release_unavailable)?
    }
}
