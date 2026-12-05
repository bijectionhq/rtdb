use std::{collections::BTreeSet, sync::Arc};

use rtdb_fold_persisted::{HeadState, persisted::{ReadKey, ReadSet}, table_catalog::Admission};
use rtdb_tx::transact::{custody_writer_matches, custody_writer_read_key, Lookup, OriginalEpochClose, OriginalFactClose};
use {rtdb_budget::memory::MemoryBudget, rtdb_fold_persisted::custody_release::CustodyWriterFence, rtdb_value::{error::Result, timestamp::Timestamp}};
use tokio_util::sync::CancellationToken;

use crate::{custody_retirement::{release_unavailable, AuthenticatedEpochClose, AuthenticatedFactClose, ClosureProposal, ClosureReadiness, EpochRetirementProposal, FactRetirementProposal, NativeCoverage}, database_handle::{read_capture::CapturedHead, read_files::DatabaseFiles}};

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

    pub async fn authenticate_fact_close(&self, request: &FactRetirementProposal) -> Result<Option<AuthenticatedFactClose>> {
        self.lookup(BTreeSet::new(), |set| OriginalFactClose::authenticate_at(self.head, set, &request.0))
            .await.map(|found| found.map(AuthenticatedFactClose))
    }

    pub async fn confirms_fact_close(&self, original: &AuthenticatedFactClose) -> Result<bool> {
        let found = self.lookup(BTreeSet::new(), |set| OriginalFactClose::authenticate_at(self.head, set, original.0.request())).await?;
        Ok(found.as_ref() == Some(&original.0))
    }

    pub async fn authenticate_epoch_close(&self, request: &EpochRetirementProposal) -> Result<Option<AuthenticatedEpochClose>> {
        self.lookup(BTreeSet::new(), |set| OriginalEpochClose::authenticate_at(self.head, set, &request.0))
            .await.map(|found| found.map(AuthenticatedEpochClose))
    }

    pub async fn confirms_epoch_close(&self, original: &AuthenticatedEpochClose) -> Result<bool> {
        let found = self.lookup(BTreeSet::new(), |set| OriginalEpochClose::authenticate_at(self.head, set, original.0.request())).await?;
        Ok(found.as_ref() == Some(&original.0))
    }

    pub async fn fact_coverage(&self, original: &AuthenticatedFactClose) -> Result<Option<NativeCoverage>> {
        self.lookup(BTreeSet::new(), |set| original.0.native_coverage_at_head(self.head, set))
            .await.map(|found| found.map(NativeCoverage))
    }

    pub async fn epoch_coverage(&self, original: &AuthenticatedEpochClose) -> Result<Option<NativeCoverage>> {
        self.lookup(BTreeSet::new(), |set| original.0.native_coverage_at_head(self.head, set))
            .await.map(|found| found.map(NativeCoverage))
    }

    pub async fn native_readiness(&self, close: &ClosureProposal, observed_at: u64, partition: [u8; 16]) -> Result<Option<ClosureReadiness>> {
        self.lookup(BTreeSet::new(), |set| close.0.native_readiness_at(self.head, set, observed_at, partition))
            .await.map(|found| found.map(ClosureReadiness))
    }

    async fn lookup<T>(
        &self, first: BTreeSet<ReadKey>, read: impl FnMut(&ReadSet) -> Result<Lookup<T>>,
    ) -> Result<T> {
        let mut admission = Admission::read(self.memory)?;
        self.cancellation.run_until_cancelled(self.files.lookup_custody(self.head, &mut admission, first, read))
            .await.ok_or_else(release_unavailable)?
    }
}
