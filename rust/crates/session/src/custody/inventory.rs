use rtdb_cell::database_handle::transaction::OrderedReceipt;
use rtdb_cell::database_handle::read_files::DatabaseFiles;
use rtdb_tx::transaction_api::settlement::Outcome;
use rtdb_fold_persisted::custody_release::CustodyGroupId;
use rtdb_cell::database_handle::{custody_reads::HeldOccurrence, read_capture::CapturedHead};
use rtdb_value::{error::{Anomaly, AnomalyCategory, Result}, id::{EntityId, TableRef}, position::WireBasis as Basis};
use tokio_util::sync::CancellationToken;

use super::release::CustodyOrdering;
use crate::serving::CustodyPort;

pub struct CustodyInventory<'a> {
    custody: CustodyPort<'a>,
    head: CapturedHead,
    storage: &'a DatabaseFiles,
}

pub struct ConfirmedCustodyOccurrence<'a> {
    pub group: CustodyGroupId,
    pub original: [u8; 32],
    pub occurrence: HeldOccurrence<'a>,
    pub receipt: OrderedReceipt,
}

impl<'a> CustodyPort<'a> {
    pub async fn read_inventory(
        self, storage: &'a DatabaseFiles, cancellation: &CancellationToken,
    ) -> Result<CustodyInventory<'a>> {
        let head = self.current_custody(cancellation).await?;
        Ok(CustodyInventory { custody: self, head, storage })
    }
}

impl CustodyInventory<'_> {
    pub async fn confirm(
        &self, basis: Basis, group: CustodyGroupId, commitment: [u8; 32], cancellation: &CancellationToken,
    ) -> Result<ConfirmedCustodyOccurrence<'_>> {
        let (original, occurrence) = self.head.custody_occurrence(self.storage, basis, group, commitment)?;
        let written = self.head.exact(self.storage, occurrence.written()).await?;
        let receipt = self.custody.attachment().original_custody_receipt(occurrence.receipt_key(), occurrence.written(), cancellation).await?;
        if receipt.key.as_slice() != occurrence.receipt_key() || receipt.basis != written.basis
            || receipt.system_time != written.system_time || matches!(receipt.outcome, Outcome::Refused { .. })
        {
            return Err(Anomaly::new(AnomalyCategory::Unavailable, "rtdb/unavailable", "The original custody provider is unavailable"));
        }
        Ok(ConfirmedCustodyOccurrence {
            group, original, occurrence, receipt,
        })
    }
}

impl ConfirmedCustodyOccurrence<'_> {
    pub async fn target_row(&self) -> Result<(TableRef, EntityId)> {
        self.occurrence.target_row().await
    }
}
