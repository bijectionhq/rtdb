use std::sync::Arc;

use rtdb_format::data::StoredOperation;
use rtdb_fold::head::HeadState;
use rtdb_fold::meta::store_rows::StoreReads;
use rtdb_keys::storage::cache::BufferPool;
use rtdb_tx::transact::{Outcome, Receipt};
use rtdb_types::custody_release::CustodyGroupId;
use rtdb_fold::meta::{CustodyOccurrence};
use rtdb_types::{Anomaly, AnomalyCategory, EntityId, Result, TableRef, rtdb_v1::Basis};
use crate::point_histories;
use tokio_util::sync::CancellationToken;

use super::Custody;

/// The bytes reading one protected row's history may take.
const TARGET_READ_BYTES: u64 = 1 << 20;

/// The table and id of the protected row `occurrence` placed in `group`. Fold metadata names the row only by its
/// table's oid and keyed iid, so the table's name comes from the catalog's sealed schema and the id from the row.
async fn custody_target_row(
    head: &HeadState, storage: &Arc<BufferPool>, group: CustodyGroupId, occurrence: &CustodyOccurrence,
) -> Result<(TableRef, EntityId)> {
    let unavailable = || Anomaly::new(AnomalyCategory::NotFound, "rtdb/custody-target", "The placed protected row is unavailable");
    let table = head.snapshot.table_catalog().table_of(occurrence.target.table).cloned().ok_or_else(unavailable)?;
    let iid = occurrence.target.iid;
    let reads = point_histories(head, storage, head.cut(), [(table.clone(), iid)], TARGET_READ_BYTES).await?;
    let id = reads.point(&table, iid)?.iter()
        .find(|row| occurrence.matches_row(group, row))
        .and_then(|row| match &row.operation {
            StoredOperation::Put(cells) => cells.get("_id")?.entity_id().ok(),
            _ => None,
        })
        .ok_or_else(unavailable)?;
    Ok((table, id))
}

pub struct CustodyInventory<'a> {
    custody: &'a dyn Custody,
    head: HeadState,
    storage: &'a Arc<BufferPool>,
}

pub struct ConfirmedCustodyOccurrence<'a> {
    head: &'a HeadState,
    storage: &'a Arc<BufferPool>,
    pub group: CustodyGroupId,
    pub original: [u8; 32],
    pub occurrence: &'a CustodyOccurrence,
    pub receipt: Receipt,
}

impl dyn Custody + '_ {
    pub async fn read_inventory<'a>(
        &'a self, storage: &'a Arc<BufferPool>, cancellation: &CancellationToken,
    ) -> Result<CustodyInventory<'a>> {
        let head = self.current_custody(cancellation).await?;
        Ok(CustodyInventory { custody: self, head, storage })
    }
}

impl CustodyInventory<'_> {
    pub async fn confirm(
        &self, basis: Basis, group: CustodyGroupId, commitment: [u8; 32], cancellation: &CancellationToken,
    ) -> Result<ConfirmedCustodyOccurrence<'_>> {
        let (original, occurrence) = self.head.meta.custody_read_occurrence(basis, group, commitment)?;
        let written = rtdb_cell::read_capture::exact(&self.head, self.storage, occurrence.written).await?;
        let receipt = self.custody.original_custody_receipt(&occurrence.receipt_key, occurrence.written, cancellation).await?;
        if receipt.key != occurrence.receipt_key || receipt.basis != written.basis
            || receipt.system_time != written.system_time || matches!(receipt.outcome, Outcome::Refused { .. })
        {
            return Err(Anomaly::new(AnomalyCategory::Unavailable, "rtdb/unavailable", "The original custody provider is unavailable"));
        }
        Ok(ConfirmedCustodyOccurrence {
            head: &self.head, storage: self.storage, group, original, occurrence, receipt,
        })
    }
}

impl ConfirmedCustodyOccurrence<'_> {
    pub async fn target_row(&self) -> Result<(TableRef, EntityId)> {
        custody_target_row(self.head, self.storage, self.group, self.occurrence).await
    }
}
