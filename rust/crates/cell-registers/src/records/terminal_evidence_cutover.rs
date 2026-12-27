#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod terminal_evidence_cutover_w50_step;

use super::{Anomaly, Cell, ControlFamily, ControlRecords, Pool, Register, RegisterKey, Result, damaged::{StartRuling, start_over, told_apart}};
use super::replace_step::{Probe, inspect_key, legacy_evidence, legacy_terminal};

const PAGE_SIZE: usize = 128;
const FORMAT_UNSUPPORTED: rtdb_value::error::Code = rtdb_store::errors::FORMAT_UNSUPPORTED;

/// A receipt that no node can read, or one whose key names no time. Its bytes name its database, so only its key tells whose
/// order it was: the pool, the time, the principal and the caller's key.
#[derive(Debug)]
pub struct DamagedReceipt {
    pub key: String,
    pub error: Anomaly,
}

impl ControlRecords {
    /// Blocks activation while the cell retains database-only terminal evidence.
    pub async fn require_versioned_terminal_evidence(&self, cell: &Cell) -> Result<()> {
        let evidence = self.terminal_evidence();
        let prefix = evidence.prefix(cell.as_str(), &[])?;
        let mut walk = rtdb_blob::ListingWalk::begin();
        while let Some(after) = walk.asks() {
            let (page, next) = evidence.scan_page(&prefix, after, PAGE_SIZE).await?;
            if let Some(key) = page.iter().find(|key| {
                legacy_evidence(key.as_str().strip_prefix(prefix.as_str()).map(|rest| rest.contains('/')))
            }) {
                return Err(Anomaly::from_code(FORMAT_UNSUPPORTED,
                    format!("Legacy terminal evidence at {}; complete the offline terminal evidence cutover", key.as_str())));
            }
            walk.advance(next, None).map_err(|_| Anomaly::from_code(FORMAT_UNSUPPORTED, "Terminal evidence inventory did not advance"))?;
        }
        Ok(())
    }

    /// Blocks lifecycle activation while an unexpired terminal receipt lacks its End version. Answers the receipts that do not
    /// decode, for the operator: the order of such a receipt gets no answer, and every other database is served.
    pub async fn require_versioned_terminal_receipts(&self, pool: &Pool) -> Result<Vec<DamagedReceipt>> {
        let watermark = self.receipt_watermarks().read(&self.receipt_watermark_key(pool)?).await?;
        let expired_through = terminal_evidence_cutover_w50_step::expiry_floor(watermark.map(|row| row.value));
        let receipts = self.store.family::<serde_json::Value>(ControlFamily::Receipt.declaration());
        let prefix = receipts.prefix(pool.as_str(), &[])?;
        let mut damaged = Vec::new();
        let mut walk = rtdb_blob::ListingWalk::begin();
        while let Some(after) = walk.asks() {
            let (page, next) = receipts.scan_page(&prefix, after, PAGE_SIZE).await?;
            for key in page {
                if let Some(row) = inspect_receipt(&receipts, &key, prefix.as_str(), expired_through, pool).await? {
                    damaged.push(row);
                }
            }
            walk.advance(next, None).map_err(|_| Anomaly::from_code(FORMAT_UNSUPPORTED, "Terminal receipt inventory did not advance"))?;
        }
        Ok(damaged)
    }
}

async fn inspect_receipt(
    receipts: &Register<serde_json::Value>, key: &RegisterKey, prefix: &str, expired_through: i64, pool: &Pool,
) -> Result<Option<DamagedReceipt>> {
    let stamp = receipt_stamp(key.as_str(), prefix);
    let issued = match inspect_key(stamp, expired_through) {
        Probe::Tell => {
            let error = Anomaly::from_code(FORMAT_UNSUPPORTED, "The key of a receipt names no time");
            return Ok(Some(DamagedReceipt { key: key.as_str().to_owned(), error }));
        }
        Probe::Skip => return Ok(None),
        Probe::Read(issued) => issued,
    };
    let legacy = receipts.read(key).await.map(|receipt| receipt.map(|receipt| {
        receipt.value.get("outcome").and_then(|outcome| outcome.get("TerminalSealed")).is_some_and(|terminal| {
            legacy_terminal(terminal.get("end_version").and_then(serde_json::Value::as_u64))
        })
    }));
    match start_over(told_apart(legacy)?) {
        StartRuling::GoOn => Ok(None),
        StartRuling::Tell((_, error)) => Ok(Some(DamagedReceipt { key: key.as_str().to_owned(), error })),
        StartRuling::Refuse => Err(Anomaly::from_code(FORMAT_UNSUPPORTED,
            format!("Legacy terminal receipt in {pool} issued at {issued}; complete the offline terminal evidence cutover"))),
    }
}

fn receipt_stamp(key: &str, prefix: &str) -> Option<i64> {
    let (issued, _) = key.strip_prefix(prefix)?.split_once('/')?;
    issued.parse().ok()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::standing::ReceiptKey;
    use crate::records::Db;
    use rtdb_store::register::RegisterStore;
    use serde_json::json;
    use uuid::Uuid;

    use std::sync::atomic::Ordering;
    use crate::cyclic_inventory::cyclic_inventory;

    #[tokio::test]
    async fn cyclic_inventory_cannot_exhaust_registers() {
        let (store, requests) = cyclic_inventory();
        assert_eq!(store.list_all("rtdb/pool/p/").await.unwrap_err().code, rtdb_store::errors::STORE);
        assert_eq!(requests.load(Ordering::SeqCst), 3);
    }

    #[tokio::test]
    async fn cyclic_inventory_cannot_clear_terminal_evidence() {
        let (store, requests) = cyclic_inventory();
        let records = ControlRecords::on(store);
        assert_eq!(records.require_versioned_terminal_evidence(&Cell::new("c")).await.unwrap_err().code, FORMAT_UNSUPPORTED);
        assert_eq!(requests.load(Ordering::SeqCst), 3);
    }

    #[tokio::test]
    async fn cyclic_inventory_cannot_clear_terminal_receipts() {
        let (store, requests) = cyclic_inventory();
        let records = ControlRecords::on(store);
        assert_eq!(records.require_versioned_terminal_receipts(&Pool::new("p")).await.unwrap_err().code, FORMAT_UNSUPPORTED);
        assert_eq!(requests.load(Ordering::SeqCst), 3);
    }
}
