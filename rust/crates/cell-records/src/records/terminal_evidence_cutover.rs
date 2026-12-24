use super::{Anomaly, Cell, ControlFamily, ControlRecords, Pool, Result};

const PAGE_SIZE: usize = 128;
const FORMAT_UNSUPPORTED: rtdb_value::error::Code = rtdb_store::errors::FORMAT_UNSUPPORTED;

impl ControlRecords {
    /// Blocks activation while the cell retains database-only terminal evidence.
    pub async fn require_versioned_terminal_evidence(&self, cell: &Cell) -> Result<()> {
        let evidence = self.terminal_evidence();
        let prefix = evidence.prefix(cell.as_str(), &[])?;
        let mut cursors = rtdb_blob::object::ListingCursors::default();
        let mut continuation = None;
        loop {
            let (page, next) = evidence.scan_page(&prefix, continuation.as_ref(), PAGE_SIZE).await?;
            if let Some(key) = page.iter().find(|key| key.as_str().strip_prefix(prefix.as_str()).is_none_or(|rest| !rest.contains('/'))) {
                return Err(Anomaly::from_code(FORMAT_UNSUPPORTED,
                    format!("Legacy terminal evidence at {}; complete the offline terminal evidence cutover", key.as_str())));
            }
            let Some(next) = next else { return Ok(()) };
            if cursors.observe(Some(&next), None).is_err() {
                return Err(Anomaly::from_code(FORMAT_UNSUPPORTED, "Terminal evidence inventory did not advance"));
            }
            continuation = Some(next);
        }
    }

    /// Blocks lifecycle activation while an unexpired terminal receipt lacks its End version.
    pub async fn require_versioned_terminal_receipts(&self, pool: &Pool) -> Result<()> {
        let expired_through = self.receipt_watermarks().read(&self.receipt_watermark_key(pool)?).await?
            .map_or(i64::MIN, |watermark| watermark.value);
        let receipts = self.store.family::<serde_json::Value>(ControlFamily::Receipt.declaration());
        let prefix = receipts.prefix(pool.as_str(), &[])?;
        let mut cursors = rtdb_blob::object::ListingCursors::default();
        let mut continuation = None;
        loop {
            let (page, next) = receipts.scan_page(&prefix, continuation.as_ref(), PAGE_SIZE).await?;
            for key in page {
                let issued = key.as_str().strip_prefix(prefix.as_str()).and_then(|rest| rest.split_once('/'))
                    .and_then(|(issued, _)| issued.parse::<i64>().ok())
                    .ok_or_else(|| Anomaly::from_code(FORMAT_UNSUPPORTED, format!("Unreadable receipt key {key:?}")))?;
                if issued <= expired_through { continue; }
                let Some(receipt) = receipts.read(&key).await? else { continue };
                let outcome = receipt.value.get("outcome");
                if ["TerminalSealed", "TerminalSplit"].into_iter().any(|kind| {
                    outcome.and_then(|outcome| outcome.get(kind)).is_some_and(|terminal| {
                        terminal.get("end_version").and_then(serde_json::Value::as_u64).is_none_or(|version| version <= 1)
                    })
                }) {
                    return Err(Anomaly::from_code(FORMAT_UNSUPPORTED,
                        format!("Legacy terminal receipt in {pool} issued at {issued}; complete the offline terminal evidence cutover")));
                }
            }
            let Some(next) = next else { return Ok(()) };
            if cursors.observe(Some(&next), None).is_err() {
                return Err(Anomaly::from_code(FORMAT_UNSUPPORTED, "Terminal receipt inventory did not advance"));
            }
            continuation = Some(next);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::standing::ReceiptKey;
    use crate::records::Db;
    use rtdb_store::register::RegisterStore;
    use serde_json::json;
    use uuid::Uuid;

    #[tokio::test]
    async fn terminal_activation_refuses_legacy_evidence_and_unexpired_receipts() {
        let store = RegisterStore::in_memory();
        let records = ControlRecords::on(store.clone());
        let cell = Cell::new("c");
        let pool = Pool::new("p");
        let db = Db(Uuid::from_u128(1));
        let family = ControlFamily::TerminalSealEvidence;
        let old_format = rtdb_store::register::RegisterFamily::new(
            family.declaration().grant_class(), family.declaration().write_discipline(),
            family.declaration().owner(), family.declaration().family(), 1,
        );
        let legacy = old_format.key(cell.as_str(), &[&db.to_string()]).unwrap();
        store.family(old_format).create(&legacy, &json!({"database": db})).await.unwrap();
        let current = records.terminal_evidence_key(&cell, db, 7).unwrap();
        store.family(family.declaration()).create(&current, &json!({"database": db})).await.unwrap();
        assert_eq!(records.require_versioned_terminal_evidence(&cell).await.unwrap_err().code, FORMAT_UNSUPPORTED);
        let removable = rtdb_store::removable_family!(ControlFamily::TerminalSealEvidence.declaration());
        store.delete(&removable.removable_key(legacy.as_str()).unwrap()).await.unwrap();
        records.require_versioned_terminal_evidence(&cell).await.unwrap();

        let receipts = store.family(ControlFamily::Receipt.declaration());
        let order = |issued_at_millis| ReceiptKey { issued_at_millis, principal: "owner".into(), key: "order".into() };
        let legacy = records.receipt_key(&pool, &order(7)).unwrap();
        let current = records.receipt_key(&pool, &order(8)).unwrap();
        receipts.create(&legacy, &json!({"outcome": {"TerminalSplit": {"database": db}}})).await.unwrap();
        receipts.create(&current, &json!({"outcome": {"TerminalSealed": {"database": db, "end_version": 8}}})).await.unwrap();
        assert_eq!(records.require_versioned_terminal_receipts(&pool).await.unwrap_err().code, FORMAT_UNSUPPORTED);
        records.advance_receipt_watermark(&pool, 7).await.unwrap();
        records.require_versioned_terminal_receipts(&pool).await.unwrap();
    }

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
