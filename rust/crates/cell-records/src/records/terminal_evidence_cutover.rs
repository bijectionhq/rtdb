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
            if let Some(key) = page.iter().find(|key| !key.as_str()[prefix.as_str().len()..].contains('/')) {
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
                let issued = key.as_str()[prefix.as_str().len()..].split_once('/')
                    .and_then(|(issued, _)| issued.parse::<i64>().ok())
                    .ok_or_else(|| Anomaly::from_code(FORMAT_UNSUPPORTED, format!("Unreadable receipt key {key:?}")))?;
                if issued <= expired_through { continue; }
                let Some(receipt) = receipts.read(&key).await? else { continue };
                let outcome = &receipt.value["outcome"];
                if ["TerminalSealed", "TerminalSplit"].into_iter().any(|kind| {
                    outcome.get(kind).is_some_and(|terminal| {
                        terminal["end_version"].as_u64().is_none_or(|version| version <= 1)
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
        store.delete(legacy.as_str()).await.unwrap();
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

    use std::sync::{Arc, atomic::{AtomicUsize, Ordering}};
    use bytes::Bytes;
    use rtdb_blob::{
        BlobMeta, BlobStore, CreateOutcome, ListContinuation, ListPage, NamespaceId, ReadContext, ReplaceOutcome,
        StagePayload, StorageRoot, Tag, UploadToken, error::Result as BlobResult, key::ObjectKey, memory::MemoryBlobStore,
    };

    struct CyclicInventory {
        inner: Arc<dyn BlobStore>,
        requests: Arc<AtomicUsize>,
    }

    #[async_trait::async_trait]
    impl BlobStore for CyclicInventory {
        fn namespace(&self) -> &NamespaceId { self.inner.namespace() }
        async fn create(&self, key: &ObjectKey, bytes: Bytes) -> BlobResult<CreateOutcome> { self.inner.create(key, bytes).await }
        async fn replace(&self, key: &ObjectKey, tag: &Tag, bytes: Bytes) -> BlobResult<ReplaceOutcome> { self.inner.replace(key, tag, bytes).await }
        async fn delete_tagged(&self, key: &ObjectKey, tag: &Tag) -> BlobResult<bool> { self.inner.delete_tagged(key, tag).await }
        async fn read(&self, key: &ObjectKey, range: Option<std::ops::Range<u64>>, ctx: &ReadContext) -> BlobResult<Bytes> { self.inner.read(key, range, ctx).await }
        async fn head(&self, key: &ObjectKey, ctx: &ReadContext) -> BlobResult<BlobMeta> { self.inner.head(key, ctx).await }
        async fn get_tagged(&self, key: &ObjectKey, ctx: &ReadContext) -> BlobResult<Option<(Bytes, Tag)>> {
            self.inner.get_tagged(key, ctx).await
        }
        async fn list_page(&self, _: Option<&ObjectKey>, continuation: Option<&ListContinuation>, _: usize, _: &ReadContext) -> BlobResult<ListPage> {
            let index = self.requests.fetch_add(1, Ordering::SeqCst);
            assert_eq!(continuation.map(ListContinuation::as_str), [None, Some("z"), Some("a"), Some("z")][index]);
            Ok(ListPage { entries: Vec::new(), next: ["z", "a", "z"].get(index).map(|token| ListContinuation::new(*token)) })
        }
        async fn stage(&self, key: &ObjectKey, payload: StagePayload) -> BlobResult<UploadToken> { self.inner.stage(key, payload).await }
        async fn complete(&self, token: &UploadToken) -> BlobResult<CreateOutcome> { self.inner.complete(token).await }
        async fn abort(&self, token: &UploadToken) -> BlobResult<()> { self.inner.abort(token).await }
        async fn completed(&self, token: &UploadToken) -> BlobResult<Option<BlobMeta>> { self.inner.completed(token).await }
    }

    fn cyclic_inventory() -> (RegisterStore, Arc<AtomicUsize>) {
        let requests = Arc::new(AtomicUsize::new(0));
        let blob = MemoryBlobStore::new("cyclic-inventory");
        let (space, _) = blob.open_decorated(&StorageRoot::root(), |inner| Arc::new(CyclicInventory {
            inner, requests: requests.clone(),
        })).unwrap();
        (RegisterStore::new(space.registers), requests)
    }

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
