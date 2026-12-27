//! A key bucket whose writes a test makes fail.

/// Fail only selected secondary writes. Reads and unrelated key creation remain available.
pub struct RecoveryKeyBucket {
    pub inner: keyhome::MemoryKeyBucket,
    pub faults: parking_lot::Mutex<std::collections::BTreeMap<String, RecoveryWrites>>,
}

#[derive(Default)]
pub struct RecoveryWrites {
    pub available: bool,
    pub lose_reply: Option<tokio::sync::oneshot::Sender<()>>,
    pub polled: u64,
    pub busy: u64,
    pub stored: u64,
}

impl logkeeper_proto::Objects for RecoveryKeyBucket {
    fn get<'a>(&'a self, path: &'a str) -> logkeeper_contract::BoxFuture<'a, std::result::Result<Option<(bytes::Bytes, logkeeper_proto::Tag)>, logkeeper_proto::RegisterError>> {
        self.inner.get(path)
    }

    fn put_if<'a>(
        &'a self, path: &'a str, bytes: bytes::Bytes, condition: logkeeper_proto::Condition,
    ) -> logkeeper_contract::BoxFuture<'a, std::result::Result<logkeeper_proto::Tag, logkeeper_proto::RegisterError>> {
        Box::pin(async move {
            if let Some(writes) = self.faults.lock().get_mut(path) {
                writes.polled += 1;
                if !writes.available {
                    writes.busy += 1;
                    return Err(logkeeper_proto::RegisterError::Busy);
                }
            }
            let result = self.inner.put_if(path, bytes, condition).await;
            if result.is_ok() && let Some(writes) = self.faults.lock().get_mut(path) {
                writes.stored += 1;
                if let Some(lost) = writes.lose_reply.take() {
                    let _ = lost.send(());
                    return Err(logkeeper_proto::RegisterError::Ambiguous);
                }
            }
            result
        })
    }
}

impl logkeeper_proto::Bucket for RecoveryKeyBucket {
    fn name(&self) -> &str { self.inner.name() }

    fn versioning(&self) -> logkeeper_contract::BoxFuture<'_, std::result::Result<logkeeper_proto::Versioning, logkeeper_proto::RegisterError>> {
        self.inner.versioning()
    }

    fn list<'a>(&'a self, path: &'a str) -> logkeeper_contract::BoxFuture<'a, std::result::Result<Vec<String>, logkeeper_proto::RegisterError>> {
        self.inner.list(path)
    }

    fn list_sizes_page<'a>(
        &'a self, prefix: &'a str, after: Option<&'a str>, limit: usize,
    ) -> logkeeper_contract::BoxFuture<'a, std::result::Result<logkeeper_proto::BucketListPage, logkeeper_proto::RegisterError>> {
        self.inner.list_sizes_page(prefix, after, limit)
    }

    /// The marker's label reaches the bucket only through this call, so a keeper's read of it sees what a production key
    /// bucket shows. Without it the keepers would keep every dropped segment's records.
    fn put_retired<'a>(
        &'a self, path: &'a str, condition: logkeeper_proto::Condition,
    ) -> logkeeper_contract::BoxFuture<'a, std::result::Result<logkeeper_proto::Tag, logkeeper_proto::RegisterError>> {
        self.inner.put_retired(path, condition)
    }
}
