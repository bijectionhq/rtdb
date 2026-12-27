//! A key bucket whose writes a test makes fail.

mod write_step;

/// Fail only selected secondary writes. Reads and unrelated key creation remain available.
pub struct RecoveryKeyBucket {
    pub inner: rtdb_keys::register_media::RegisterMedia,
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
            {
                let mut faults = self.faults.lock();
                let watched = faults.get_mut(path).map(|writes| {
                    writes.polled += 1;
                    (writes.available, writes)
                });
                if let Some(writes) = write_step::blocked(watched) {
                    writes.busy += 1;
                    return Err(logkeeper_proto::RegisterError::Busy);
                }
            }
            let tag = self.inner.put_if(path, bytes, condition).await?;
            let mut faults = self.faults.lock();
            let lose = faults.get_mut(path).and_then(|writes| {
                writes.stored += 1;
                writes.lose_reply.take()
            });
            write_step::reply(tag, lose).map_err(|lost| {
                let _ = lost.send(());
                logkeeper_proto::RegisterError::Ambiguous
            })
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
