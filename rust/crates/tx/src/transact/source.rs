//! The writer's own source commands: binding a database's external source, and ingesting a batch of it
//! (`dev/doc/multi-external-sources.md`). Neither decodes from a request, so only the writer issues them.

use rtdb_format::source::PgPosition;

use super::*;

pub(super) fn receipt_namespace() -> [u8; 32] {
    Sha256::digest(b"rtdb/v1/source-receipt\0").into()
}

/// An ingest's receipt key: the binding it was read under and the cursor it ends at, so a batch that commits twice
/// answers from its receipt, and one read again under a later binding does not.
pub(super) fn ingest_key(bound_at: u64, end: &SourceCursor) -> Vec<u8> {
    let mut hash = Sha256::new();
    hash.update(b"rtdb/v1/source-ingest\0");
    hash.update(bound_at.to_be_bytes());
    match end {
        SourceCursor::Pg(PgPosition::Snapshot { lsn, batch_seq }) => {
            hash.update([0]);
            hash.update(lsn.to_be_bytes());
            hash.update(batch_seq.to_be_bytes());
        }
        SourceCursor::Pg(PgPosition::Stream { lsn }) => {
            hash.update([2]);
            hash.update(lsn.to_be_bytes());
        }
        SourceCursor::Partitions(next) => {
            hash.update([1]);
            hash.update(u64::try_from(next.len()).unwrap_or(u64::MAX).to_be_bytes());
            for (partition, offset) in next {
                hash.update(partition.to_be_bytes());
                hash.update(offset.to_be_bytes());
            }
        }
    }
    hash.finalize().to_vec()
}

fn unbind_key(retry_key: &[u8]) -> Vec<u8> {
    let mut hash = Sha256::new();
    hash.update(b"rtdb/v1/source-unbind\0");
    hash.update(retry_key);
    hash.finalize().to_vec()
}

fn bind_key(retry_key: &[u8]) -> Vec<u8> {
    let mut hash = Sha256::new();
    hash.update(b"rtdb/v1/source-bind\0");
    hash.update(retry_key);
    hash.finalize().to_vec()
}

pub(super) fn source_command_shape() -> Anomaly {
    Anomaly::incorrect("rtdb/source-command", "A source command is the writer's own unscoped transaction")
}

impl Transact {
    /// Binds the database's external source at `cursor`, or from upstream's start when `None`. `retry_key` is the
    /// lifecycle request's, so a retried bind answers from its receipt.
    pub fn bind_source(retry_key: &[u8], binding: SourceBinding, cursor: Option<SourceCursor>) -> Self {
        Self {
            key: bind_key(retry_key), require: Vec::new(), window: Window::default(), guards: Vec::new(),
            ops: vec![Op::BindSource { binding, cursor }], otherwise: Vec::new(), requires: Vec::new(),
            custody_request_digest: None, request_memory: None, anchor: Default::default(),
        }
    }

    /// Stops the database's external source; `retry_key` is the lifecycle request's.
    pub fn unbind_source(retry_key: &[u8]) -> Self {
        Self {
            key: unbind_key(retry_key), require: Vec::new(), window: Window::default(), guards: Vec::new(),
            ops: vec![Op::UnbindSource], otherwise: Vec::new(), requires: Vec::new(),
            custody_request_digest: None, request_memory: None, anchor: Default::default(),
        }
    }

    /// One ingested batch: its row writes and the cursor they take the source to, read under the binding made at
    /// `bound_at`. The rows and the cursor commit in the one record, or neither does.
    pub fn source_ingest(bound_at: u64, writes: Vec<Op>, end: SourceCursor, reinstated: Vec<Reinstated>) -> Self {
        let key = ingest_key(bound_at, &end);
        let mut ops = writes;
        ops.push(Op::AdvanceSource { bound_at, end, reinstated });
        Self {
            key, require: Vec::new(), window: Window::default(), guards: Vec::new(), ops, otherwise: Vec::new(),
            requires: Vec::new(), custody_request_digest: None, request_memory: None, anchor: Default::default(),
        }
    }

    pub fn contains_source_command(&self) -> bool {
        self.ops.iter().chain(&self.otherwise).any(|op| matches!(op, Op::BindSource { .. } | Op::AdvanceSource { .. } | Op::UnbindSource))
    }

    /// A source command carries nothing but its own operations, under its own key.
    pub(super) fn check_source_command(&self) -> Result<()> {
        let well_formed = match self.ops.as_slice() {
            [Op::BindSource { .. } | Op::UnbindSource] => true,
            [writes @ .., Op::AdvanceSource { bound_at, end, .. }] =>
                self.key == ingest_key(*bound_at, end)
                    && writes.iter().all(|op| matches!(op, Op::Put { .. } | Op::Delete { .. })),
            _ => false,
        };
        if !well_formed || !self.otherwise.is_empty() || !self.guards.is_empty() || !self.requires.is_empty()
            || !self.require.is_empty() || self.window != Window::default() || self.custody_request_digest.is_some()
        {
            return Err(source_command_shape());
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn partitions(entries: &[(i32, i64)]) -> SourceCursor { SourceCursor::Partitions(entries.iter().copied().collect()) }

    #[test]
    fn an_ingest_is_keyed_by_its_binding_and_its_end() {
        let end = partitions(&[(0, 5)]);
        assert_eq!(Transact::source_ingest(3, Vec::new(), end.clone(), Vec::new()).key, Transact::source_ingest(3, Vec::new(), end.clone(), Vec::new()).key);
        assert_ne!(Transact::source_ingest(3, Vec::new(), end.clone(), Vec::new()).key, Transact::source_ingest(4, Vec::new(), end, Vec::new()).key,
            "a batch read again under a later binding is a new transaction");
        assert_ne!(Transact::source_ingest(3, Vec::new(), partitions(&[(0, 5)]), Vec::new()).key,
            Transact::source_ingest(3, Vec::new(), partitions(&[(0, 6)]), Vec::new()).key);
    }

    #[test]
    fn a_source_command_carries_only_its_own_operations() {
        let ingest = Transact::source_ingest(3, Vec::new(), partitions(&[(0, 5)]), Vec::new());
        assert!(ingest.check_source_command().is_ok());
        let mut featured = ingest.clone();
        featured.require.push("a-feature".into());
        assert_eq!(featured.check_source_command().unwrap_err().code, "rtdb/source-command");
        let mut rekeyed = ingest;
        rekeyed.key = b"client".to_vec();
        assert_eq!(rekeyed.check_source_command().unwrap_err().code, "rtdb/source-command");
    }

    #[test]
    fn a_source_command_does_not_decode_from_a_request() {
        let ingest = Transact::source_ingest(3, Vec::new(), partitions(&[(0, 5)]), Vec::new());
        let encoded = encoding::encode(&ingest.ops[0]).unwrap();
        assert!(encoding::decode::<Op>(&encoded).is_err());
    }
}
