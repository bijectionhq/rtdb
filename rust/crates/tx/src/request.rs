//! The closed set of kernel requests admitted at the database's ordering point.

use std::collections::BTreeSet;

use rtdb_fold_persisted::meta::Reinstated;
pub use rtdb_fold_persisted::table_catalog::{
    Decision as PublicationDecision, PublicationRequest, PublicationView,
};
use rtdb_format::source::{PgPosition, SourceBinding, SourceCursor};
pub use rtdb_reclaim::erase::decide::{
    EraseForm, ErasureDecision, ErasureRequest, PendingEraseState, PlacedEraseRow,
};
use rtdb_value::{error::{Anomaly, Result}, id::TableRef};
use serde::Serialize;
use sha2::{Digest, Sha256};

use crate::{
    external_source::{IngestBatch, SourceWrite},
    transact::{Transact, TxKey, encoding},
};

/// Which kernel family a [`Request`] belongs to, for writer admission checks.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RequestKind {
    Write,
    Source,
    Erasure,
    Publication,
}

/// The closed set of requests admitted by the database writer.
/// Dispatched by one exhaustive `match` in [`crate::decide`].
pub enum Request {
    Write(Box<Transact>),
    Source(SourceStep),
    Erasure(ErasureRequest),
    Publication(PublicationRequest),
}

impl Request {
    pub fn kind(&self) -> RequestKind {
        match self {
            Self::Write(_) => RequestKind::Write,
            Self::Source(_) => RequestKind::Source,
            Self::Erasure(_) => RequestKind::Erasure,
            Self::Publication(_) => RequestKind::Publication,
        }
    }

    pub fn tables(&self) -> BTreeSet<TableRef> {
        match self {
            Self::Write(write) => write.tables(),
            Self::Source(step) => step.tables().cloned().collect(),
            Self::Erasure(erasure) => BTreeSet::from([erasure.table().clone()]),
            Self::Publication(_) => BTreeSet::new(),
        }
    }

    pub fn admission_bytes(&self) -> Result<u64> {
        match self {
            Self::Write(write) => write.admission_bytes(),
            Self::Source(step) => step.admission_bytes(),
            Self::Erasure(erasure) => erasure_admission_bytes(erasure),
            Self::Publication(_) => Ok(0),
        }
    }
}

pub fn erasure_fingerprint(request: &ErasureRequest) -> Result<[u8; 32]> {
    let bytes = encoding::encode(request).map_err(|error| {
        Anomaly::incorrect("rtdb/transaction-encoding", error.to_string())
    })?;
    let mut digest = Sha256::new();
    digest.update(b"rtdb/erasure-request/v1\0");
    digest.update(bytes);
    Ok(digest.finalize().into())
}

pub fn erasure_admission_bytes(request: &ErasureRequest) -> Result<u64> {
    let length = encoding::encode(request)
        .map_err(|error| Anomaly::incorrect("rtdb/transaction-encoding", error.to_string()))?
        .len();
    Ok(u64::try_from(length).unwrap_or(u64::MAX))
}

/// A source transition submitted at the database's ordering point.
#[derive(Clone)]
pub enum SourceStep {
    Bind { retry_key: Vec<u8>, binding: SourceBinding, cursor: Option<SourceCursor> },
    Unbind { retry_key: Vec<u8> },
    Restart { bound_at: u64, snapshot_until: Option<SourceCursor> },
    Ingest(IngestStep),
}

/// An ingest batch after the writer has read the erasure ledger.
/// Its retry identity describes the upstream batch before any filtering.
#[derive(Clone)]
pub struct IngestStep {
    pub(crate) bound_at: u64,
    pub(crate) end: SourceCursor,
    pub(crate) rows: Vec<SourceWrite>,
    pub(crate) reinstated: Vec<Reinstated>,
    retry: SourceRetry,
}

#[derive(Clone)]
pub struct SourceRetry {
    pub(crate) key: TxKey,
    pub(crate) fingerprint: [u8; 32],
}

impl SourceRetry {
    pub fn ingest(batch: &IngestBatch) -> Result<Self> {
        Self::new(ingest_key(batch.bound_at, &batch.end), b"ingest", batch)
    }

    fn new(key: Vec<u8>, kind: &[u8], body: &impl Serialize) -> Result<Self> {
        let bytes = encoding::encode(body).map_err(|error| {
            Anomaly::incorrect("rtdb/transaction-encoding", error.to_string())
        })?;
        let mut digest = Sha256::new();
        digest.update(b"rtdb/source-step/v1\0");
        digest.update(kind);
        digest.update([0]);
        digest.update(bytes);
        Ok(Self {
            key: TxKey { namespace: Some(receipt_namespace()), key },
            fingerprint: digest.finalize().into(),
        })
    }

    pub fn key(&self) -> &TxKey { &self.key }
}

impl SourceStep {
    pub fn ingest(batch: &IngestBatch, rows: Vec<SourceWrite>, reinstated: Vec<Reinstated>) -> Result<Self> {
        Ok(Self::Ingest(IngestStep {
            bound_at: batch.bound_at,
            end: batch.end.clone(),
            rows,
            reinstated,
            retry: SourceRetry::ingest(batch)?,
        }))
    }

    pub fn retry(&self) -> Result<SourceRetry> {
        match self {
            Self::Bind { retry_key, binding, cursor } =>
                SourceRetry::new(bind_key(retry_key), b"bind", &(binding, cursor)),
            Self::Unbind { retry_key } =>
                SourceRetry::new(unbind_key(retry_key), b"unbind", &()),
            Self::Restart { bound_at, snapshot_until } =>
                SourceRetry::new(restart_key(*bound_at), b"restart", snapshot_until),
            Self::Ingest(ingest) => Ok(SourceRetry {
                key: ingest.retry.key.clone(),
                fingerprint: ingest.retry.fingerprint,
            }),
        }
    }

    pub(crate) fn rows(&self) -> &[SourceWrite] {
        match self {
            Self::Bind { .. } | Self::Unbind { .. } | Self::Restart { .. } => &[],
            Self::Ingest(ingest) => &ingest.rows,
        }
    }

    pub fn tables(&self) -> impl Iterator<Item = &TableRef> {
        self.rows().iter().map(|row| match row {
            SourceWrite::Put { table, .. } | SourceWrite::Delete { table, .. } => table,
        })
    }

    pub fn admission_bytes(&self) -> Result<u64> {
        let length = match self {
            Self::Bind { retry_key, binding, cursor } => encoding::encode(&(retry_key, binding, cursor)),
            Self::Unbind { retry_key } => encoding::encode(retry_key),
            Self::Restart { bound_at, snapshot_until } => encoding::encode(&(bound_at, snapshot_until)),
            Self::Ingest(ingest) => encoding::encode(&(&ingest.end, &ingest.rows, &ingest.reinstated)),
        }.map_err(|error| Anomaly::incorrect("rtdb/transaction-encoding", error.to_string()))?.len();
        Ok(u64::try_from(length).unwrap_or(u64::MAX))
    }
}

fn restart_key(previous_binding: u64) -> Vec<u8> {
    let mut hash = Sha256::new();
    hash.update(b"rtdb/v1/source-restart\0");
    hash.update(previous_binding.to_be_bytes());
    hash.finalize().to_vec()
}

pub(crate) fn receipt_namespace() -> [u8; 32] {
    Sha256::digest(b"rtdb/v1/source-receipt\0").into()
}

/// An ingest's receipt key: the binding it was read under and the cursor it ends at, so a batch that commits twice
/// answers from its receipt, and one read again under a later binding does not.
pub(crate) fn ingest_key(bound_at: u64, end: &SourceCursor) -> Vec<u8> {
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

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;

    #[test]
    fn ingest_retry_distinguishes_the_binding_and_end() {
        let mut batch = IngestBatch {
            bound_at: 3,
            rows: Vec::new(),
            end: SourceCursor::Partitions(BTreeMap::from([(0, 5)])),
        };
        let original = SourceRetry::ingest(&batch).unwrap();
        let same = SourceRetry::ingest(&batch).unwrap();
        assert_eq!(original.key, same.key);
        assert_eq!(original.fingerprint, same.fingerprint);
        batch.bound_at += 1;
        assert_ne!(original.key, SourceRetry::ingest(&batch).unwrap().key);
        batch.bound_at -= 1;
        batch.end = SourceCursor::Partitions(BTreeMap::from([(0, 6)]));
        assert_ne!(original.key, SourceRetry::ingest(&batch).unwrap().key);
    }
}
