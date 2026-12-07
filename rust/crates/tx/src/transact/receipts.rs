//! Receipts as rows of `rtdb$receipts` (`dev/doc/bounded-writer-cutover.md` §2.6): written in
//! the same staged write as their transaction, read back through the decision's read set.

use rtdb_fold_persisted::table_catalog::Admission;
use rtdb_fold_persisted::persisted::prefetch;
use rtdb_unit_store::cache::BufferPool;

use super::db_writer::{ReceiptRow, Reads};
use super::*;

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(transparent)]
pub(super) struct ReceiptFingerprint(Option<[u8; 32]>);

impl ReceiptFingerprint {
    /// The fingerprint, unless the receipt's body was redacted.
    pub(super) fn digest(self) -> Option<[u8; 32]> {
        self.0
    }

    pub(super) fn project_retained(self, digest: [u8; 32]) -> Self {
        Self(self.0.map(|_| digest))
    }
}

impl From<[u8; 32]> for ReceiptFingerprint {
    fn from(digest: [u8; 32]) -> Self {
        Self(Some(digest))
    }
}

impl PartialEq<[u8; 32]> for ReceiptFingerprint {
    fn eq(&self, digest: &[u8; 32]) -> bool {
        self.0.as_ref() == Some(digest)
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct StoredReceipt {
    pub(super) receipt: Receipt,
    pub(super) fingerprint: ReceiptFingerprint,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) receipt_namespace: Option<[u8; 32]>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) workload: Option<WorkloadFamily>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) workload_digest: Option<[u8; 32]>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) timed_store: Option<TimedStoreEvidence>,
    /// Set only on the pending erase receipt, once replication installs it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) installed: Option<InstalledReceipt>,
    /// The place its row is anchored at, which the row's `_id` carries rather than its body (SHARD-v1 §11 F8).
    #[serde(skip)]
    pub(super) anchor: Place,
}

impl StoredReceipt {
    pub(super) fn of(receipt: Receipt, tx: &ResolvedTransact) -> Self {
        Self {
            receipt, fingerprint: tx.fingerprint.into(), receipt_namespace: tx.receipt_namespace,
            workload: tx.workload, workload_digest: tx.workload_digest, timed_store: tx.timed_store, installed: None,
            anchor: tx.anchor(),
        }
    }

    /// The row's cell is self-describing CBOR, so absent optional fields are skipped.
    pub(super) fn encode(&self) -> Result<Vec<u8>> {
        let mut bytes = Vec::new();
        ciborium::into_writer(self, &mut bytes).map_err(|error| Anomaly::fault("rtdb/receipt-encoding", error.to_string()))?;
        Ok(bytes)
    }

    pub(super) fn decode(bytes: &[u8]) -> Result<Self> {
        ciborium::from_reader(bytes).map_err(|error| Anomaly::fault("rtdb/receipt-decoding", error.to_string()))
    }

    /// The receipt's row under `namespace`, at the anchor place its request named.
    pub(super) fn row(&self, namespace: Option<[u8; 32]>) -> Result<ReceiptRow> {
        Ok(ReceiptRow { namespace, key: self.receipt.key.clone(), encoded: self.encode()?, anchor: self.anchor })
    }

    pub(super) fn require_comparable_body(&self) -> Result<()> {
        if self.fingerprint.0.is_none() {
            return Err(crate::bounded_retry::retry_unverifiable(self.receipt.basis.position()));
        }
        Ok(())
    }

    pub(super) fn matches_workload_digest(&self, digest: [u8; 32]) -> bool {
        self.fingerprint.0.is_some_and(|fingerprint| self.workload_digest.unwrap_or(fingerprint) == digest)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct InstalledReceipt {
    pub source: rtdb_budget::position::SourcePosition,
    pub replica: rtdb_budget::position::ReplicaPosition,
    pub term: rtdb_format::term::Term,
}

/// The committed receipt under `(namespace, key)`; a booked funding offer is still pending.
pub(super) fn find_receipt(reads: &Reads<'_>, key: &[u8], namespace: Option<[u8; 32]>) -> Result<Option<StoredReceipt>> {
    find_receipt_at(reads, Place::Home, key, namespace)
}

pub(super) fn find_receipt_at(reads: &Reads<'_>, anchor: Place, key: &[u8], namespace: Option<[u8; 32]>) -> Result<Option<StoredReceipt>> {
    validate_key(key)?;
    let Some(stored) = reads.receipt_at(anchor, namespace, key)?.map(|bytes| StoredReceipt::decode(&bytes)).transpose()? else {
        return Ok(None);
    };
    if stored.receipt.decision_clock.is_some_and(|offer| offer.booked()) {
        return Err(pending_error());
    }
    Ok(Some(stored))
}

/// A read-only query's answer, or the keys to prefetch before asking again.
pub enum Lookup<T> {
    Found(T),
    NeedReads(BTreeSet<rtdb_fold_persisted::persisted::ReadKey>),
}

/// Answers a read-only query at `head`, prefetching `first` and then each set of keys the query names, and returns the reads it answered over.
pub async fn read_until<T>(
    head: &HeadState, buffers: &Arc<BufferPool>, admission: &mut Admission, first: BTreeSet<ReadKey>,
    mut query: impl FnMut(&ReadSet) -> Result<Lookup<T>>,
) -> Result<(T, ReadSet)> {
    let cut = head.cut();
    let mut reads = prefetch(head, buffers, &first, cut, admission).await?;
    loop {
        match query(&reads)? {
            Lookup::Found(found) => return Ok((found, reads)),
            Lookup::NeedReads(more) => reads.merge(prefetch(head, buffers, &more, cut, admission).await?)?,
        }
    }
}

fn lookup<T>(set: &rtdb_fold_persisted::persisted::ReadSet, head: &HeadState, read: impl FnOnce(&Reads<'_>) -> Result<T>) -> Result<Lookup<T>> {
    let reads = Reads::new(set, head);
    let result = read(&reads);
    let misses = reads.misses();
    if !misses.is_empty() { return Ok(Lookup::NeedReads(misses)); }
    result.map(Lookup::Found)
}

pub(crate) fn lookup_view<T>(
    set: &ReadSet, head: &HeadState, read: impl FnOnce(&super::state::View<'_>) -> Result<T>,
) -> Result<Lookup<T>> {
    lookup(set, head, |reads| read(&super::state::View { head, cut: head.cut(), reads, settlement: state::Settlement::Ready }))
}

impl TransactState {
    /// The read a `TxStatus` for `key` needs.
    pub fn receipt_read_key(key: &[u8], namespace: Option<[u8; 32]>) -> rtdb_fold_persisted::persisted::ReadKey {
        ReceiptRow::read_key(namespace, key)
    }

    /// The read a `TxStatus` for `key` anchored at `anchor` needs.
    pub fn anchored_receipt_read_key(key: &[u8], namespace: Option<[u8; 32]>, anchor: Place) -> rtdb_fold_persisted::persisted::ReadKey {
        ReceiptRow::read_key_at(anchor, namespace, key)
    }

    /// `TxStatus`: the receipt under `key` in this history. A key whose timed write is still
    /// pending yields a pending error.
    pub fn tx_status(&self, set: &rtdb_fold_persisted::persisted::ReadSet, key: &[u8], namespace: Option<[u8; 32]>) -> Result<Lookup<Receipt>> {
        self.anchored_tx_status(set, key, namespace, Place::Home)
    }

    /// `TxStatus` for a request that named `anchor`: the receipt under `key` at that place.
    pub fn anchored_tx_status(
        &self, set: &rtdb_fold_persisted::persisted::ReadSet, key: &[u8], namespace: Option<[u8; 32]>, anchor: Place,
    ) -> Result<Lookup<Receipt>> {
        if self.pending.as_ref().is_some_and(|pending| {
            pending.tx.receipt_namespace == namespace && pending.tx.receipt.key == key
        }) {
            return Err(pending_error());
        }
        lookup(set, self.head(), |reads| {
            let stored = find_receipt_at(reads, anchor, key, namespace)?.ok_or_else(unknown_receipt)?;
            Ok(replay(&self.settle_erasure(stored.receipt)))
        })
    }

    /// Compare a retry to an already applied admission without resolving it or recording a new write.
    pub fn recover_exact(
        &self, set: &rtdb_fold_persisted::persisted::ReadSet, key: &[u8], namespace: Option<[u8; 32]>, fingerprint: [u8; 32],
    ) -> Result<Lookup<Receipt>> {
        lookup(set, self.head(), |reads| {
            let stored = find_receipt(reads, key, namespace)?.ok_or_else(unknown_receipt)?;
            stored.require_comparable_body()?;
            if stored.fingerprint != fingerprint {
                return Err(conflicting_key());
            }
            Ok(replay(&self.settle_erasure(stored.receipt)))
        })
    }

    pub fn source_retry(&self, set: &ReadSet, retry: &crate::request::SourceRetry) -> Result<Lookup<Option<Receipt>>> {
        lookup_view(set, self.head(), |view| super::decide::source::retry_receipt(view, retry))
    }

    /// Reads the durable receipt for an erasure request before admission, settling its armed deadline.
    pub fn erasure_retry(
        &self,
        set: &ReadSet,
        request: &crate::request::ErasureRequest,
    ) -> Result<Lookup<Option<Receipt>>> {
        let pending = self.pending_erasure();
        lookup_view(set, self.head(), |view| {
            super::decide::erasure::retry_receipt(view, request, pending)
        })
    }

    /// The receipt read key for any closed kernel request that records a receipt in `rtdb$receipts`.
    pub fn receipt_read_key_for(
        request: &crate::request::Request,
        namespace: Option<[u8; 32]>,
    ) -> Result<Option<rtdb_fold_persisted::persisted::ReadKey>> {
        use crate::request::Request;
        Ok(match request {
            Request::Write(write) => Some(Self::anchored_receipt_read_key(
                &write.key,
                write.receipt_namespace(namespace),
                write.anchor,
            )),
            Request::Source(step) => {
                let retry = step.retry()?;
                let key = retry.key();
                Some(Self::receipt_read_key(&key.key, key.namespace))
            }
            Request::Erasure(erasure) => Some(Self::receipt_read_key(&erasure.key, None)),
            Request::Publication(_) => None,
        })
    }

    /// Looks up a durable retry receipt for any closed kernel request.
    pub fn retry_for(
        &self,
        set: &ReadSet,
        request: &crate::request::Request,
        namespace: Option<[u8; 32]>,
    ) -> Result<Lookup<Option<Receipt>>> {
        use crate::request::Request;
        match request {
            Request::Write(write) => self.retry_receipt(set, write, namespace),
            Request::Source(step) => self.source_retry(set, &step.retry()?),
            Request::Erasure(erasure) => self.erasure_retry(set, erasure),
            Request::Publication(_) => Ok(Lookup::Found(None)),
        }
    }

    /// Reads the durable receipt for a row write, catalog write or erase before admission.
    pub fn retry_receipt(
        &self, set: &ReadSet, request: &Transact, namespace: Option<[u8; 32]>,
    ) -> Result<Lookup<Option<Receipt>>> {
        let namespace = request.receipt_namespace(namespace);
        lookup(set, self.head(), |reads| {
            let Some(stored) = find_receipt_at(reads, request.anchor, &request.key, namespace)? else {
                return Ok(None);
            };
            stored.require_comparable_body()?;
            if stored.workload.is_some() || stored.receipt.decision_clock.is_some()
                || stored.fingerprint != request.retry_fingerprint(&request.canonical_request()?)
            {
                return Err(conflicting_key());
            }
            Ok(Some(replay(&self.settle_erasure(stored.receipt))))
        })
    }

    /// The original applied receipt of a custody command, at exactly `basis`.
    pub fn original_custody_receipt(
        &self, set: &rtdb_fold_persisted::persisted::ReadSet, key: &[u8], namespace: Option<[u8; 32]>, basis: Basis,
    ) -> Result<Lookup<Receipt>> {
        self.original_receipt(set, key, namespace, basis, decide::original_custody_family)
    }

    pub fn original_writer_receipt(
        &self, set: &rtdb_fold_persisted::persisted::ReadSet, key: &[u8], namespace: Option<[u8; 32]>, basis: Basis,
    ) -> Result<Lookup<Receipt>> {
        self.original_receipt(set, key, namespace, basis, |family| matches!(family,
            WorkloadFamily::CustodyWrite | WorkloadFamily::ClaimWriter))
    }

    fn original_receipt(
        &self, set: &rtdb_fold_persisted::persisted::ReadSet, key: &[u8], namespace: Option<[u8; 32]>, basis: Basis,
        allows_family: impl Fn(WorkloadFamily) -> bool,
    ) -> Result<Lookup<Receipt>> {
        lookup(set, self.head(), |reads| {
            let view = state::View { head: self.head(), cut: self.cut(), reads, settlement: self.settlement() };
            decide::exact_original_receipt(&view, key, namespace, basis, allows_family)
        })
    }

    /// Records replication's installation of the pending erase receipt.
    pub fn install_receipt_position(
        &mut self, namespace: Option<[u8; 32]>, receipt: &Receipt, position: InstalledReceipt,
    ) -> Result<()> {
        let pending = self.pending_erasure.as_mut()
            .filter(|pending| pending.key.namespace == namespace && pending.key.key == receipt.key)
            .ok_or_else(invalid_record)?;
        if pending.receipt.receipt != *receipt || pending.receipt.installed.is_some() {
            return Err(invalid_record());
        }
        pending.receipt.installed = Some(position);
        Ok(())
    }
}

pub(super) fn unknown_receipt() -> Anomaly {
    Anomaly::new(
        AnomalyCategory::NotFound,
        "rtdb/unknown-transaction",
        "No transaction outcome is recorded for this key in the selected history",
    )
}

pub(super) fn conflicting_key() -> Anomaly {
    Anomaly::new(AnomalyCategory::Conflict, "rtdb/idempotency-key", "The key belongs to a different transaction")
}

pub(super) fn replay(receipt: &Receipt) -> Receipt {
    Receipt { replayed: true, ..receipt.clone() }
}

impl Receipt {
    /// Answers a retry joined to a write whose receipt has reached the durable head.
    pub fn replay_for(&self, original: &Transact, retry: &Transact) -> Result<Self> {
        let requested = retry.retry_fingerprint(&retry.canonical_request()?);
        let decided = original.retry_fingerprint(&original.canonical_request()?);
        if requested != decided { return Err(conflicting_key()); }
        Ok(replay(self))
    }
}

pub(super) fn validate_key(key: &[u8]) -> Result<()> {
    if !(16..=64).contains(&key.len()) {
        return Err(Anomaly::incorrect("rtdb/invalid-idempotency-key", "An idempotency key must contain 16 to 64 bytes"));
    }
    Ok(())
}
