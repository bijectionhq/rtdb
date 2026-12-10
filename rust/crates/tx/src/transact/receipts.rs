//! Receipts as rows of `rtdb$receipts` (`dev/doc/bounded-writer-cutover.md` §2.6): written in
//! the same staged write as their transaction, read back through the decision's read set.

use rtdb_fold_persisted::catalog::Admission;
use rtdb_fold_persisted::persisted::prefetch;
use rtdb_unit_store::cache::BufferPool;

use super::db_writer::{ReceiptRow, Reads};
use super::*;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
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

/// A receipt as its row of `rtdb$receipts` stores it: its body is the tx outcome family's `rtdb.tx.StoredReceipt`.
#[derive(Clone, Debug)]
pub(crate) struct StoredReceipt {
    pub(crate) receipt: Receipt,
    pub(super) fingerprint: ReceiptFingerprint,
    pub(super) receipt_namespace: Option<[u8; 32]>,
    /// The place its row is anchored at, which the row's `_id` carries rather than its body (SHARD-v1 §11 F8).
    pub(super) anchor: Place,
}

impl StoredReceipt {
    pub(super) fn of(receipt: Receipt, tx: &ResolvedTransact) -> Self {
        Self {
            receipt, fingerprint: tx.fingerprint.into(), receipt_namespace: tx.receipt_namespace,
            anchor: tx.anchor(),
        }
    }

    /// The row's body: its receipt, adapter evidence included, its fingerprint unless redacted, and its namespace.
    pub(super) fn encode(&self) -> Result<Vec<u8>> {
        use prost::Message;
        Ok(crate::family::proto::StoredReceipt {
            receipt: Some(super::outcome::receipt(&self.receipt)?),
            fingerprint: self.fingerprint.0.map(|digest| digest.to_vec()),
            receipt_namespace: self.receipt_namespace.map(|namespace| namespace.to_vec()),
        }.encode_to_vec())
    }

    /// The receipt a row's body holds. Its anchor is its row's `_id`'s, never its body's, so it decodes at `Home`.
    pub(crate) fn decode(bytes: &[u8]) -> Result<Self> {
        let stored: crate::family::proto::StoredReceipt = crate::family::decode(bytes)?;
        Ok(Self {
            receipt: super::outcome::receipt_of(stored.receipt)?,
            fingerprint: ReceiptFingerprint(stored.fingerprint.map(|digest| crate::family::array(digest, "receipt fingerprint")).transpose()?),
            receipt_namespace: stored.receipt_namespace.map(|namespace| crate::family::array(namespace, "receipt namespace")).transpose()?,
            anchor: Place::Home,
        })
    }

    /// The receipt's row under `namespace`, at the anchor place its request named.
    pub(super) fn row(&self, namespace: Option<[u8; 32]>) -> Result<ReceiptRow> {
        Ok(ReceiptRow { namespace, key: self.receipt.key.clone(), encoded: self.encode()?, anchor: self.anchor })
    }

    pub(super) fn require_comparable_body(&self) -> Result<()> {
        if self.fingerprint.0.is_none() {
            return Err(crate::ledger::retry_unverifiable(self.receipt.basis.position()));
        }
        Ok(())
    }
}

/// The committed receipt under `(namespace, key)`.
pub(super) fn find_receipt(reads: &Reads<'_>, key: &[u8], namespace: Option<[u8; 32]>) -> Result<Option<StoredReceipt>> {
    find_receipt_at(reads, Place::Home, key, namespace)
}

pub(super) fn find_receipt_at(reads: &Reads<'_>, anchor: Place, key: &[u8], namespace: Option<[u8; 32]>) -> Result<Option<StoredReceipt>> {
    validate_key(key)?;
    reads.receipt_at(anchor, namespace, key)?.map(|bytes| StoredReceipt::decode(&bytes)).transpose()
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
    lookup(set, head, |reads| read(&super::state::View { head, cut: head.cut(), reads }))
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
        lookup(set, self.head(), |reads| {
            let stored = find_receipt_at(reads, anchor, key, namespace)?.ok_or_else(unknown_receipt)?;
            Ok(replay(&stored.receipt))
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
            Ok(replay(&stored.receipt))
        })
    }

    pub fn source_retry(&self, set: &ReadSet, retry: &crate::request::SourceRetry) -> Result<Lookup<Option<Receipt>>> {
        lookup_view(set, self.head(), |view| super::decide::source::retry_receipt(view, retry))
    }

    /// The durable receipt of a family erase resolution, where the member resolved the erase already.
    pub fn resolution_retry(&self, set: &ReadSet, resolution: &crate::request::FamilyResolution) -> Result<Lookup<Option<Receipt>>> {
        lookup_view(set, self.head(), |view| super::decide::resolve::retry_receipt(view, resolution))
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
            Request::Resolve(resolution) => {
                let (key, _) = resolution.retry();
                Some(Self::receipt_read_key(&key.key, key.namespace))
            }
            Request::Publication(_) => None,
            Request::Router(router) => {
                let key = router.retry()?;
                Some(Self::receipt_read_key(&key.key, key.namespace))
            }
            Request::RouterCalibration(router) => {
                let key = router.retry()?;
                Some(Self::receipt_read_key(&key.key, key.namespace))
            }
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
            Request::Resolve(resolution) => self.resolution_retry(set, resolution),
            Request::Publication(_) => Ok(Lookup::Found(None)),
            Request::Router(router) => {
                let key = router.retry()?;
                lookup_view(set, self.head(), |view| super::decide::router::retry_receipt(view, &key))
            }
            Request::RouterCalibration(router) => {
                let key = router.retry()?;
                lookup_view(set, self.head(), |view| super::decide::router::retry_receipt(view, &key))
            }
        }
    }

    /// Reads the durable receipt for a row write, catalog write or erase before admission.
    pub fn retry_receipt(
        &self, set: &ReadSet, request: &GuardedWrite, namespace: Option<[u8; 32]>,
    ) -> Result<Lookup<Option<Receipt>>> {
        let namespace = request.receipt_namespace(namespace);
        lookup(set, self.head(), |reads| {
            let Some(stored) = find_receipt_at(reads, request.anchor, &request.key, namespace)? else {
                return Ok(None);
            };
            stored.require_comparable_body()?;
            if stored.fingerprint != request.retry_fingerprint(&request.canonical_request()?) {
                return Err(conflicting_key());
            }
            Ok(Some(replay(&stored.receipt)))
        })
    }
}

pub(super) fn unknown_receipt() -> Anomaly {
    Anomaly::from_code(
        crate::errors::UNKNOWN_TRANSACTION,
        "No transaction outcome is recorded for this key in the selected history",
    )
}

pub(super) fn conflicting_key() -> Anomaly {
    Anomaly::from_code(crate::errors::IDEMPOTENCY_KEY, "The key belongs to a different transaction")
}

pub(super) fn replay(receipt: &Receipt) -> Receipt {
    Receipt { replayed: true, ..receipt.clone() }
}

impl Receipt {
    /// Answers a retry joined to a write whose receipt has reached the durable head.
    pub fn replay_for(&self, original: &GuardedWrite, retry: &GuardedWrite) -> Result<Self> {
        let requested = retry.retry_fingerprint(&retry.canonical_request()?);
        let decided = original.retry_fingerprint(&original.canonical_request()?);
        if requested != decided { return Err(crate::ledger::conflicting_key_with(self)); }
        Ok(replay(self))
    }
}

pub(super) fn validate_key(key: &[u8]) -> Result<()> {
    if !(16..=64).contains(&key.len()) {
        return Err(Anomaly::from_code(crate::errors::INVALID_IDEMPOTENCY_KEY, "An idempotency key must contain 16 to 64 bytes"));
    }
    Ok(())
}
