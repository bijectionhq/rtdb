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

/// Selects whether anchored receipt lookup also compares the retained adapter request.
#[derive(Clone, Copy)]
pub enum ReceiptMatch {
    Key,
    AdapterFingerprint([u8; 32]),
}

/// A receipt as its row of `rtdb$receipts` stores it: its body is the tx outcome family's `rtdb.tx.StoredReceipt`.
#[derive(Clone, Debug)]
pub(crate) struct StoredReceipt {
    pub(crate) receipt: Receipt,
    pub(super) fingerprint: ReceiptFingerprint,
    pub(super) receipt_namespace: Option<[u8; 32]>,
    pub(super) publication_intent: Option<[u8; 32]>,
    /// The place its row is anchored at, which the row's `_id` carries rather than its body (SHARD-v1 §11 F8).
    pub(super) anchor: Place,
}

impl StoredReceipt {
    pub(super) fn of(receipt: Receipt, tx: &ResolvedTransact) -> Result<Self> {
        let cover = tx.request.as_ref().map(super::CanonicalRequest::custody_edep).transpose()?.flatten();
        let publication_intent = if tx.metadata.staging().is_some() {
            tx.canonical_request().ok_or_else(invalid_record)?.decode()?.adapter
                .ok_or_else(invalid_record)?.publication_intent
        } else if tx.kept_owner.is_some() || tx.is_recorded_total_bound_refusal() || tx.is_recorded_fence_refusal() {
            // The share of a publication settled across the owners of a database of shards (SHARD-v2 R37) writes its receipt at
            // the anchor's owner, which may hold no part: the intent is the request's, whatever this owner settles.
            match tx.canonical_request() {
                Some(request) => request.decode()?.adapter.and_then(|adapter| adapter.publication_intent),
                None => None,
            }
        } else {
            None
        };
        Ok(Self {
            receipt, fingerprint: tx.fingerprint.into(), receipt_namespace: tx.receipt_namespace,
            publication_intent: publication_intent.map(|intent| {
                crate::adapter::bind_custody_edep_fingerprint(intent, cover)
            }),
            anchor: tx.anchor(),
        })
    }

    /// The row's body: its receipt, adapter evidence included, its fingerprint unless redacted, and its namespace.
    pub(super) fn encode(&self) -> Result<Vec<u8>> {
        use prost::Message;
        let encoded = crate::family::proto::StoredReceipt {
            receipt: Some(super::outcome::receipt(&self.receipt)?),
            fingerprint: self.fingerprint.0.map(|digest| digest.to_vec()),
            receipt_namespace: self.receipt_namespace.map(|namespace| namespace.to_vec()),
            publication_intent: self.publication_intent.map(|digest| digest.to_vec()),
        }.encode_to_vec();
        super::outcome::with_xact_opening(&self.receipt, encoded)
    }

    /// The receipt a row's body holds. Its anchor is its row's `_id`'s, never its body's, so it decodes at `Home`.
    pub(crate) fn decode(bytes: &[u8]) -> Result<Self> {
        let (opening, bytes) = super::outcome::split_xact_opening(bytes)?;
        let stored: crate::family::proto::StoredReceipt = crate::family::decode(bytes)?;
        if stored.publication_intent.is_some() && stored.fingerprint.is_none() {
            return Err(invalid_record());
        }
        let mut receipt = super::outcome::receipt_of(stored.receipt)?;
        super::outcome::install_xact_opening(&mut receipt, opening)?;
        Ok(Self {
            receipt,
            fingerprint: ReceiptFingerprint(stored.fingerprint.map(|digest| crate::family::array(digest, "receipt fingerprint")).transpose()?),
            receipt_namespace: stored.receipt_namespace.map(|namespace| crate::family::array(namespace, "receipt namespace")).transpose()?,
            publication_intent: stored.publication_intent.map(|digest| crate::family::array(digest, "publication intent")).transpose()?,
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

    fn is_applied_publication(&self) -> bool {
        // The lookup key is in the publication domain. A redacted body still occupies that key.
        self.fingerprint.digest().is_none()
            || matches!(self.receipt.adapter.as_ref(), Some(rtdb_typed::submit::Evidence::Applied { .. }))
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
    /// A retry still goes through the typed judge, but its decision needs no new family cut.
    pub fn has_adapter_receipt(&self, set: &ReadSet, request: &GuardedWrite) -> Result<Lookup<bool>> {
        lookup(set, self.head(), |reads| {
            Ok(find_receipt_at(reads, request.anchor, &request.key, None)?.is_some())
        })
    }

    /// An applied or capacity-denied Publish consumes its key, so another Stage cannot change its manifest.
    pub fn require_open_publication(&self, set: &ReadSet, key: &[u8]) -> Result<Lookup<()>> {
        lookup(set, self.head(), |reads| {
            if let Some(stored) = find_receipt(reads, key, None)?
                && (stored.is_applied_publication() || super::recorded_total_bound_refusal(&stored.receipt))
            {
                return Err(conflicting_key());
            }
            Ok(())
        })
    }

    /// Compares the exact terminal request at the durable head, before touching any retired part body.
    pub fn retry_publication(&self, set: &ReadSet, key: &[u8], intent: [u8; 32]) -> Result<Lookup<Option<Receipt>>> {
        use super::adapter_resolve::{adapter_receipt_retention, answer, receipt_expired};
        use rtdb_typed::submit::{Evidence, Refusal};

        lookup(set, self.head(), |reads| {
            let Some(stored) = find_receipt(reads, key, None)? else { return Ok(None); };
            if !stored.is_applied_publication() && !super::recorded_total_bound_refusal(&stored.receipt) { return Ok(None); }
            let meta = &self.head().meta;
            let retention = adapter_receipt_retention(self.adapter_receipt_retention(), meta.readable_window());
            let refusal = if receipt_expired(stored.receipt.system_time, retention, meta.witnessed_lo()) {
                Refusal::KeyExpired
            } else {
                match stored.publication_intent {
                    Some(original) if original == intent => return Ok(Some(replay(&stored.receipt))),
                    Some(_) => Refusal::KeyConflict,
                    None => Refusal::RetryUnverifiable { position: stored.receipt.basis.version() },
                }
            };
            Ok(Some(answer(key, self.head().cut(), Evidence::Unrecorded(refusal))))
        })
    }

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
        self.anchored_tx_status(set, key, namespace, Place::Home, ReceiptMatch::Key)
    }

    /// Reads an anchored receipt, comparing its exact request when recovering an adapter result.
    pub fn anchored_tx_status(
        &self, set: &ReadSet, key: &[u8], namespace: Option<[u8; 32]>, anchor: Place, wanted: ReceiptMatch,
    ) -> Result<Lookup<Receipt>> {
        lookup(set, self.head(), |reads| {
            let stored = find_receipt_at(reads, anchor, key, namespace)?.ok_or_else(unknown_receipt)?;
            if let ReceiptMatch::AdapterFingerprint(fingerprint) = wanted {
                use super::adapter_resolve::{adapter_receipt_retention, receipt_expired};
                let meta = &self.head().meta;
                let retention = adapter_receipt_retention(self.adapter_receipt_retention(), meta.readable_window());
                if receipt_expired(stored.receipt.system_time, retention, meta.witnessed_lo()) {
                    return Err(unknown_receipt());
                }
                stored.require_comparable_body()?;
                if stored.fingerprint != fingerprint {
                    return Err(conflicting_key());
                }
                if stored.receipt.adapter.is_none() {
                    return Err(unknown_receipt());
                }
            }
            Ok(replay(&stored.receipt))
        })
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
            Request::Anchors(commit) => {
                let key = commit.retry();
                Some(Self::receipt_read_key(&key.key, key.namespace))
            }
            Request::HoldCopies(commit) => {
                let key = commit.retry();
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
            Request::Anchors(commit) => {
                let key = commit.retry();
                lookup_view(set, self.head(), |view| super::decide::router::retry_receipt(view, &key))
            }
            Request::HoldCopies(commit) => {
                let key = commit.retry();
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
            if request.opens_escrow_issuer() || request.needs_fresh_revocations() {
                use super::adapter_resolve::{adapter_receipt_retention, answer, receipt_expired};
                use rtdb_typed::submit::{Evidence, Refusal};

                let adapter = request.adapter.as_ref().ok_or_else(invalid_record)?;
                let meta = &self.head().meta;
                let retention = adapter_receipt_retention(self.adapter_receipt_retention(), meta.readable_window());
                let refusal = if receipt_expired(stored.receipt.system_time, retention, meta.witnessed_lo()) {
                    Refusal::KeyExpired
                } else {
                    let digest = crate::adapter::ordered_fingerprint(adapter, &adapter.submit).map_err(|_| invalid_record())?;
                    match stored.fingerprint.digest() {
                        Some(original) if original == adapter.visibility.bind_submit_fingerprint(digest) => {
                            return Ok(Some(replay(&stored.receipt)));
                        }
                        Some(_) => Refusal::KeyConflict,
                        None => Refusal::RetryUnverifiable { position: stored.receipt.basis.version() },
                    }
                };
                return Ok(Some(answer(&request.key, self.head().cut(), Evidence::Unrecorded(refusal))));
            }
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
