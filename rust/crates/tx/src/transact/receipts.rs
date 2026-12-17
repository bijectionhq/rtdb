//! Receipts as rows of `rtdb$receipts` (`dev/doc/bounded-writer-cutover.md` §2.6): written in
//! the same staged write as their transaction, read back through the decision's read set.

use rtdb_format::log_record::RecordFacts;
use rtdb_catalog::Admission;
use rtdb_fold_persisted::persisted::prefetch;
use rtdb_unit_store::cache::BufferPool;

use rtdb_typed::judge::judge_step::{ReceiptState, ReceiptStep, decide_receipt};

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
    /// The row a replayed record writes, its publication intent derived from the record's canonical request.
    pub(super) fn of(receipt: Receipt, tx: &ResolvedTransact) -> Result<Self> {
        let publication_intent = if receipt.adapter.is_some() {
            let request = tx.canonical_request().ok_or_else(invalid_record)?.decode()?;
            request.adapter.as_ref().ok_or_else(invalid_record)?;
            request.retained_publication_intent()
        } else {
            None
        };
        Ok(Self::new(receipt, tx, publication_intent))
    }

    /// The row a record writes whose retained publication intent its decision already holds.
    pub(super) fn new(receipt: Receipt, tx: &ResolvedTransact, publication_intent: Option<[u8; 32]>) -> Self {
        Self { receipt, fingerprint: tx.fingerprint.into(), receipt_namespace: tx.receipt_namespace, publication_intent, anchor: tx.anchor() }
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
        Ok(super::outcome::with_extension(&self.receipt, encoded))
    }

    /// The receipt a row's body holds. The row identity supplies its anchor.
    pub(crate) fn decode(bytes: &[u8], anchor: Place, facts: &dyn RecordFacts) -> Result<Self> {
        let (extension, bytes) = super::outcome::split_extension(bytes, facts)?;
        let stored: crate::family::proto::StoredReceipt = crate::family::decode(bytes)?;
        if stored.publication_intent.is_some() && stored.fingerprint.is_none() {
            return Err(invalid_record());
        }
        let mut receipt = super::outcome::receipt_of(stored.receipt)?;
        if let Some(extension) = &extension {
            facts.validate_receipt_extension(extension, receipt.basis.position())?;
        }
        receipt.extension = extension;
        Ok(Self {
            receipt,
            fingerprint: ReceiptFingerprint(stored.fingerprint.map(|digest| crate::family::array(digest, "receipt fingerprint")).transpose()?),
            receipt_namespace: stored.receipt_namespace.map(|namespace| crate::family::array(namespace, "receipt namespace")).transpose()?,
            publication_intent: stored.publication_intent.map(|digest| crate::family::array(digest, "publication intent")).transpose()?,
            anchor,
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

    /// The one receipt rule ([`decide_receipt`]) over this row: once its retention `expired` the key refuses, a row
    /// without the `retained` commitment a retry compares is unverifiable at its position and still occupies its key, and
    /// only a matching commitment answers the first recorded outcome. No row here is absent, so it never proceeds.
    pub(super) fn decide(&self, expired: bool, retained: Option<[u8; 32]>, wanted: [u8; 32]) -> ReceiptStep<()> {
        decide_receipt(match (expired, retained) {
            (true, _) => ReceiptState::Expired,
            (false, None) => ReceiptState::Redacted { position: self.receipt.basis.position() },
            (false, Some(original)) => ReceiptState::Comparable { fingerprint_matches: original == wanted, recorded: () },
        })
    }

    /// Whether a retry's fingerprint `wanted` names this row's request, under [`Self::decide`] with no retention lapse:
    /// a redacted body refuses `RetryUnverifiable` rather than answering either way.
    pub(super) fn compare(&self, wanted: [u8; 32]) -> Result<bool> {
        match self.decide(false, self.fingerprint.digest(), wanted) {
            ReceiptStep::Replay(()) => Ok(true),
            ReceiptStep::KeyConflict => Ok(false),
            ReceiptStep::RetryUnverifiable { position } => Err(crate::ledger::retry_unverifiable(position)),
            ReceiptStep::Proceed | ReceiptStep::KeyExpired => Err(invalid_record()),
        }
    }
}

/// The committed receipt under `(namespace, key)`.
pub(super) fn find_receipt(reads: &Reads<'_>, key: &[u8], namespace: Option<[u8; 32]>) -> Result<Option<StoredReceipt>> {
    find_receipt_at(reads, Place::Home, key, namespace)
}

/// The receipt of `key` on the surviving line. A key whose receipt an in-place restore undid has none there, yet answers
/// [`super::receipt_restored`]: the lineage's undone receipt is evidence of its prior use, so no caller reads the miss as a
/// fresh key (X-E1). This is every retained-receipt lookup's one read.
pub(super) fn find_receipt_at(reads: &Reads<'_>, anchor: Place, key: &[u8], namespace: Option<[u8; 32]>) -> Result<Option<StoredReceipt>> {
    validate_key(key)?;
    let Some(row) = reads.receipt_at(anchor, namespace, key)? else {
        return match reads.head().meta.undone_receipt(reads.receipt_iid(anchor, namespace, key)) {
            Some(mark) => Err(super::receipt_restored(reads.head().cut().basis.database_id(), mark)),
            None => Ok(None),
        };
    };
    StoredReceipt::decode(&row.encoded, row.anchor, reads.record_facts()).map(Some)
}

/// A read-only query's answer, or the keys to prefetch before asking again.
pub enum Lookup<T> {
    Found(T),
    NeedReads(BTreeSet<rtdb_fold_persisted::persisted::ReadKey>),
}

/// A durable comparison whose receipt still needs the caller's projection.
pub enum RetryVerdict {
    Replay(Receipt),
    KeyConflict(Receipt),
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

fn lookup<T>(set: &rtdb_fold_persisted::persisted::ReadSet, head: &HeadState, facts: &dyn RecordFacts, read: impl FnOnce(&Reads<'_>) -> Result<T>) -> Result<Lookup<T>> {
    let reads = Reads::new(set, head, facts);
    let result = read(&reads);
    let misses = reads.misses();
    if !misses.is_empty() { return Ok(Lookup::NeedReads(misses)); }
    result.map(Lookup::Found)
}

pub(crate) fn lookup_view<T>(
    set: &ReadSet, head: &HeadState, facts: &dyn RecordFacts, read: impl FnOnce(&super::state::View<'_>) -> Result<T>,
) -> Result<Lookup<T>> {
    lookup(set, head, facts, |reads| read(&super::state::View { head, cut: head.cut(), reads }))
}

pub fn require_retained_staging_release(
    release: rtdb_fold_persisted::history::StagingRelease, retention: std::time::Duration, witnessed: Option<Timestamp>,
) -> Result<()> {
    require_retained_publication_time(release.decided_at, retention, witnessed)
}

fn require_retained_publication_time(time: Timestamp, retention: std::time::Duration, witnessed: Option<Timestamp>) -> Result<()> {
    if super::adapter_resolve::receipt_expired(time, retention, witnessed) {
        let kind = rtdb_value::error::Kind::NotFound(rtdb_value::error::NotFoundKind::KeyExpired);
        return Err(Anomaly::from_code(kind.code(), "The retained publication key expired"));
    }
    Ok(())
}

impl TransactState {
    /// A retry still goes through the typed judge, but its decision needs no new family cut.
    pub fn has_adapter_receipt(&self, set: &ReadSet, request: &GuardedWrite) -> Result<Lookup<bool>> {
        lookup(set, self.head(), self.record_facts(), |reads| {
            Ok(find_receipt_at(reads, request.anchor, &request.key, None)?.is_some())
        })
    }

    /// Any recorded outcome under a publication-domain key prevents Stage from changing its manifest.
    pub fn require_open_publication(&self, set: &ReadSet, key: &[u8]) -> Result<Lookup<()>> {
        lookup(set, self.head(), self.record_facts(), |reads| {
            if find_receipt(reads, key, None)?.is_some() {
                return Err(conflicting_key());
            }
            Ok(())
        })
    }

    /// Abandon may release held stock behind a recorded refusal, while an applied Publish already consumed the key.
    pub fn require_unconsumed_publication(&self, set: &ReadSet, key: &[u8]) -> Result<Lookup<()>> {
        lookup(set, self.head(), self.record_facts(), |reads| {
            let Some(stored) = find_receipt(reads, key, None)? else { return Ok(()); };
            if matches!(&stored.receipt.outcome, Outcome::Refused { .. }) { return Ok(()); }
            let meta = &self.head().meta;
            let retention = super::adapter_resolve::adapter_receipt_retention(self.adapter_receipt_retention(), meta.readable_window());
            require_retained_publication_time(stored.receipt.system_time, retention, meta.witnessed_lo())?;
            stored.require_comparable_body()?;
            if stored.publication_intent.is_none() {
                return Err(crate::ledger::retry_unverifiable(stored.receipt.basis.position()));
            }
            Err(conflicting_key())
        })
    }

    /// Compares the exact terminal request at the durable head, before touching any retired part body.
    pub fn retry_publication(&self, set: &ReadSet, key: &[u8], intent: [u8; 32]) -> Result<Lookup<Option<Receipt>>> {
        use super::adapter_resolve::{adapter_receipt_retention, answer, receipt_expired};
        use rtdb_typed::submit::{Evidence, Refusal};

        lookup(set, self.head(), self.record_facts(), |reads| {
            let Some(stored) = find_receipt(reads, key, None)? else { return Ok(None); };
            let meta = &self.head().meta;
            let retention = adapter_receipt_retention(self.adapter_receipt_retention(), meta.readable_window());
            let expired = receipt_expired(stored.receipt.system_time, retention, meta.witnessed_lo());
            // A redacted row still occupies the key when its authenticated intent is unavailable.
            let refusal = match stored.decide(expired, stored.publication_intent, intent) {
                ReceiptStep::Replay(()) => return Ok(Some(replay(&stored.receipt))),
                ReceiptStep::KeyConflict => Refusal::KeyConflict,
                ReceiptStep::KeyExpired => Refusal::KeyExpired,
                ReceiptStep::RetryUnverifiable { position } => Refusal::RetryUnverifiable { position: rtdb_value::coord::Version(position) },
                ReceiptStep::Proceed => return Err(invalid_record()),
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

    /// The physical `Iid` under which `rtdb$receipts` stores `(anchor, namespace, key)` in this head.
    pub fn anchored_receipt_iid(&self, key: &[u8], namespace: Option<[u8; 32]>, anchor: Place) -> rtdb_value::id::Iid {
        let table = rtdb_fold_core::temporal::time_map::receipts_table();
        let id = rtdb_fold_core::temporal::time_map::anchored_receipt_id(anchor, namespace, key);
        self.head().snapshot().iids(&table).at(anchor, &id)
    }

    /// Only a complete lookup of the recorded original slot can yield absence.
    pub fn original_receipt(
        &self, set: &ReadSet, key: &[u8], namespace: [u8; 32], anchor: Place,
    ) -> Result<Lookup<Option<Receipt>>> {
        lookup(set, self.head(), self.record_facts(), |reads| {
            Ok(find_receipt_at(reads, anchor, key, Some(namespace))?.map(|stored| replay(&stored.receipt)))
        })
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
        lookup(set, self.head(), self.record_facts(), |reads| {
            let stored = find_receipt_at(reads, anchor, key, namespace)?.ok_or_else(unknown_receipt)?;
            match wanted {
                ReceiptMatch::AdapterFingerprint(fingerprint) => {
                    use super::adapter_resolve::{adapter_receipt_retention, receipt_expired};
                    let meta = &self.head().meta;
                    let retention = adapter_receipt_retention(self.adapter_receipt_retention(), meta.readable_window());
                    match stored.decide(receipt_expired(stored.receipt.system_time, retention, meta.witnessed_lo()), stored.fingerprint.digest(), fingerprint) {
                        ReceiptStep::Replay(()) if stored.receipt.adapter.is_some() => {}
                        ReceiptStep::Replay(()) | ReceiptStep::KeyExpired => return Err(unknown_receipt()),
                        ReceiptStep::KeyConflict => return Err(conflicting_key()),
                        ReceiptStep::RetryUnverifiable { position } => return Err(crate::ledger::retry_unverifiable(position)),
                        ReceiptStep::Proceed => return Err(invalid_record()),
                    }
                }
                // A status names the key alone, yet a redacted body answers its position only: never the outcome erasure covered.
                ReceiptMatch::Key => stored.require_comparable_body()?,
            }
            Ok(replay(&stored.receipt))
        })
    }

    /// The durable receipt of a family erase resolution, where the member resolved the erase already.
    pub fn resolution_retry(&self, set: &ReadSet, resolution: &crate::request::FamilyResolution) -> Result<Lookup<Option<Receipt>>> {
        lookup_view(set, self.head(), self.record_facts(), |view| super::decide::resolve::retry_receipt(view, resolution))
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
            Request::Write(write) => match self.retry_receipt(set, write, namespace)? {
                Lookup::Found(Some(RetryVerdict::KeyConflict(_))) => Err(conflicting_key()),
                Lookup::Found(Some(RetryVerdict::Replay(receipt))) => Ok(Lookup::Found(Some(receipt))),
                Lookup::Found(None) => Ok(Lookup::Found(None)),
                Lookup::NeedReads(keys) => Ok(Lookup::NeedReads(keys)),
            },
            Request::Resolve(resolution) => self.resolution_retry(set, resolution),
            Request::Publication(_) => Ok(Lookup::Found(None)),
            Request::Router(router) => {
                let key = router.retry()?;
                lookup_view(set, self.head(), self.record_facts(), |view| super::decide::router::retry_receipt(view, &key))
            }
            Request::RouterCalibration(router) => {
                let key = router.retry()?;
                lookup_view(set, self.head(), self.record_facts(), |view| super::decide::router::retry_receipt(view, &key))
            }
        }
    }

    /// Reads the durable receipt for a row write, catalog write or erase before admission.
    pub fn retry_receipt(
        &self, set: &ReadSet, request: &GuardedWrite, namespace: Option<[u8; 32]>,
    ) -> Result<Lookup<Option<RetryVerdict>>> {
        self.retry_receipt_at(set, request, namespace, request.anchor)
    }

    /// Compares the request at the anchor found in its retained receipt identity.
    pub fn retry_receipt_at(
        &self, set: &ReadSet, request: &GuardedWrite, namespace: Option<[u8; 32]>, anchor: Place,
    ) -> Result<Lookup<Option<RetryVerdict>>> {
        let namespace = request.receipt_namespace(namespace);
        lookup(set, self.head(), self.record_facts(), |reads| {
            let Some(stored) = find_receipt_at(reads, anchor, &request.key, namespace)? else {
                return Ok(None);
            };
            if request.adapter_submit().is_some() {
                return super::adapter_resolve::retry_adapter(
                    self.head().cut(), &self.head().meta, request, &stored, self.adapter_receipt_retention(),
                ).map(|receipt| Some(RetryVerdict::Replay(receipt)));
            }
            if !stored.compare(request.retained_retry_fingerprint(stored.receipt.not_after)?)? {
                return Ok(Some(RetryVerdict::KeyConflict(stored.receipt)));
            }
            Ok(Some(RetryVerdict::Replay(replay(&stored.receipt))))
        })
    }
}

/// An observation of the selected history, never evidence that the keyed write did not apply: a send the log still
/// holds, or a reader behind the writer, answers the same miss. Only a Transact under the same key settles it.
pub(super) fn unknown_receipt() -> Anomaly {
    Anomaly::from_code(
        crate::errors::UNKNOWN_TRANSACTION,
        "No transaction outcome is recorded for this key in the selected history yet; this does not show the write did not apply. Retry the write under the same key to settle it",
    )
}

pub(super) fn conflicting_key() -> Anomaly {
    Anomaly::from_code(crate::errors::IDEMPOTENCY_KEY, "The key belongs to a different transaction")
}

pub(super) fn replay(receipt: &Receipt) -> Receipt {
    Receipt { replayed: true, ..receipt.clone() }
}

impl Receipt {
    /// Whether this receipt names the entry its own decision committed: an applied outcome, not a refusal, and for an
    /// adapter submission one that applied, never a validation answered at a cut without a record. Only such an entry
    /// can carry the write admission an exact retry and `TxStatus` disclose ([`crate::log_entry::committed_write_admission`]).
    pub fn names_committed_entry(&self) -> bool {
        !matches!(self.outcome, Outcome::Refused { .. })
            && matches!(self.adapter, None | Some(rtdb_typed::submit::Evidence::Applied { .. }))
    }

    /// Answers a retry joined to a write whose receipt has reached the durable head.
    pub fn replay_for(&self, original: &GuardedWrite, retry: &GuardedWrite) -> Result<RetryVerdict> {
        let requested = retry.retained_retry_fingerprint(self.not_after)?;
        let decided = original.retained_retry_fingerprint(self.not_after)?;
        if requested != decided { return Ok(RetryVerdict::KeyConflict(self.clone())); }
        Ok(RetryVerdict::Replay(replay(self)))
    }
}

pub(super) fn validate_key(key: &[u8]) -> Result<()> {
    if !(16..=64).contains(&key.len()) {
        return Err(Anomaly::from_code(crate::errors::INVALID_IDEMPOTENCY_KEY, "An idempotency key must contain 16 to 64 bytes"));
    }
    Ok(())
}
