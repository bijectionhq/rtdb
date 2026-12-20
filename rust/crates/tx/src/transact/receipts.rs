//! Receipts as rows of `rtdb$receipts` (`dev/doc/bounded-writer-cutover.md` §2.6): written in
//! the same staged write as their transaction, read back through the decision's read set.

use rtdb_format::log_record::RecordFacts;
use rtdb_catalog::Admission;
use rtdb_fold_persisted::persisted::prefetch;
use rtdb_unit_store::cache::BufferPool;
use rtdb_value::retry_identity::RetryIdentity;
use rtdb_value::unit_digest::UnitDigest;

use rtdb_typed::judge::judge_step::{ReceiptState, ReceiptStep, decide_receipt};

use super::db_writer::{ReceiptRow, Reads};
use super::*;

/// Selects whether anchored receipt lookup also compares the retained adapter request.
#[derive(Clone, Copy)]
pub enum ReceiptMatch {
    Key,
    AdapterFingerprint([u8; 32]),
}

/// A receipt as its row of `rtdb$receipts` stores it: its body is the tx outcome family's `rtdb.tx.StoredReceipt`.
/// A body always carries its fingerprint: erasure removes a receipt's body whole, leaving [`Retained::Redacted`].
#[derive(Clone, Debug)]
pub(crate) struct StoredReceipt {
    pub(crate) receipt: Receipt,
    pub(super) fingerprint: [u8; 32],
    pub(super) receipt_namespace: Option<[u8; 32]>,
    pub(super) publication_intent: Option<[u8; 32]>,
    /// The place its row is anchored at, which the row's `_id` carries rather than its body (SHARD-v1 §11 F8).
    pub(super) anchor: Place,
}

impl StoredReceipt {
    /// Abandon still needs the exact held manifest. This answers only
    /// whether the recorded decision could have consumed that stock.
    pub(super) fn consumed_publication(&self) -> bool {
        self.publication_intent.is_some() && !matches!(&self.receipt.outcome, Outcome::Refused { .. })
    }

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
        Self { receipt, fingerprint: tx.fingerprint, receipt_namespace: tx.receipt_namespace, publication_intent, anchor: tx.anchor() }
    }

    /// The row's body: its receipt, adapter evidence included, its fingerprint and its namespace.
    pub(super) fn encode(&self) -> Result<Vec<u8>> {
        use prost::Message;
        let encoded = crate::family::proto::StoredReceipt {
            receipt: Some(super::outcome::receipt(&self.receipt)?),
            fingerprint: Some(self.fingerprint.to_vec()),
            receipt_namespace: self.receipt_namespace.map(|namespace| namespace.to_vec()),
            publication_intent: self.publication_intent.map(|digest| digest.to_vec()),
        }.encode_to_vec();
        Ok(super::outcome::with_extension(&self.receipt, encoded))
    }

    /// The receipt a row's body holds. The row identity supplies its anchor.
    pub(crate) fn decode(bytes: &[u8], anchor: Place, facts: &dyn RecordFacts) -> Result<Self> {
        let (extension, bytes) = super::outcome::split_extension(bytes, facts)?;
        let stored: crate::family::proto::StoredReceipt = crate::family::decode(bytes)?;
        let mut receipt = super::outcome::receipt_of(stored.receipt)?;
        if let Some(extension) = &extension {
            facts.validate_receipt_extension(extension, receipt.basis.position())?;
        }
        receipt.extension = extension;
        Ok(Self {
            receipt,
            fingerprint: crate::family::array(stored.fingerprint.ok_or_else(invalid_record)?, "receipt fingerprint")?,
            receipt_namespace: stored.receipt_namespace.map(|namespace| crate::family::array(namespace, "receipt namespace")).transpose()?,
            publication_intent: stored.publication_intent.map(|digest| crate::family::array(digest, "publication intent")).transpose()?,
            anchor,
        })
    }

    /// The receipt's row under its encoded namespace, at the anchor place its request named, attached to the erasure `units` its
    /// transaction depends on ([`ResolvedTransact::receipt_units`]).
    pub(super) fn row(&self, units: &BTreeSet<Vec<u8>>) -> Result<ReceiptRow> {
        Ok(ReceiptRow { namespace: self.receipt_namespace, key: self.receipt.key.clone(), encoded: self.encode()?, anchor: self.anchor, units: units.clone() })
    }

    /// Compare only a body that survived the caller's retention policy.
    pub(super) fn compare(&self, wanted: [u8; 32]) -> Result<bool> {
        match decide_receipt(ReceiptState::Comparable { fingerprint_matches: self.fingerprint == wanted, recorded: () }) {
            ReceiptStep::Replay(()) => Ok(true),
            ReceiptStep::KeyConflict => Ok(false),
            ReceiptStep::RetryUnverifiable { .. } | ReceiptStep::Proceed | ReceiptStep::KeyExpired => Err(invalid_record()),
        }
    }
}

/// A retained receipt row as a reader finds it: its body, or the occupancy a family erase left of it
/// (`spec/erasure.allium` `ReceiptsRedactWhatErasureCovers`). A redacted row is never absent: it still occupies its key,
/// so a retry under the key cannot execute again, and it discloses no outcome, fingerprint or branch.
#[derive(Clone, Debug)]
pub(crate) enum Retained<T> {
    Body(T),
    /// Recorded at `position` and system time `system_time`, its body redacted.
    Redacted { position: u64, system_time: Timestamp },
    /// An expired adapter answer carries its armed deadline here too.
    /// A bounded key reached its `horizon` at the head's folded witnessed bound. It is judged from the key before its row is
    /// read: a row compaction dropped, one it has not reached and one that never existed answer alike.
    Expired { horizon: Timestamp },
}

impl<T> Retained<T> {
    /// The body; a redacted row refuses `RetryUnverifiable` at its position, and an expired key `KeyExpired`.
    pub(crate) fn body(self) -> Result<T> {
        match self {
            Self::Body(body) => Ok(body),
            Self::Redacted { position, .. } => Err(crate::ledger::retry_unverifiable(position)),
            Self::Expired { horizon } => Err(crate::ledger::expired_key(horizon)),
        }
    }

    pub(crate) fn as_ref(&self) -> Retained<&T> {
        match self {
            Self::Body(body) => Retained::Body(body),
            Self::Redacted { position, system_time } => Retained::Redacted { position: *position, system_time: *system_time },
            Self::Expired { horizon } => Retained::Expired { horizon: *horizon },
        }
    }

    fn try_map<U>(self, f: impl FnOnce(T) -> Result<U>) -> Result<Retained<U>> {
        Ok(match self {
            Self::Body(body) => Retained::Body(f(body)?),
            Self::Redacted { position, system_time } => Retained::Redacted { position, system_time },
            Self::Expired { horizon } => Retained::Expired { horizon },
        })
    }
}

impl Retained<&StoredReceipt> {
    /// Project the selected row at the folded floor before comparing a request.
    /// Bounded keys were judged before lookup. For perpetual keys a lapsed
    /// answer still occupies its slot, even after undo or erasure.
    pub(super) fn at_floor(self, key: &RetryIdentity, retention: std::time::Duration, witnessed: Option<Timestamp>) -> Self {
        if key.horizon().is_some() { return self; }
        let recorded = match &self {
            Self::Expired { .. } => return self,
            Self::Body(stored) => stored.receipt.system_time,
            Self::Redacted { system_time, .. } => *system_time,
        };
        match super::adapter_resolve::expired_deadline(recorded, retention, witnessed) {
            Some(horizon) => Self::Expired { horizon },
            None => self,
        }
    }
}

/// The committed receipt under `(namespace, key)`.
pub(super) fn find_receipt(reads: &Reads<'_>, key: &RetryIdentity, namespace: Option<[u8; 32]>) -> Result<Option<Retained<StoredReceipt>>> {
    find_receipt_at(reads, Place::Home, key, namespace)
}

/// The receipt of `key`: its body, or the occupancy a family erase left of it. A restore leaves the row of a receipt it
/// undid in place, and it answers exactly as a redacted row: occupied at its recorded position and time, with no outcome,
/// so a retry is `RetryUnverifiable` until its retention lapses and is never decided afresh (`spec/history.allium`
/// `UndoneReceiptReadsAsRedacted`). A bounded key past its horizon is [`Retained::Expired`] whatever its row holds. The
/// embedded host answers the same (`MemoryDatabase::undo_receipts`). This is every retained-receipt lookup's one read.
pub(super) fn find_receipt_at(reads: &Reads<'_>, anchor: Place, key: &RetryIdentity, namespace: Option<[u8; 32]>) -> Result<Option<Retained<StoredReceipt>>> {
    let meta = &reads.head().meta;
    if let Some(horizon) = key.horizon().filter(|_| key.expired(meta.effective_retry_floor())) {
        return Ok(Some(Retained::Expired { horizon }));
    }
    if reads.cut() != reads.head().cut() {
        return Err(Anomaly::from_code(rtdb_fold_persisted::errors::READ_SET_CUT,
            "Receipt lookup requires the selected predecessor's read set").with_prior_use_unknown());
    }
    let Some(row) = reads.receipt_at(anchor, namespace, key)? else { return Ok(None) };
    let retained = row.try_map(|(body, position, system_time)| {
        let stored = StoredReceipt::decode(body, anchor, reads.record_facts())?;
        if &stored.receipt.key != key || stored.receipt_namespace != namespace
            || !meta.contains_origin(stored.receipt.basis)
        {
            return Err(invalid_record());
        }
        // Direct adapter answers, including frameless firing refusals, are
        // staged at the decision itself. A valid older basis in this lineage
        // does not authenticate a body transplanted into another event.
        if (stored.receipt.adapter.is_some() || retired_sources_evidence(&stored.receipt).is_some())
            && (stored.receipt.basis.position() != position || stored.receipt.system_time != system_time)
        {
            return Err(invalid_record().with_prior_use_unknown());
        }
        Ok(stored)
    })?;
    Ok(Some(match retained {
        Retained::Body(stored) if meta.receipt_undone(stored.receipt.basis.position()) => Retained::Redacted {
            position: stored.receipt.basis.position(), system_time: stored.receipt.system_time,
        },
        retained => retained,
    }))
}

impl ResolvedTransact {
    /// The erasure units its receipt row depends on ([`Self::bind_receipt_units`]).
    pub(crate) fn receipt_units(&self) -> &BTreeSet<Vec<u8>> { &self.receipt_units }

    /// Binds its receipt to what it depends on: the units of every row it writes, and everything its decision read in `set`
    /// ([`ReadSet::dependencies`]), so its guards, bounds, selected branch and refusal causes are covered. A later family
    /// erase closing any of them redacts the receipt row's body; the row keeps occupying its key, so the request is never
    /// executed again ([`Retained::Redacted`]). Receipt rows are no rows of the transaction: their attachments are not
    /// counted.
    ///
    /// An erase reads what it erases, so its own receipt would name what it closes. Where the answer is only an
    /// acknowledgement those entries are left out and a retry replays it. Any other answer may tell of the erased rows, so
    /// it is withheld from every retry, which learns the position and reads the erase's status there.
    pub(super) fn bind_receipt_units(&mut self, set: &ReadSet) -> Result<()> {
        let receipts = rtdb_fold_core::temporal::time_map::receipts_table();
        let mut entries = set.dependencies();
        entries.extend(self.metadata.instant_units().cloned());
        for effect in &self.effects {
            match effect {
                Effect::Put { table, cells, .. } if *table != receipts =>
                    entries.extend(crate::erased_units::row_units(cells.get(rtdb_typed::model::UNITS))),
                Effect::Delete { units, .. } | Effect::DeletePlaced { units, .. } => entries.extend(units.iter().cloned()),
                _ => {}
            }
        }
        if self.effects.iter().any(Effect::records_erasure) {
            if self.acknowledges_only()? {
                let closed: BTreeSet<UnitDigest> = crate::record_effect::closed_by(&self.effects).into_iter().collect();
                entries.retain(|entry| !closed.contains(&UnitDigest::of(entry)));
            } else {
                entries.insert(rtdb_fold_core::erasure::dependency::withheld());
            }
        }
        self.receipt_units = entries;
        Ok(())
    }

    /// Whether its answer tells the holder of its request nothing but that it committed and where. A member's resolution of
    /// an inherited erase is the cell's own request and answers no application.
    fn acknowledges_only(&self) -> Result<bool> {
        if self.effects.iter().any(|effect| matches!(effect, Effect::FamilyErase { .. })) { return Ok(true); }
        let request = self.canonical_request().ok_or_else(invalid_record)?.decode()?;
        Ok(match (&request.adapter, &self.receipt.adapter) {
            (Some(adapter), Some(evidence)) => evidence.acknowledges_only(&adapter.submit),
            (None, None) => request.guards.is_empty() && self.receipt.cancelled_deadlines.is_empty(),
            _ => false,
        })
    }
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
    // With no initial keys, let the selected head answer before opening any table.
    let mut reads = if first.is_empty() {
        ReadSet::empty(cut)
    } else {
        prefetch(head, buffers, &first, cut, admission).await?
    };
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
    if super::adapter_resolve::expired_deadline(release.decided_at, retention, witnessed).is_some() { return Err(expired_publication()); }
    Ok(())
}

/// Carry the very receipt compared by the judge into replay. Only a
/// completed lookup can expose Proceed. Missing reads take precedence in lookup.
pub(super) fn publication_step(row: Option<Retained<&StoredReceipt>>, intent: [u8; 32]) -> ReceiptStep<&Receipt> {
    decide_receipt(match row {
        None => ReceiptState::Absent,
        Some(Retained::Body(stored)) => ReceiptState::Comparable {
            fingerprint_matches: stored.publication_intent == Some(intent), recorded: &stored.receipt,
        },
        Some(Retained::Redacted { position, .. }) => ReceiptState::Redacted { position },
        Some(Retained::Expired { .. }) => ReceiptState::Expired,
    })
}

fn expired_publication() -> Anomaly {
    let kind = rtdb_value::error::Kind::NotFound(rtdb_value::error::NotFoundKind::KeyExpired);
    Anomaly::from_code(kind.code(), "The retained publication key expired")
}

impl TransactState {
    /// A retry still goes through the typed judge, but its decision needs no new family cut.
    pub fn has_adapter_receipt(&self, set: &ReadSet, request: &GuardedWrite) -> Result<Lookup<bool>> {
        lookup(set, self.head(), self.record_facts(), |reads| {
            Ok(find_receipt_at(reads, request.anchor, &request.key, None)?.is_some())
        })
    }

    /// Any recorded outcome under a publication-domain key prevents Stage from changing its manifest.
    pub fn require_open_publication(&self, set: &ReadSet, key: &RetryIdentity) -> Result<Lookup<()>> {
        lookup(set, self.head(), self.record_facts(), |reads| {
            match find_receipt(reads, key, None)? {
                None => Ok(()),
                Some(Retained::Expired { horizon }) => Err(crate::ledger::expired_key(horizon)),
                Some(_) => Err(conflicting_key()),
            }
        })
    }

    /// Abandon may release held stock behind a recorded refusal, while an applied Publish already consumed the key.
    pub fn require_unconsumed_publication(&self, set: &ReadSet, key: &RetryIdentity) -> Result<Lookup<()>> {
        lookup(set, self.head(), self.record_facts(), |reads| {
            let Some(retained) = find_receipt(reads, key, None)? else { return Ok(()); };
            // A redacted row hides whether it recorded a refusal, so it never releases held stock.
            let stored = retained.body()?;
            // An inline Submit of the key consumed no staged part.
            if !stored.consumed_publication() { return Ok(()); }
            let meta = &self.head().meta;
            let retention = super::adapter_resolve::adapter_receipt_retention(self.adapter_receipt_retention(), meta.readable_window());
            if let Retained::Expired { .. } = Retained::Body(&stored).at_floor(key, retention, meta.effective_retry_floor()) { return Err(expired_publication()); }
            Err(conflicting_key())
        })
    }

    /// Compares the exact terminal request at the durable head, before touching any retired part body.
    pub fn retry_publication(&self, set: &ReadSet, key: &RetryIdentity, intent: [u8; 32]) -> Result<Lookup<Option<Receipt>>> {
        use super::adapter_resolve::{adapter_receipt_retention, answer};
        use rtdb_typed::submit::{Evidence, Refusal};

        lookup(set, self.head(), self.record_facts(), |reads| {
            let retained = find_receipt(reads, key, None)?;
            let meta = &self.head().meta;
            let retention = adapter_receipt_retention(self.adapter_receipt_retention(), meta.readable_window());
            let row = retained.as_ref().map(|row| row.as_ref().at_floor(key, retention, meta.effective_retry_floor()));
            let refusal = match publication_step(row, intent) {
                ReceiptStep::Proceed => return Ok(None),
                ReceiptStep::Replay(original) => return Ok(Some(replay(original))),
                ReceiptStep::KeyConflict => Refusal::KeyConflict,
                ReceiptStep::KeyExpired => Refusal::KeyExpired,
                ReceiptStep::RetryUnverifiable { position } => Refusal::RetryUnverifiable { position: rtdb_value::coord::Version(position) },
            };
            Ok(Some(answer(key, self.head().cut(), Evidence::Unrecorded(refusal))))
        })
    }

    /// The read a `TxStatus` for `key` needs.
    pub fn receipt_read_key(key: &RetryIdentity, namespace: Option<[u8; 32]>) -> rtdb_fold_persisted::persisted::ReadKey {
        ReceiptRow::read_key(namespace, key)
    }

    /// The read a `TxStatus` for `key` anchored at `anchor` needs.
    pub fn anchored_receipt_read_key(key: &RetryIdentity, namespace: Option<[u8; 32]>, anchor: Place) -> rtdb_fold_persisted::persisted::ReadKey {
        ReceiptRow::read_key_at(anchor, namespace, key)
    }

    /// The physical `Iid` under which `rtdb$receipts` stores `(anchor, namespace, key)` in this head.
    pub fn anchored_receipt_iid(&self, key: &RetryIdentity, namespace: Option<[u8; 32]>, anchor: Place) -> rtdb_value::id::Iid {
        let table = rtdb_fold_core::temporal::time_map::receipts_table();
        let id = rtdb_fold_core::temporal::time_map::anchored_receipt_id(anchor, namespace, key.as_bytes());
        self.head().snapshot().iids(&table).at(anchor, &id)
    }

    /// Only a complete lookup of the recorded original slot can yield absence.
    pub fn original_receipt(
        &self, set: &ReadSet, key: &RetryIdentity, namespace: [u8; 32], anchor: Place,
    ) -> Result<Lookup<Option<Receipt>>> {
        lookup(set, self.head(), self.record_facts(), |reads| {
            find_receipt_at(reads, anchor, key, Some(namespace))?.map(|retained| Ok(replay(&retained.body()?.receipt))).transpose()
        })
    }

    /// `TxStatus`: the receipt under `key` in this history. A key whose timed write is still
    /// pending yields a pending error.
    pub fn tx_status(&self, set: &rtdb_fold_persisted::persisted::ReadSet, key: &RetryIdentity, namespace: Option<[u8; 32]>) -> Result<Lookup<Receipt>> {
        self.anchored_tx_status(set, key, namespace, Place::Home, ReceiptMatch::Key)
    }

    /// Reads an anchored receipt, comparing its exact request when recovering an adapter result.
    pub fn anchored_tx_status(
        &self, set: &ReadSet, key: &RetryIdentity, namespace: Option<[u8; 32]>, anchor: Place, wanted: ReceiptMatch,
    ) -> Result<Lookup<Receipt>> {
        lookup(set, self.head(), self.record_facts(), |reads| {
            let retained = find_receipt_at(reads, anchor, key, namespace)?.ok_or_else(unknown_receipt)?;
            let stored = match wanted {
                ReceiptMatch::Key => retained.as_ref().body()?,
                ReceiptMatch::AdapterFingerprint(fingerprint) => {
                    let meta = &self.head().meta;
                    let retention = super::adapter_resolve::adapter_receipt_retention(self.adapter_receipt_retention(), meta.readable_window());
                    let stored = retained.as_ref().at_floor(key, retention, meta.effective_retry_floor()).body()?;
                    if !stored.compare(fingerprint)? || (stored.receipt.adapter.is_none() && retired_sources_evidence(&stored.receipt).is_none()) {
                        return Err(conflicting_key());
                    }
                    stored
                }
            };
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
            let Some(retained) = find_receipt_at(reads, anchor, &request.key, namespace)? else {
                return Ok(None);
            };
            if request.adapter_submit().is_some() {
                return super::adapter_resolve::retry_adapter(
                    self.head().cut(), &self.head().meta, request, &retained, self.adapter_receipt_retention(),
                ).map(|receipt| Some(RetryVerdict::Replay(receipt)));
            }
            let stored = retained.body()?;
            if !stored.compare(request.retry_fingerprint(&request.canonical_request()?))? {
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
    /// Compare the durable decision before projection. Replay, request-local
    /// reservation guards and separately disclosed admission are observations.
    pub fn same_recorded_decision(&self, other: &Self) -> bool {
        self.key == other.key && self.basis == other.basis && self.system_time == other.system_time
            && self.outcome == other.outcome && self.adapter == other.adapter
            && self.erasure == other.erasure && self.extension == other.extension
            && self.cancelled_deadlines == other.cancelled_deadlines
    }

    /// Whether this receipt names the entry its own decision committed: an applied outcome, not a refusal, and for an
    /// adapter submission one that applied, never a validation answered at a cut without a record. Only such an entry
    /// can carry the write admission an exact retry and `TxStatus` disclose ([`crate::log_entry::committed_write_admission`]).
    pub fn names_committed_entry(&self) -> bool {
        !matches!(self.outcome, Outcome::Refused { .. })
            && matches!(self.adapter, None | Some(rtdb_typed::submit::Evidence::Applied { .. }))
    }
}
