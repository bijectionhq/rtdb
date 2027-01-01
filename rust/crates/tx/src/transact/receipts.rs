//! Receipts as rows of `rtdb$receipts` (`dev/doc/bounded-writer-cutover.md` §2.6): written in
//! the same staged write as their transaction, read back through the decision's read set.

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod receipts_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod receipts_w35_step;

use rtdb_catalog::Admission;
use rtdb_fold_persisted::persisted::prefetch;
use rtdb_unit_store::cache::BufferPool;
use rtdb_domain::retry_identity::{RetryIdentity, same_slot};
use rtdb_storage_encoding::key_id::KeyId;

use rtdb_query::judge::judge_step::ReceiptStep;

#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod body;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod query;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod retained;
mod vacant;
pub(super) use query::require;
pub(crate) use retained::Retained;
pub(crate) use vacant::{LookedUp, Slot, Vacant};
pub(super) use retained::{from_read, same_row};

use super::db_writer::{ReceiptRow, Reads};
use super::*;

/// A receipt as its row of `rtdb$receipts` stores it: its body is the tx outcome family's `rtdb.tx.StoredReceipt`.
/// A body always carries its fingerprint: erasure removes a receipt's body whole, leaving [`Retained::Redacted`].
/// A writer borrows the transaction's answer. A reader owns the decoded answer.
#[derive(Clone, Debug)]
pub(crate) struct StoredReceipt<R = Receipt> {
    pub(crate) receipt: R,
    pub(super) fingerprint: [u8; 32],
    pub(super) receipt_namespace: Option<[u8; 32]>,
    pub(super) publication_intent: Option<[u8; 32]>,
    /// The place its row is anchored at, which the row's `_id` carries rather than its body (SHARD-v1 §11 F8).
    pub(super) anchor: Place,
}

impl<'a> StoredReceipt<&'a Receipt> {
    /// The row a replayed record writes, its publication intent derived from what the record keeps of its request.
    pub(super) fn of(tx: &'a ResolvedTransact) -> Result<Self> {
        let publication_intent = if tx.receipt.adapter.is_some() {
            let request = tx.decoded_request()?;
            request.submission().ok_or_else(invalid_record)?;
            request.retained_publication_intent()
        } else {
            None
        };
        Ok(Self::new(tx, publication_intent))
    }

    /// The row a record writes whose retained publication intent its decision already holds.
    pub(super) fn new(tx: &'a ResolvedTransact, publication_intent: Option<[u8; 32]>) -> Self {
        Self { receipt: &tx.receipt, fingerprint: tx.fingerprint, receipt_namespace: tx.receipt_namespace, publication_intent, anchor: tx.anchor() }
    }
}

impl<R: std::borrow::Borrow<Receipt>> StoredReceipt<R> {
    /// The row's body: its receipt, adapter evidence included, its fingerprint and its namespace.
    pub(super) fn encode(&self) -> Result<Vec<u8>> {
        let receipt: &Receipt = self.receipt.borrow();
        let fields = body::Fields {
            fingerprint: self.fingerprint, namespace: self.receipt_namespace, intent: self.publication_intent,
        };
        if !fields.admits(receipt.adapter.is_some()) { return Err(invalid_record()); }
        let (length, write) = super::outcome::receipt_writer(receipt, true)?;
        fields.encode(length, write)
            .ok_or_else(|| Anomaly::from_code(crate::errors::RECORD_ENCODING, "Cannot encode the stored receipt at its declared length"))
    }

    /// The receipt's row under its encoded namespace, at the anchor place its request named, attached to the erasure `units` its
    /// transaction depends on ([`ResolvedTransact::receipt_units`]).
    pub(super) fn row<'a>(&'a self, units: &'a BTreeSet<Vec<u8>>) -> Result<ReceiptRow<'a>> {
        let receipt: &Receipt = self.receipt.borrow();
        Ok(ReceiptRow {
            namespace: self.receipt_namespace, key: &receipt.key, encoded: self.encode()?,
            anchor: self.anchor, units,
            decision: receipt.decision,
        })
    }
}

impl StoredReceipt {
    /// Abandon still needs the exact held manifest. This answers only
    /// whether the recorded decision could have consumed that stock.
    pub(super) fn consumed_publication(&self) -> bool {
        receipts_step::consumed(self.publication_intent.is_some(), matches!(&self.receipt.outcome, Outcome::Refused { .. }))
    }

    /// The receipt a row's body holds. The row identity supplies its anchor.
    pub(crate) fn decode(bytes: &[u8], anchor: Place) -> Result<Self> {
        let (payload, fields) = body::decode(bytes).ok_or_else(invalid_record)?;
        let receipt = super::outcome::receipt_of(payload)?;
        if !fields.admits(receipt.adapter.is_some()) { return Err(invalid_record().with_prior_use_unknown()); }
        Ok(Self {
            receipt,
            fingerprint: fields.fingerprint,
            receipt_namespace: fields.namespace,
            publication_intent: fields.intent,
            anchor,
        })
    }

    /// Compare only a body that survived the caller's retention policy.
    pub(super) fn compare(&self, wanted: [u8; 32]) -> bool {
        rtdb_query::judge::judge_step::same_commitment(Some(self.fingerprint), wanted)
    }
}

impl<T> Retained<T> {
    /// The body; a redacted row refuses `RetryUnverifiable` at its position, and an expired key `KeyExpired`.
    pub(crate) fn body(self) -> Result<T> {
        use receipts_step::{Denial, Row};
        receipts_step::disclose(match self {
            Self::Body(body) => Row::Body(body),
            Self::Redacted { position, .. } => Row::Redacted(position),
            Self::Expired { horizon } => Row::Expired(horizon.0),
        }).map_err(|reason| match reason {
            Denial::Unverifiable(position) => crate::ledger::retry_unverifiable(position),
            Denial::Expired(time) => rtdb_domain::retry_key::expired_key(rtdb_value::timestamp::Timestamp(time)),
        })
    }
}

impl Retained<StoredReceipt> {
    /// Project the selected row at the folded floor before comparing a request.
    /// Bounded keys were judged before lookup. For perpetual keys a lapsed
    /// answer still occupies its slot, even after undo or erasure.
    pub(super) fn at_floor(self, key: &RetryIdentity, retention: std::time::Duration, witnessed: Option<rtdb_domain::lapse::WitnessedLower>) -> Self {
        self.at_deadline(
            key.horizon(),
            |stored| stored.receipt.system_time,
            |time| super::adapter_resolve::expired_deadline(time, retention, witnessed),
        )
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
///
/// The horizon is judged from `head` alone, so it answers even over a read set fetched at another cut. Such a set only
/// makes the row unusable ([`rtdb_fold_persisted::errors::READ_SET_CUT`]) and says nothing about how far the log has
/// advanced: a caller settles lag first, by refreshing the head it selects (`RTDB.Core.Resolve.Retained.lookupAt_eq`).
pub(super) fn find_receipt_at(reads: &Reads<'_>, anchor: Place, key: &RetryIdentity, namespace: Option<[u8; 32]>) -> Result<Option<Retained<StoredReceipt>>> {
    let meta = &reads.head().meta;
    retained::above_floor(key.expired_horizon(meta.effective_retry_floor()), || receipt_row_at(reads, anchor, key, namespace))
}

/// The row of a key the retry floor has not reached. Only [`find_receipt_at`] reads it.
fn receipt_row_at(reads: &Reads<'_>, anchor: Place, key: &RetryIdentity, namespace: Option<[u8; 32]>) -> Result<Option<Retained<StoredReceipt>>> {
    let meta = &reads.head().meta;
    let lagging = || Anomaly::from_code(rtdb_fold_persisted::errors::READ_SET_CUT,
        "Receipt lookup requires the selected predecessor's read set").with_prior_use_unknown();
    let read = || reads.receipt_at(anchor, namespace, key);
    retained::selected_row(reads.cut() == reads.head().cut(), lagging, read, |((body, decision), position, system_time)| {
        let mut stored = StoredReceipt::decode(body, anchor)?;
        stored.receipt.decision = decision;
        check_origin(&stored, meta, key, namespace, (position, system_time))?;
        Ok(stored)
    }, |stored: &StoredReceipt| {
        let position = stored.receipt.basis.position();
        (meta.receipt_undone(position), position, stored.receipt.system_time)
    })
}

/// Refuses a body of another slot, of another lineage, or of another event than the row that holds it.
fn check_origin(
    stored: &StoredReceipt, meta: &rtdb_fold_persisted::history::DbHead, key: &RetryIdentity, namespace: Option<[u8; 32]>,
    event: (u64, Timestamp),
) -> Result<()> {
    if !same_slot(key.as_bytes(), namespace, stored.receipt.key.as_bytes(), stored.receipt_namespace)
        || !meta.contains_origin(stored.receipt.basis)
    {
        return Err(invalid_record());
    }
    // Direct adapter answers are staged at the decision itself. A valid older basis in this lineage does not authenticate a
    // body transplanted into another event.
    let own = (stored.receipt.basis.position(), stored.receipt.system_time);
    if !retained::origin_matches(stored.receipt.adapter.is_some(), own, event) { return Err(invalid_record().with_prior_use_unknown()); }
    Ok(())
}

impl ResolvedTransact {
    /// The erasure units its receipt row depends on ([`Self::bind_receipt_units`]).
    pub(crate) fn receipt_units(&self) -> &BTreeSet<Vec<u8>> { &self.receipt_units }

    /// Binds its receipt to what it depends on: the units of an arm a bound denied, which its decision left here
    /// ([`rtdb_submit::submit::Submit::denied_units`]), those of every row it writes, and everything its decision read in `set`
    /// ([`ReadSet::dependencies`]), so its guards, bounds, selected branch and refusal causes are covered. A later family
    /// erase closing any of them redacts the receipt row's body; the row keeps occupying its key, so the request is never
    /// executed again ([`Retained::Redacted`]). Receipt rows are no rows of the transaction: their attachments are not
    /// counted.
    ///
    /// An erase reads what it erases, so its own receipt would name what it closes. Where the receipt is only an
    /// acknowledgement those entries are left out and a retry replays it. Any other receipt may tell of the erased rows, by
    /// its answer or by a guess tested against its digests, so it is withheld from every retry, which learns the position
    /// and reads the erase's status there.
    pub(super) fn bind_receipt_units(&mut self, set: &ReadSet) -> Result<()> {
        let mut entries = set.dependencies();
        entries.append(&mut self.receipt_units);
        for unit in self.metadata.instant_units() { attach_unit(&mut entries, unit); }
        extend_with_written_units(&mut entries, &self.effects);
        if self.effects.iter().any(Effect::records_erasure) { self.bind_erased_units(&mut entries)?; }
        self.receipt_units = entries;
        Ok(())
    }

    fn bind_erased_units(&self, entries: &mut BTreeSet<Vec<u8>>) -> Result<()> {
        if self.acknowledges_only()? {
            let closed: BTreeSet<KeyId> = crate::record_effect::closed_by(&self.effects).into_iter().collect();
            entries.retain(|entry| receipts_w35_step::keeps_unit(closed.contains(&KeyId::of(entry))));
        } else {
            entries.insert(rtdb_fold_core::erasure::dependency::withheld());
        }
        Ok(())
    }

    /// Whether its receipt tells a reader nothing but that it committed and where ([`Evidence::acknowledges_only`]). A
    /// member's resolution of an inherited erase is the cell's own request and answers no application. A native erase names
    /// its rows by id, which the kept fingerprint would confirm.
    ///
    /// [`Evidence::acknowledges_only`]: rtdb_submit::submit::Evidence::acknowledges_only
    fn acknowledges_only(&self) -> Result<bool> {
        let ordered = self.effects.iter().any(is_family_erase) || self.receipt_namespace == Some(crate::typed::routers::router_namespace());
        // A submission with a guard or a second arm is not kept whole, so it never acknowledges only.
        match receipts_w35_step::acknowledgement(ordered, self.opened.author_has_premises()) {
            receipts_w35_step::Acknowledgement::Only => Ok(true),
            receipts_w35_step::Acknowledgement::Withheld => Ok(false),
            receipts_w35_step::Acknowledgement::Submission => self.submission_acknowledges_only(),
        }
    }

    fn submission_acknowledges_only(&self) -> Result<bool> {
        Ok(match (self.decoded_request()?.submission().and_then(|submission| submission.sole()), &self.receipt.adapter) {
            (Some(submit), Some(evidence)) => evidence.acknowledges_only(submit),
            _ => false,
        })
    }
}

fn attach_unit(entries: &mut BTreeSet<Vec<u8>>, unit: &[u8]) {
    if receipts_w35_step::needs_unit(entries.contains(unit)) { entries.insert(unit.to_vec()); }
}

/// Validate the whole attachment before inserting anything.
/// A malformed list names no units, including a binary prefix before its first bad cell.
fn attach_put_units(entries: &mut BTreeSet<Vec<u8>>, cell: Option<&Value>) {
    let Some(Value::List(list)) = cell else { return };
    let view = list.view();
    let invalid = (0..list.len()).find(|&i| view.binary(i).is_none());
    let count = receipts_w35_step::attachable_units(list.len(), invalid);
    for unit in (0..count).filter_map(|i| view.binary(i)) { attach_unit(entries, unit); }
}

/// Adds the units of every row that `effects` write or delete.
fn extend_with_written_units(entries: &mut BTreeSet<Vec<u8>>, effects: &[Effect]) {
    for effect in effects {
        match effect {
            Effect::Put { table, cells, .. } if receipts_w35_step::attaches_put(rtdb_fold_core::temporal::time_map::is_receipts_table(table)) =>
                attach_put_units(entries, cells.get(rtdb_schema::model::UNITS)),
            Effect::Delete { units, .. } | Effect::DeletePlaced { units, .. } => {
                for unit in units { attach_unit(entries, unit); }
            }
            _ => {}
        }
    }
}

#[test]
fn receipt_dependencies_share_repeated_units_and_ignore_malformed_attachments() {
    use rtdb_storage_encoding::list_value::ListValue;

    let table = TableRef::new("app", "jobs");
    let put = |table, units| Effect::Put {
        table, valid: Interval::ALL, cells: StructFields::from([(rtdb_schema::model::UNITS.into(), units)]),
    };
    let unit = b"tenant".to_vec();
    let retained = unit.as_ptr();
    let mut entries = BTreeSet::from([unit]);
    let listed = [b"tenant".as_slice(), b"left", b"right", b"tenant"];
    let ends = || BTreeSet::from([b"tenant".to_vec(), b"end".to_vec()]);
    extend_with_written_units(&mut entries, &[
        put(table.clone(), Value::List(ListValue::from_binary_slices(listed.into_iter()))),
        put(table.clone(), Value::list(vec![Value::Binary(b"left".to_vec()), Value::Binary(b"extra".to_vec())])),
        put(table.clone(), Value::list(vec![Value::Binary(b"bad".to_vec()), Value::Null])),
        put(rtdb_fold_core::temporal::time_map::receipts_table(), Value::list(vec![Value::Binary(b"receipt".to_vec())])),
        Effect::Delete { table: table.clone(), id: EntityId::Integer(1), valid: Interval::ALL, units: ends() },
        Effect::DeletePlaced { table, id: EntityId::Integer(2), iid: Default::default(), valid: Interval::ALL, units: ends() },
    ]);
    assert_eq!(entries.get(b"tenant".as_slice()).unwrap().as_ptr(), retained);
    let expected = [b"tenant".as_slice(), b"left", b"right", b"extra", b"end"];
    assert_eq!(entries, expected.into_iter().map(<[u8]>::to_vec).collect::<BTreeSet<_>>());
}

/// A read-only query's answer, or the keys to prefetch before asking again.
pub type Lookup<T> = query::Lookup<T, ReadKey>;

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
            Lookup::NeedReads(more) => reads = prefetch(head, buffers, &more, reads, admission).await?,
        }
    }
}

fn lookup<T>(set: &rtdb_fold_persisted::persisted::ReadSet, head: &HeadState, read: impl FnOnce(&Reads<'_>) -> Result<T>) -> Result<Lookup<T>> {
    let reads = Reads::new(set, head);
    let result = read(&reads);
    query::answer(result, reads.into_misses())
}

pub(crate) fn lookup_view<T>(
    set: &ReadSet, head: &HeadState, read: impl FnOnce(&super::state::View<'_>) -> Result<T>,
) -> Result<Lookup<T>> {
    lookup(set, head, |reads| read(&super::state::View { head, cut: head.cut(), reads }))
}

/// Carry the very receipt compared by the judge into replay. Only a
/// completed lookup can expose Proceed. Missing reads take precedence in lookup.
pub(super) fn publication_step(row: Option<Retained<StoredReceipt>>, intent: [u8; 32]) -> ReceiptStep<Receipt> {
    retained::publication(row, intent, |stored| (stored.publication_intent, stored.receipt))
}

/// What a retry of a publication is told: nothing yet, the original receipt, or why its key cannot answer.
fn publication_answer(step: ReceiptStep<Receipt>) -> std::result::Result<Option<Receipt>, rtdb_submit::submit::Refusal> {
    use rtdb_submit::submit::Refusal;
    match step {
        ReceiptStep::Proceed => Ok(None),
        ReceiptStep::Replay(original) => Ok(Some(original.into_replay())),
        ReceiptStep::KeyConflict => Err(Refusal::KeyConflict),
        ReceiptStep::KeyExpired => Err(Refusal::KeyExpired),
        ReceiptStep::RetryUnverifiable { position } => Err(Refusal::RetryUnverifiable { position: rtdb_storage_encoding::coord::Version(position) }),
    }
}

fn matching_body(stored: StoredReceipt, fingerprint: [u8; 32], typed: bool) -> Result<StoredReceipt> {
    if !receipts_step::matches_request(stored.compare(fingerprint), typed, stored.receipt.adapter.is_some()) { return Err(conflicting_key()); }
    Ok(stored)
}

fn project_write(lookup: Lookup<Option<RetryVerdict>>) -> Result<Lookup<Option<Receipt>>> {
    use receipts_step::{Comparison, Selection};
    let selected = match lookup {
        Lookup::NeedReads(keys) => Selection::NeedReads(keys),
        Lookup::Found(verdict) => Selection::Found(verdict.map(|v| match v {
            RetryVerdict::Replay(receipt) => Comparison::Replay(receipt),
            RetryVerdict::KeyConflict(_) => Comparison::Conflict,
        })),
    };
    match receipts_step::write_lookup(selected).map_err(|()| conflicting_key())? {
        Selection::Found(answer) => Ok(Lookup::Found(answer)),
        Selection::NeedReads(keys) => Ok(Lookup::NeedReads(keys)),
    }
}

impl TransactState {
    /// A retry still goes through the typed judge, but its decision needs no new family cut.
    pub fn has_adapter_receipt<S>(&self, set: &ReadSet, request: &GuardedWriteOf<S>) -> Result<Lookup<bool>> {
        lookup(set, self.head(), |reads| {
            receipts_step::occupied(find_receipt_at(reads, request.anchor, &request.key, None))
        })
    }

    /// Any recorded outcome under a publication-domain key prevents Stage from changing its manifest.
    pub fn require_open_publication(&self, set: &ReadSet, key: &RetryIdentity) -> Result<Lookup<()>> {
        lookup(set, self.head(), |reads| {
            match find_receipt(reads, key, None)? {
                None => Ok(()),
                Some(Retained::Expired { horizon }) => Err(rtdb_domain::retry_key::expired_key(horizon)),
                Some(_) => Err(conflicting_key()),
            }
        })
    }

    /// Abandon may release held stock behind a recorded refusal, while an applied Publish already consumed the key.
    pub fn require_unconsumed_publication(&self, set: &ReadSet, key: &RetryIdentity) -> Result<Lookup<()>> {
        lookup(set, self.head(), |reads| {
            use receipts_step::Publication;
            // A redacted row hides whether it recorded a refusal, so it never releases held stock.
            let body = receipts_step::selected_body(find_receipt(reads, key, None)?.map(Retained::body))?;
            let consumed = body.and_then(|stored| {
                let used = stored.consumed_publication();
                receipts_step::consumed_body(stored, used)
            });
            let expiry = consumed.map(|stored| {
                let meta = &self.head().meta;
                let retention = super::adapter_resolve::adapter_receipt_retention(self.adapter_receipt_retention(), meta.readable_window());
                matches!(Retained::Body(stored).at_floor(key, retention, meta.witnessed_lower()), Retained::Expired { .. })
            });
            match receipts_step::abandon(expiry) {
                Publication::Release => Ok(()),
                Publication::Expired => Err(rtdb_tx_contract::ledger::expired_publication()),
                Publication::Conflict => Err(conflicting_key()),
            }
        })
    }

    /// Compares the exact terminal request at the durable head, before touching any retired part body.
    pub fn retry_publication(&self, set: &ReadSet, key: &RetryIdentity, intent: [u8; 32]) -> Result<Lookup<Option<Receipt>>> {
        use super::adapter_resolve::answer;
        use rtdb_submit::submit::Evidence;

        lookup(set, self.head(), |reads| {
            let row = find_receipt(reads, key, None)?.map(|row| self.at_retention(row, key));
            Ok(match publication_answer(publication_step(row, intent)) {
                Ok(answer) => answer,
                Err(refusal) => Some(answer(key, self.head().cut(), Evidence::Unrecorded(refusal))),
            })
        })
    }

    /// A retained row at the folded floor, under the retention that its database configures now.
    fn at_retention(&self, row: Retained<StoredReceipt>, key: &RetryIdentity) -> Retained<StoredReceipt> {
        let meta = &self.head().meta;
        let retention = super::adapter_resolve::adapter_receipt_retention(self.adapter_receipt_retention(), meta.readable_window());
        row.at_floor(key, retention, meta.witnessed_lower())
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
    pub fn anchored_receipt_iid(&self, key: &RetryIdentity, namespace: Option<[u8; 32]>, anchor: Place) -> rtdb_storage_encoding::id::Iid {
        let table = rtdb_fold_core::temporal::time_map::receipts_table_ref();
        let id = rtdb_fold_core::temporal::time_map::anchored_receipt_id(anchor, namespace, key.as_bytes());
        self.head().snapshot().lineage_keys().row_iid_at(table, anchor, &id)
    }

    /// Only a complete lookup of the recorded original slot can yield absence.
    pub fn original_receipt(
        &self, set: &ReadSet, key: &RetryIdentity, namespace: [u8; 32], anchor: Place,
    ) -> Result<Lookup<Option<Receipt>>> {
        lookup(set, self.head(), |reads| {
            let row = find_receipt_at(reads, anchor, key, Some(namespace))?;
            let body = receipts_step::selected_body(row.map(Retained::body))?;
            Ok(receipts_step::original_replay(body, |stored| stored.receipt.into_replay()))
        })
    }

    /// `TxStatus`: the receipt under `key` in this history. A key whose timed write is still
    /// pending yields a pending error.
    pub fn tx_status(&self, set: &rtdb_fold_persisted::persisted::ReadSet, key: &RetryIdentity, namespace: Option<[u8; 32]>) -> Result<Lookup<Receipt>> {
        self.anchored_tx_status(set, key, namespace, Place::Home, ReceiptMatch::Key)
    }

    /// Reads an anchored receipt, comparing its exact request where `wanted` names one.
    pub fn anchored_tx_status(
        &self, set: &ReadSet, key: &RetryIdentity, namespace: Option<[u8; 32]>, anchor: Place, wanted: ReceiptMatch,
    ) -> Result<Lookup<Receipt>> {
        lookup(set, self.head(), |reads| {
            let retained = find_receipt_at(reads, anchor, key, namespace)?.ok_or_else(unknown_receipt)?;
            let stored = match wanted {
                ReceiptMatch::Key => retained.body()?,
                ReceiptMatch::WriteFingerprint(fingerprint) => matching_body(retained.body()?, fingerprint, false)?,
                ReceiptMatch::AdapterFingerprint(fingerprint) => matching_body(self.at_retention(retained, key).body()?, fingerprint, true)?,
            };
            Ok(stored.receipt.into_replay())
        })
    }

    /// The durable receipt of a family erase resolution, where the member resolved the erase already.
    pub fn resolution_retry(&self, set: &ReadSet, resolution: &crate::request::FamilyResolution) -> Result<Lookup<Option<Receipt>>> {
        lookup_view(set, self.head(), |view| super::decide::resolve::retry_receipt(view, resolution).map(Slot::taken))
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
            Request::Write(write) => project_write(self.retry_receipt(set, write, namespace)?),
            Request::Resolve(resolution) => self.resolution_retry(set, resolution),
            Request::Publication(_) => Ok(Lookup::Found(None)),
            Request::Router(router) => self.router_retry(set, &router.retry()?),
            Request::RouterCalibration(router) => self.router_retry(set, &router.retry()?),
        }
    }

    fn router_retry(&self, set: &ReadSet, key: &TxKey) -> Result<Lookup<Option<Receipt>>> {
        lookup_view(set, self.head(), |view| super::decide::router::retry_receipt(view, key).map(Slot::taken))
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
        lookup(set, self.head(), |reads| {
            let Some(retained) = find_receipt_at(reads, anchor, &request.key, namespace)? else {
                return Ok(None);
            };
            if request.adapter_submit().is_some() {
                return super::adapter_resolve::retry_adapter(
                    self.head().cut(), &self.head().meta, request, retained, self.adapter_receipt_retention(),
                ).map(|receipt| Some(RetryVerdict::Replay(receipt)));
            }
            let stored = retained.body()?;
            if !stored.compare(request.retry_fingerprint(&request.canonical_request()?)) {
                return Ok(Some(RetryVerdict::KeyConflict(stored.receipt)));
            }
            Ok(Some(RetryVerdict::Replay(stored.receipt.into_replay())))
        })
    }
}

/// An observation of the selected history, never evidence that the keyed write did not apply: a send the log still
/// holds, or a reader behind the writer, answers the same miss. Only a Transact under the same key settles it.
pub(super) fn unknown_receipt() -> Anomaly {
    Anomaly::from_code(
        rtdb_tx_contract::errors::UNKNOWN_TRANSACTION,
        "No transaction outcome is recorded for this key in the selected history yet; this does not show the write did not apply. Retry the write under the same key to settle it",
    )
}

pub(super) fn conflicting_key() -> Anomaly {
    Anomaly::from_code(crate::errors::IDEMPOTENCY_KEY, "The key belongs to a different transaction")
}
