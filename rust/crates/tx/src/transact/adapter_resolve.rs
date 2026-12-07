//! `rtdb.adapter.v1.Submit`, resolved in the ordered transaction pipeline (`dev/doc/ordered-bytes-store.adoc`).
//!
//! An adapter byte table is an ordinary table: each row's entity id is its key bytes under the keyed iid, with its
//! value in a Binary cell `v` or a counter in an I64 cell `n`. A submission resolves against [`ViewPredecessor`], the
//! immutable predecessor the prefetched view gives it, and its writes are lowered to ordinary puts and deletes. Its
//! record carries its submit frame, which a follower checks the record against instead of resolving it again.

use rtdb_fold_persisted::meta::FoldMetaView;
use rtdb_format::{census::COUNTER_FIELD, data::{StoredEvent, StoredOperation}};
use {rtdb_budget::kernel::Cut as KernelCut, rtdb_value::coord::Version};

use super::candidate::Candidate;
use super::decide::Decision;
use rtdb_value::coord::TimedCut as Cut;
use super::db_writer::{Effect, Version as HistoryVersion, point, visible};
use rtdb_fold_persisted::persisted::ReadKey;
use super::state::{View, current_generation};
use super::*;
use crate::adapter::{BatchOutcome, Resolution, SubmitFrame, granted_time, resolve, resolve_at};
use super::pipeline::GrantedTime;
use crate::adapter_request::{self as adapter, ByteRange, Change, ChangeError, Evidence, Head, Predecessor, Refusal, RetainedReceipt, Touch, VALUE_CELL};

pub(super) const ADAPTER_SHAPE: &str = "rtdb.adapter/submit-shape";
pub const ADAPTER_CLOCK_REFUSED: &str = "rtdb.adapter/clock-refused";

/// How long an adapter receipt answers a retry by default, as the lifecycle's retry keys do.
pub const ADAPTER_RECEIPT_RETENTION: std::time::Duration = std::time::Duration::from_secs(24 * 3600);

/// The retention of an adapter receipt configured to `configured` in a database keeping `history_window`: bounded by the
/// window, past which the guards a retry was judged under are no longer readable.
pub fn adapter_receipt_retention(configured: std::time::Duration, history_window: std::time::Duration) -> std::time::Duration {
    configured.min(history_window)
}

/// Whether a receipt, or a retry, stamped `time` has expired once the folded keeper-witnessed lower bound on now
/// passes it by `retention`. The node's clock never decides it, so every replica of the log agrees.
fn receipt_expired(time: Timestamp, retention: std::time::Duration, witnessed_lo: Option<Timestamp>) -> bool {
    let retention = i64::try_from(retention.as_micros()).unwrap_or(i64::MAX);
    witnessed_lo.is_some_and(|lo| lo.0 >= time.0.saturating_add(retention))
}

pub(super) fn adapter_shape() -> Anomaly {
    Anomaly::incorrect(ADAPTER_SHAPE, "An adapter submission is its transaction's only operation, under its principal-scoped key")
}

/// The reads a first resolve round of an adapter submission makes beyond its receipt: each key's history, the range of
/// each unchanged guard and the batch time of its basis, and the counts the written tables constrain.
pub(super) fn read_keys(
    lineage_keys: &rtdb_keys::lineage::LineageKeys, submit: &adapter::Submit, keys: &mut BTreeSet<ReadKey>,
) {
    for key in submit.keys() {
        keys.insert(point(lineage_keys, &key.table, &entity_id(&key.bytes)));
    }
    for guard in submit.guards.iter().chain(conditional_guards(submit)) {
        if let adapter::Guard::Unchanged { table, range, since } = guard {
            let (start, end) = range.bounds();
            keys.insert(ReadKey::Range { table: table.clone(), lo: start.to_vec(), hi: end.unwrap_or_default().to_vec() });
            keys.insert(ReadKey::BatchTime { pos: *since });
        }
    }
}

fn conditional_guards(submit: &adapter::Submit) -> Vec<&adapter::Guard> {
    match submit.alternative.as_ref().map(|alternative| &alternative.condition) {
        Some(adapter::Condition::Assert(guard)) => vec![guard],
        Some(adapter::Condition::AssertAll(group)) => group.guards().iter().collect(),
        _ => Vec::new(),
    }
}

fn entity_id(key: &[u8]) -> EntityId {
    EntityId::Binary(key.to_vec())
}

/// The adapter's view of the decision's head.
fn head(view: &View<'_>) -> Head {
    let position = view.cut.basis.position();
    Head {
        cut: KernelCut { database_id: rtdb_budget::kernel::log_database_id(view.cut.basis.database_id()), through: Version(position) },
        time: (position > 0).then_some(view.cut.system_time),
    }
}

/// The predecessor a submission resolves against, read once from the prefetched view: every key it may read, the
/// changes of every range its unchanged guards name, and its receipt.
struct ViewPredecessor {
    head: Head,
    key: Vec<u8>,
    receipt: Option<RetainedReceipt>,
    values: BTreeMap<adapter::Key, Option<adapter::Value>>,
    changes: BTreeMap<(TableRef, Version), std::result::Result<Vec<Change>, ChangeError>>,
}

impl ViewPredecessor {
    fn read(
        view: &View<'_>, key: Vec<u8>, submit: &adapter::Submit, stored: Option<&StoredReceipt>, retention: std::time::Duration,
    ) -> Result<Self> {
        let head = head(view);
        let retention = adapter_receipt_retention(retention, view.meta().readable_window());
        let expired = |time: Timestamp| receipt_expired(time, retention, view.meta().witnessed_lo());
        let receipt = match stored {
            Some(stored) if expired(stored.receipt.system_time) => Some(RetainedReceipt::Expired),
            Some(stored) => Some(retained(stored, head.cut.database_id)?),
            None if expired(submit.requested) => Some(RetainedReceipt::Expired),
            None => None,
        };
        let mut values = BTreeMap::new();
        let mut changes = BTreeMap::new();
        if receipt.is_some() {
            return Ok(Self { head, key, receipt, values, changes });
        }
        for key in submit.keys() {
            if !values.contains_key(key) {
                values.insert(key.clone(), value(view, key)?);
            }
        }
        let mut ranges: BTreeMap<(TableRef, Version), Vec<&ByteRange>> = BTreeMap::new();
        for guard in submit.guards.iter().chain(conditional_guards(submit)) {
            if let adapter::Guard::Unchanged { table, range, since } = guard {
                ranges.entry((table.clone(), Version(*since))).or_default().push(range);
            }
        }
        for ((table, since), ranges) in ranges {
            let selected = if since > head.cut.through { Err(ChangeError::Unavailable) } else { table_changes(view, &table, since, &ranges)? };
            changes.insert((table, since), selected);
        }
        Ok(Self { head, key, receipt, values, changes })
    }
}

impl Predecessor for ViewPredecessor {
    fn head(&self) -> Head {
        self.head
    }

    fn receipt(&self, principal: &[u8; 32], key: &[u8]) -> std::result::Result<Option<RetainedReceipt>, Refusal> {
        if adapter::receipt_key(principal, key) != self.key {
            return Err(Refusal::EvidenceUnavailable);
        }
        Ok(self.receipt.clone())
    }

    fn changes(&self, table: &TableRef, after: Version) -> std::result::Result<&[Change], ChangeError> {
        match self.changes.get(&(table.clone(), after)) {
            Some(Ok(changes)) => Ok(changes),
            Some(Err(error)) => Err(*error),
            None => Err(ChangeError::Unavailable),
        }
    }

    fn value(&self, key: &adapter::Key) -> std::result::Result<Option<&adapter::Value>, Refusal> {
        self.values.get(key).map(Option::as_ref).ok_or(Refusal::EvidenceUnavailable)
    }
}

/// A stored receipt as the adapter retains it. A receipt whose body was redacted answers only its position.
fn retained(stored: &StoredReceipt, db_log: rtdb_budget::kernel::DatabaseId) -> Result<RetainedReceipt> {
    let receipt = &stored.receipt;
    let position = Version(receipt.basis.position());
    let Some(fingerprint) = stored.fingerprint.digest() else { return Ok(RetainedReceipt::Redacted { position }); };
    let head = Head { cut: KernelCut { database_id: db_log, through: position }, time: Some(receipt.system_time) };
    let recorded = receipt.adapter.as_ref().and_then(|evidence| evidence.recorded(head)).ok_or_else(conflicting_key)?;
    Ok(RetainedReceipt::Comparable { fingerprint, recorded })
}

/// The value of one key at the head: the `v` or `n` cell of its visible version, absent once deleted or erased here
/// or by the lineage's erase ledgers.
fn value(view: &View<'_>, key: &adapter::Key) -> Result<Option<adapter::Value>> {
    let id = entity_id(&key.bytes);
    let erasures = view.head.snapshot.lineage_erasures();
    let history = current_generation(view.meta(), &key.table, view.reads.unmasked_history(&key.table, &id, erasures)?);
    let Some(cells) = visible(&history, view.cut.system_time).and_then(|version: &HistoryVersion| version.cells.as_ref()) else {
        return Ok(None);
    };
    match (cells.get(VALUE_CELL), cells.get(COUNTER_FIELD)) {
        (Some(Value::Binary(bytes)), None) => Ok(Some(adapter::Value::Bytes(bytes.clone().into()))),
        (None, Some(Value::I64(counter))) => Ok(Some(adapter::Value::Counter(*counter))),
        _ => Err(Anomaly::incorrect("rtdb.adapter/not-a-byte-table", format!("The table {} holds a row that is not an adapter row", key.table))),
    }
}

/// The changes after `since` to the keys of `ranges` in `table`, with an erase scope for every erase of the table in
/// the lineage's erase ledgers after `since`, and for every restore that undid batches after it: the ledger names its
/// subjects by iid alone, so the scope is the whole table. A put names its position by its written basis; a delete,
/// an erase or a restore names the head, the latest it can be.
fn table_changes(
    view: &View<'_>, table: &TableRef, since: Version, ranges: &[&ByteRange],
) -> Result<std::result::Result<Vec<Change>, ChangeError>> {
    let head = view.cut;
    let after = match view.exact(Basis::new(head.basis.database_id(), since.0)) {
        Ok(cut) => cut.system_time,
        Err(error) if error.code == db_writer::NEED_READS => return Err(error),
        Err(_) => return Ok(Err(ChangeError::Unavailable)),
    };
    let window = i64::try_from(view.meta().readable_window().as_micros()).unwrap_or(i64::MAX);
    if since.0 > 0 && after.0 < head.system_time.0.saturating_sub(window) {
        return Ok(Err(ChangeError::Retired { floor: Version(head.basis.position()) }));
    }
    let latest = Version(head.basis.position());
    let mut changes = Vec::new();
    let mut seen = BTreeSet::new();
    for range in ranges {
        let (start, end) = range.bounds();
        for (key, events) in rtdb_fold_persisted::meta::store_rows::StoreReads::range(view.reads, table, start, end.unwrap_or_default())? {
            if !seen.insert(key.clone()) { continue; }
            for event in events.iter().filter(|event| event.system_from > after) {
                changes.push(event_change(key, event, latest));
            }
        }
    }
    let erased = view.head.snapshot.lineage_erasures().table(table)
        .is_some_and(|erased| erased.iter().any(|(_, t_e)| t_e > after));
    let restored = view.meta().restores().iter().any(|restore| restore.at > since.0);
    if erased || restored {
        changes.push(Change { at: latest, touch: Touch::Erase(ByteRange::all()) });
    }
    Ok(Ok(changes))
}

fn event_change(key: &[u8], event: &StoredEvent, latest: Version) -> Change {
    match &event.operation {
        StoredOperation::Erase => Change {
            at: latest,
            touch: Touch::Erase(ByteRange::new(key.to_vec(), Some([key, &[0u8][..]].concat())).unwrap_or_else(ByteRange::all)),
        },
        StoredOperation::Put(cells) => Change {
            at: written_position(cells).unwrap_or(latest),
            touch: Touch::Key(key.to_vec()),
        },
        StoredOperation::Delete | StoredOperation::Redacted => Change { at: latest, touch: Touch::Key(key.to_vec()) },
    }
}

fn written_position(cells: &StructFields<Value>) -> Option<Version> {
    match cells.get(WRITTEN_BASIS_COLUMN)? {
        Value::Binary(bytes) => Basis::from_bytes(bytes).ok().map(|basis| Version(basis.position())),
        _ => None,
    }
}

/// An answer that records nothing: a replay, a validation or an unrecorded refusal, at the decision's head.
fn answer(request: &Transact, cut: Cut, evidence: Evidence) -> Receipt {
    Receipt {
        key: request.key.clone(), basis: cut.basis, system_time: cut.system_time, outcome: Outcome::Then, replayed: false,
        erasure: None, decision_clock: None, store_reading: None, adapter: Some(evidence),
    }
}

pub(super) struct AdapterResolve<'a> {
    pub(super) request: &'a Transact,
    pub(super) principal: &'a [u8; 32],
    pub(super) submit: &'a adapter::Submit,
    pub(super) stored: Option<&'a StoredReceipt>,
    pub(super) position: u64,
    /// The time the grant of `position` assigned the submission's explicit time, and the observed time it falls back to
    /// where it refused it (SHARD-v1 §5); `None` where no grant assigned one, and the adapter's rule assigns it here.
    pub(super) time: Option<GrantedTime>,
    pub(super) fallback: Option<GrantedTime>,
    pub(super) commit_ts: Option<Timestamp>,
    pub(super) now: Timestamp,
    pub(super) canonical_request: CanonicalRequest,
    pub(super) receipt_retention: std::time::Duration,
}

/// One adapter submission, decided at `view`. A submission that resolves to writes records them, and its submit frame,
/// at `position`, at the time its grant assigned; everything else answers at the head.
pub(super) fn resolve_adapter(view: &View<'_>, input: AdapterResolve<'_>) -> Result<Decision> {
    let AdapterResolve { request, principal, submit, stored, position, time, fallback, commit_ts, now, canonical_request, receipt_retention } = input;
    if request.key != adapter::receipt_key(principal, &submit.retry_key) || !request.require.is_empty()
        || request.window != Window::default() || !request.guards.is_empty() || !request.otherwise.is_empty()
        || !request.requires.is_empty() || request.custody_request_digest.is_some()
    {
        return Err(adapter_shape());
    }
    view.settlement.require_ready()?;
    let predecessor = ViewPredecessor::read(view, request.key.clone(), submit, stored, receipt_retention)?;
    let resolved = match time {
        Some(time) => resolve_at(&predecessor, *principal, submit, now, |_| granted_time(time, fallback)),
        None => resolve(&predecessor, *principal, submit, now, crate::system_time::DEFAULT_SYSTEM_TIME_LEAD_MICROS),
    };
    let resolution = match resolved {
        Ok(resolution) => resolution,
        Err(refusal) => return Ok(Decision::Answer(answer(request, view.cut, Evidence::Unrecorded(refusal)))),
    };
    let batch = match resolution {
        Resolution::Replay(_) => {
            let stored = stored.ok_or_else(|| Anomaly::fault("rtdb.adapter/replay", "A replayed submission has no stored receipt"))?;
            return Ok(Decision::Answer(replay(&stored.receipt)));
        }
        Resolution::Validated { head, branch, requested } => {
            return Ok(Decision::Answer(answer(request, view.cut, Evidence::Validated { head, branch, requested })));
        }
        Resolution::Append(batch) => batch,
    };
    let batch = batch.at_log_position(Version(position)).ok_or_else(||
        Anomaly::fault("rtdb/transaction-order", "The adapter batch must follow the applied prefix"))?;
    let frame = batch.encode_frame()?;
    let evidence = SubmitFrame::decode(&frame)?.evidence(adapter::batch_digest(&frame));
    let cut = Cut { basis: Basis::new(view.cut.basis.database_id(), position), system_time: batch.time() };
    let (outcome, effects) = match batch.outcome() {
        BatchOutcome::Writes { writes, .. } => {
            let mut then = Candidate::new(view, cut, None)?;
            then.execute(&lower(writes), &request.key)?;
            then.check_constraints()?;
            (Outcome::Then, then.into_effects())
        }
        BatchOutcome::Refused(_) => (Outcome::Refused { error: clock_refused() }, Vec::new()),
    };
    let receipt = Receipt {
        key: request.key.clone(), basis: cut.basis, system_time: cut.system_time, outcome, replayed: false,
        erasure: None, decision_clock: None, store_reading: None, adapter: Some(evidence),
    };
    let commit_ts = commit_ts.unwrap_or_else(|| cut.system_time.max(view.meta().census_fold().moment_time()));
    Ok(Decision::Append {
        position,
        tx: ResolvedTransact {
            fingerprint: *batch.fingerprint(), receipt, effects, before: None, receipt_namespace: None, admitted_at: now, commit_ts,
            workload: None, workload_digest: None, request: Some(canonical_request), timed_store: None,
            adapter_frame: Some(frame), receipt_elsewhere: false,
        },
        cut,
    })
}

fn clock_refused() -> Anomaly {
    Anomaly::new(AnomalyCategory::Conflict, ADAPTER_CLOCK_REFUSED, "The submission's requested time cannot be assigned")
}

/// The batch's writes as table operations, the last write of each key winning.
pub(super) fn lower(writes: &[adapter::Write]) -> Vec<Op> {
    let mut last = BTreeMap::new();
    for (index, write) in writes.iter().enumerate() {
        last.insert(&write.key, index);
    }
    writes.iter().enumerate().filter(|(index, write)| last.get(&write.key) == Some(index)).map(|(_, write)| {
        let table = write.key.table.clone();
        let id = entity_id(&write.key.bytes);
        let cell = match &write.value {
            Some(adapter::Value::Bytes(bytes)) => (VALUE_CELL, Value::Binary(bytes.to_vec())),
            Some(adapter::Value::Counter(counter)) => (COUNTER_FIELD, Value::I64(*counter)),
            None => return Op::Delete { table, ids: vec![id], valid: None },
        };
        let row = Row {
            id, valid: None,
            cells: StructFields::from_iter([(cell.0.to_owned(), Cell::Value(cell.1))]),
            custody_group: None, protected_columns: Vec::new(), custody_payload: None,
        };
        Op::Put { table, rows: vec![row], if_absent: false }
    }).collect()
}

/// The checks a follower makes of an adapter record against the submit frame it carries, with no prior rows: the
/// frame decodes and binds the request, the receipt is the frame's, and the record writes exactly the frame's keys.
/// A record without a frame carries no adapter receipt.
pub(super) fn check_record(tx: &ResolvedTransact, head: Cut) -> Result<()> {
    let Some(frame_bytes) = &tx.adapter_frame else {
        return if tx.receipt.adapter.is_some() { Err(invalid_record()) } else { Ok(()) };
    };
    let request = tx.request.as_ref().ok_or_else(invalid_record)?.decode().map_err(|_| invalid_record())?;
    let (principal, submit) = request.adapter_submit().ok_or_else(invalid_record)?;
    let frame = SubmitFrame::decode(frame_bytes)?;
    let receipt = &tx.receipt;
    let applied = frame.head();
    let db_log = rtdb_budget::kernel::log_database_id(head.basis.database_id());
    let predecessor = receipt.basis.position().checked_sub(1).ok_or_else(invalid_record)?;
    if predecessor < head.basis.position() || request.key != adapter::receipt_key(principal, &submit.retry_key) || receipt.key != request.key
        || frame.principal() != principal || frame.retry_key() != submit.retry_key.as_slice()
        || frame.fingerprint() != &tx.fingerprint
        || frame.predecessor().cut != (KernelCut { database_id: db_log, through: Version(predecessor) })
        || frame.predecessor().time != (head.basis.position() > 0).then_some(head.system_time)
        || applied.cut.through.0 != receipt.basis.position() || applied.time != Some(receipt.system_time)
        || receipt.adapter != Some(frame.evidence(adapter::batch_digest(frame_bytes)))
        || tx.before.is_some() || tx.receipt_namespace.is_some() || tx.workload.is_some() || tx.timed_store.is_some()
        || receipt.erasure.is_some() || receipt.decision_clock.is_some() || receipt.store_reading.is_some()
    {
        return Err(invalid_record());
    }
    match frame.outcome() {
        BatchOutcome::Writes { branch, writes, saturating_adds, row_deadlines } => {
            let ops = match branch {
                adapter::Branch::Primary => submit.ops.as_slice(),
                adapter::Branch::Alternative => &submit.alternative.as_ref().ok_or_else(invalid_record)?.on_false,
            };
            let mut adds = saturating_adds.iter();
            let mut deadlines = row_deadlines.iter();
            for (ordinal, op) in ops.iter().enumerate() {
                if let adapter::Op::SaturatingAdd(spec) = op {
                    let add = adds.next().ok_or_else(invalid_record)?;
                    if add.mutation_ordinal as usize != ordinal
                        || !(spec.requested_delta.min(0)..=spec.requested_delta.max(0)).contains(&add.effective_delta)
                        || add.crossed && spec.crossing.is_none()
                    {
                        return Err(invalid_record());
                    }
                }
                if let adapter::Op::RowDeadline(edit) = op {
                    let expected = crate::adapter::row_deadline_receipt(edit, ordinal, frame.fingerprint(), receipt.system_time, applied.cut.through)
                        .map_err(|_| invalid_record())?;
                    if deadlines.next() != Some(&expected) { return Err(invalid_record()); }
                }
            }
            if adds.next().is_some() || deadlines.next().is_some() {
                return Err(invalid_record());
            }
            let written = lower(writes).iter().flat_map(|op| match op {
                Op::Put { table, rows, .. } => rows.iter().map(|row| (table.clone(), row.id.clone(), true)).collect::<Vec<_>>(),
                Op::Delete { table, ids, .. } => ids.iter().map(|id| (table.clone(), id.clone(), false)).collect(),
                _ => Vec::new(),
            }).collect::<BTreeSet<_>>();
            let effected = tx.effects.iter().filter(|effect| !effect.is_tally()).map(|effect| match effect {
                Effect::Put { table, cells, .. } => match cells.get("_id") {
                    Some(Value::Binary(key)) => Ok((table.clone(), entity_id(key), true)),
                    _ => Err(invalid_record()),
                },
                Effect::Delete { table, id, .. } => Ok((table.clone(), id.clone(), false)),
                _ => Err(invalid_record()),
            }).collect::<Result<BTreeSet<_>>>()?;
            if receipt.outcome != Outcome::Then || written != effected {
                return Err(invalid_record());
            }
        }
        BatchOutcome::Refused(_) => {
            if !matches!(&receipt.outcome, Outcome::Refused { error } if error.code == ADAPTER_CLOCK_REFUSED) || !tx.effects.is_empty() {
                return Err(invalid_record());
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;

    use super::*;

    const DATABASE: [u8; 16] = [7; 16];
    const PRINCIPAL: [u8; 32] = [3; 32];

    struct Genesis;

    impl Predecessor for Genesis {
        fn head(&self) -> Head {
            Head { cut: KernelCut { database_id: rtdb_budget::kernel::log_database_id(DATABASE), through: Version(0) }, time: None }
        }
        fn receipt(&self, _: &[u8; 32], _: &[u8]) -> std::result::Result<Option<RetainedReceipt>, Refusal> { Ok(None) }
        fn changes(&self, _: &TableRef, _: Version) -> std::result::Result<&[Change], ChangeError> { Ok(&[]) }
        fn value(&self, _: &adapter::Key) -> std::result::Result<Option<&adapter::Value>, Refusal> { Ok(None) }
    }

    fn table() -> TableRef { TableRef::new("public", "bytes") }

    fn key(bytes: &'static [u8]) -> adapter::Key { adapter::Key { table: table(), bytes: Bytes::from_static(bytes) } }

    fn submit() -> adapter::Submit {
        adapter::Submit {
            database_id: rtdb_budget::kernel::log_database_id(DATABASE).0,
            retry_key: vec![1; 16],
            requested: Timestamp(100),
            guards: Vec::new(),
            ops: vec![adapter::Op::Put { key: key(b"k"), value: Bytes::from_static(b"value") }],
            alternative: None,
            anchor: None,
        }
    }

    fn put_effect(id: &[u8]) -> Effect {
        Effect::Put {
            table: table(), valid: Interval::new(Timestamp(100), Timestamp::MAX).unwrap(),
            cells: StructFields::from([("_id".into(), Value::Binary(id.to_vec())), (VALUE_CELL.into(), Value::Binary(b"value".to_vec()))]),
        }
    }

    /// The record `resolve_adapter` writes for `submit()` at genesis, with its row effect given rather than staged.
    fn record() -> ResolvedTransact {
        let request = Transact::adapter(PRINCIPAL, submit());
        let Ok(Resolution::Append(batch)) = resolve(&Genesis, PRINCIPAL, &submit(), Timestamp(120), 0) else {
            panic!("a fresh put appends");
        };
        let frame = batch.encode_frame().unwrap();
        let evidence = SubmitFrame::decode(&frame).unwrap().evidence(adapter::batch_digest(&frame));
        ResolvedTransact {
            fingerprint: *batch.fingerprint(),
            receipt: Receipt {
                key: request.key.clone(), basis: Basis::new(DATABASE, 1), system_time: batch.time(), outcome: Outcome::Then,
                replayed: false, erasure: None, decision_clock: None, store_reading: None, adapter: Some(evidence),
            },
            effects: vec![put_effect(b"k")], before: None, receipt_namespace: None, admitted_at: Timestamp(120), commit_ts: batch.time(),
            workload: None, workload_digest: None, request: Some(request.canonical_request().unwrap()), timed_store: None,
            adapter_frame: Some(frame), receipt_elsewhere: false,
        }
    }

    fn genesis() -> Cut { Cut { basis: Basis::new(DATABASE, 0), system_time: Timestamp::MIN } }

    #[test]
    fn an_adapter_request_survives_its_canonical_encoding() {
        let request = Transact::adapter(PRINCIPAL, submit());
        let decoded = request.canonical_request().unwrap().decode().unwrap();
        assert_eq!(decoded.adapter_submit(), Some((&PRINCIPAL, &submit())));
        assert_eq!(decoded.key, adapter::receipt_key(&PRINCIPAL, &[1; 16]));
    }

    #[test]
    fn an_anchored_adapter_request_is_refused_and_an_unanchored_one_keeps_its_canonical_bytes() {
        let home = Transact::adapter(PRINCIPAL, submit());
        let bytes = home.canonical_request().unwrap();
        let anchor = crate::transaction_api::request::Anchor {
            group: "accounts".into(), locality: rtdb_value::id::EntityId::Binary(b"acme".to_vec()),
        };
        let anchored = Transact::adapter(PRINCIPAL, adapter::Submit { anchor: Some(anchor), ..submit() });
        assert!(anchored.adapter_anchored() && !home.adapter_anchored());
        assert_eq!(anchored.canonical_request().unwrap_err().code, ANCHOR_UNSUPPORTED);
        assert_eq!(anchored.logical_sha256().unwrap_err().code, ANCHOR_UNSUPPORTED);
        assert_eq!(Transact::adapter(PRINCIPAL, submit()).canonical_request().unwrap().as_bytes(), bytes.as_bytes());
    }

    #[test]
    fn the_receipt_key_is_scoped_to_the_principal() {
        assert_ne!(adapter::receipt_key(&[1; 32], &[1; 16]), adapter::receipt_key(&[2; 32], &[1; 16]));
    }

    #[test]
    fn a_batch_lowers_to_puts_of_v_and_n_and_deletes_with_the_last_write_of_a_key_winning() {
        let write = |bytes: &'static [u8], value| adapter::Write { key: key(bytes), value };
        let ops = lower(&[
            write(b"a", Some(adapter::Value::Bytes(Bytes::from_static(b"first")))),
            write(b"b", Some(adapter::Value::Counter(4))),
            write(b"a", None),
        ]);
        let [Op::Put { rows, .. }, Op::Delete { ids, .. }] = ops.as_slice() else { panic!("one put and one delete: {ops:?}") };
        assert_eq!(rows[0].id, EntityId::Binary(b"b".to_vec()));
        assert!(matches!(rows[0].cells.get(COUNTER_FIELD), Some(Cell::Value(Value::I64(4)))));
        assert_eq!(ids, &[EntityId::Binary(b"a".to_vec())]);
    }

    #[test]
    fn an_adapter_record_carries_its_frame_through_the_log_and_is_bound_to_it() {
        let encoded = TransactionRecord::Tx(record()).encode().unwrap();
        let TransactionRecord::Tx(decoded) = TransactionRecord::decode(&encoded).unwrap() else { panic!("a transaction record") };
        assert_eq!(decoded.adapter_frame, record().adapter_frame);
        assert_eq!(decoded.admitted_at, Timestamp(120));
        assert_eq!(decoded.receipt.system_time, Timestamp(100));
        assert_eq!(decoded.receipt.adapter, record().receipt.adapter, "replay restores the receipt from the frame");
        check_record(&decoded, genesis()).unwrap();

        let refused = |change: fn(&mut ResolvedTransact)| {
            let mut tx = record();
            change(&mut tx);
            check_record(&tx, genesis()).unwrap_err().code
        };
        let invalid = invalid_record().code;
        assert_eq!(refused(|tx| tx.effects = vec![put_effect(b"other")]), invalid, "a write the frame does not make");
        assert_eq!(refused(|tx| tx.effects.clear()), invalid, "a frame write the record does not make");
        assert_eq!(refused(|tx| tx.fingerprint = [0; 32]), invalid, "another submission's fingerprint");
        assert_eq!(refused(|tx| tx.receipt.system_time = Timestamp(101)), invalid, "a time the frame did not assign");
        assert_eq!(refused(|tx| tx.receipt.adapter = None), invalid, "a receipt without the frame's evidence");
        assert_eq!(refused(|tx| tx.adapter_frame = None), invalid, "adapter evidence without a frame");
        let other_log = check_record(&record(), Cut { basis: Basis::new([8; 16], 0), system_time: Timestamp::MIN });
        assert_eq!(other_log.unwrap_err().code, invalid, "a frame bound to another database's log");
    }

    #[test]
    fn saturating_add_cutover_refuses_the_previous_adapter_record_version() {
        let mut encoded = TransactionRecord::Tx(record()).encode().unwrap().to_vec();
        encoded[0] = 16;
        assert_eq!(TransactionRecord::decode(&encoded).unwrap_err().code, "rtdb/transaction-version");
    }

    #[test]
    fn a_receipt_expires_once_the_witnessed_lower_bound_passes_its_retention() {
        let day = std::time::Duration::from_secs(24 * 3600);
        assert_eq!(adapter_receipt_retention(day, day * 7), day);
        assert_eq!(adapter_receipt_retention(day, day / 2), day / 2, "bounded by the history window");
        assert_eq!(adapter_receipt_retention(day * 2, day * 7), day * 2, "a configured retention");
        let stamped = Timestamp(1_000);
        let micros = 3_600_000_000;
        let hour = std::time::Duration::from_secs(3600);
        assert!(!receipt_expired(stamped, hour, None), "with no witnessed bound nothing expires");
        assert!(!receipt_expired(stamped, hour, Some(Timestamp(1_000 + micros - 1))));
        assert!(receipt_expired(stamped, hour, Some(Timestamp(1_000 + micros))));
    }

}
