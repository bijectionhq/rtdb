//! `rtdb.data.v1.Submit` over typed tables, resolved in the ordered transaction pipeline (`dev/doc/typed-tables.adoc`).
//!
//! A typed table is an ordinary table: each row's entity id is its `_id` bytes under the keyed iid, stored as
//! [`cells`] describes, with its definition a row of the registry [`cells::definitions`].
//! A submission resolves against [`ViewPredecessor`], the immutable predecessor the prefetched view gives it, and its
//! typed writes are lowered to ordinary declarations, puts, deletes and erases.
//! Its record carries its submit frame, which a follower checks the record against instead of resolving it again.

use rtdb_format::event::{StoredEvent, StoredOperation};
use {rtdb_budget::kernel::Cut as KernelCut, rtdb_value::coord::Version};

use super::candidate::Candidate;
use super::decide::Decision;
use rtdb_value::coord::TimedCut as Cut;
use super::db_writer::{Effect, point, whole_table};
use rtdb_fold_persisted::persisted::ReadKey;
use super::state::View;
use super::*;
use crate::adapter::{BatchOutcome, Resolution, SubmitFrame, SubmitJudge};
use super::frame::GrantedTime;
use crate::adapter_request::{self as adapter, ChangeError, Evidence, Head, Predecessor, Refusal, RetainedReceipt, TableChanges, UnitVersion, VersionAt};
use crate::typed::{cells, filter::Predicate, model::{self as typed, TableDef, TableName}};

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

/// The reads a first resolve round of a typed submission makes beyond its receipt: the definition registry, each row
/// it writes or adds to, the whole table of each guard that pins no `_id` and the batch time of each guard's basis.
/// What these reads reveal (the tables an erase reaches) the next round reads.
pub(super) fn read_keys(
    lineage_keys: &rtdb_keys::lineage::LineageKeys, submit: &adapter::Submit, keys: &mut BTreeSet<ReadKey>,
) {
    keys.insert(whole_table(&cells::definitions()));
    for (table, id) in submit.rows() {
        keys.insert(point(lineage_keys, &table.table_ref(), &entity_id(&id)));
    }
    for guard in submit.all_guards() {
        let predicate = guard.predicate();
        match predicate.pinned_ids() {
            Some(ids) => keys.extend(ids.iter().map(|id| point(lineage_keys, &predicate.table.table_ref(), &entity_id(id)))),
            None => { keys.insert(whole_table(&predicate.table.table_ref())); }
        }
        if let adapter::Guard::Unchanged { predicate, since } = guard {
            keys.insert(whole_table(&predicate.table.table_ref()));
            keys.insert(ReadKey::BatchTime { pos: *since });
        }
    }
}

fn entity_id(id: &[u8]) -> EntityId {
    EntityId::Binary(id.to_vec())
}

/// The adapter's view of the decision's head.
fn head(view: &View<'_>) -> Head {
    let position = view.cut.basis.position();
    Head {
        cut: KernelCut { database_id: rtdb_budget::kernel::log_database_id(view.cut.basis.database_id()), through: Version(position) },
        time: (position > 0).then_some(view.cut.system_time),
    }
}

/// The predecessor a submission resolves against, read once from the prefetched view: the definitions, the visible
/// versions of every row it names, the visible rows of every table a guard scans, the changes each unchanged guard
/// names, the versions its erases reach, and its receipt.
struct ViewPredecessor {
    head: Head,
    key: Vec<u8>,
    receipt: Option<RetainedReceipt>,
    definitions: BTreeMap<TableName, TableDef>,
    rows: BTreeMap<(TableName, Vec<u8>), Vec<typed::Row>>,
    tables: BTreeMap<TableName, Vec<typed::Row>>,
    changes: BTreeMap<(TableName, Version), std::result::Result<TableChanges, ChangeError>>,
    unit_versions: Vec<UnitVersion>,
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
            None => None,
        };
        let mut predecessor = Self {
            head, key, receipt, definitions: BTreeMap::new(), rows: BTreeMap::new(), tables: BTreeMap::new(),
            changes: BTreeMap::new(), unit_versions: Vec::new(),
        };
        if predecessor.receipt.is_some() {
            return Ok(predecessor);
        }
        predecessor.definitions = definitions(view)?;
        let mut ids: BTreeSet<(TableName, Vec<u8>)> = submit.rows();
        for guard in submit.all_guards() {
            let predicate = guard.predicate();
            let Some(def) = predecessor.definitions.get(&predicate.table) else { continue };
            match predicate.pinned_ids() {
                Some(pinned) => ids.extend(pinned.into_iter().map(|id| (predicate.table.clone(), id))),
                None => if !predecessor.tables.contains_key(&predicate.table) {
                    let rows = table_rows(view, def)?.into_iter().flat_map(|(_, rows)| rows).collect();
                    predecessor.tables.insert(predicate.table.clone(), rows);
                },
            }
            if let adapter::Guard::Unchanged { predicate, since } = guard {
                let since = Version(*since);
                if !predecessor.changes.contains_key(&(predicate.table.clone(), since)) {
                    let changes = if since > head.cut.through { Err(ChangeError::Unavailable) } else { table_changes(view, def, since)? };
                    predecessor.changes.insert((predicate.table.clone(), since), changes);
                }
            }
        }
        for (table, id) in ids {
            let Some(def) = predecessor.definitions.get(&table) else { continue };
            let rows = entity_rows(view, def, &id)?;
            predecessor.rows.insert((table, id), rows);
        }
        if submit.erases() {
            predecessor.unit_versions = unit_versions(view, &predecessor.definitions, &submit.erased_units())?;
            for version in &predecessor.unit_versions {
                let key = (version.table.clone(), version.row.id.clone());
                if !predecessor.rows.contains_key(&key) {
                    let def = &predecessor.definitions[&version.table];
                    let rows = entity_rows(view, def, &version.row.id)?;
                    predecessor.rows.insert(key, rows);
                }
            }
        }
        Ok(predecessor)
    }

    fn now(&self) -> i64 { self.head.time.map_or(i64::MIN, |time| time.0) }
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

    fn definition(&self, table: &TableName) -> std::result::Result<Option<&TableDef>, Refusal> {
        Ok(self.definitions.get(table))
    }

    fn row(&self, table: &TableName, id: &[u8]) -> std::result::Result<Option<&typed::Row>, Refusal> {
        let now = self.now();
        Ok(self.versions(table, id)?.iter().find(|row| row.valid.contains(now)))
    }

    fn versions(&self, table: &TableName, id: &[u8]) -> std::result::Result<&[typed::Row], Refusal> {
        if !self.definitions.contains_key(table) { return Ok(&[]); }
        self.rows.get(&(table.clone(), id.to_vec())).map(Vec::as_slice).ok_or(Refusal::EvidenceUnavailable)
    }

    fn visible(&self, table: &TableName, predicate: &Predicate) -> std::result::Result<Vec<&typed::Row>, Refusal> {
        match predicate.pinned_ids() {
            Some(ids) => {
                let mut rows = Vec::new();
                for id in ids { rows.extend(self.versions(table, &id)?); }
                Ok(rows)
            }
            None => self.tables.get(table).map(|rows| rows.iter().collect()).ok_or(Refusal::EvidenceUnavailable),
        }
    }

    fn changes(&self, table: &TableName, after: Version) -> std::result::Result<&TableChanges, ChangeError> {
        match self.changes.get(&(table.clone(), after)) {
            Some(Ok(changes)) => Ok(changes),
            Some(Err(error)) => Err(*error),
            None => Err(ChangeError::Unavailable),
        }
    }

    fn unit_versions(&self) -> std::result::Result<&[UnitVersion], Refusal> {
        Ok(&self.unit_versions)
    }
}

/// A stored receipt as the adapter retains it. A receipt whose body was redacted answers only its position.
fn retained(stored: &StoredReceipt, db_log: rtdb_budget::kernel::DatabaseId) -> Result<RetainedReceipt> {
    let receipt = &stored.receipt;
    let position = Version(receipt.basis.position());
    let Some(fingerprint) = stored.fingerprint.digest() else { return Ok(RetainedReceipt::Redacted { position }); };
    let head = Head { cut: KernelCut { database_id: db_log, through: position }, time: Some(receipt.system_time) };
    let recorded = receipt.adapter.as_ref().and_then(|evidence| evidence.recorded(head)).ok_or_else(|| crate::ledger::conflicting_key_with(receipt))?;
    Ok(RetainedReceipt::Comparable { fingerprint, recorded })
}

/// Every typed table's definition at the head, `sys.held` included.
fn definitions(view: &View<'_>) -> Result<BTreeMap<TableName, TableDef>> {
    let registry = cells::definitions();
    let mut definitions = BTreeMap::from([(typed::held_table().table, typed::held_table())]);
    for (_, events) in view.reads.range(&registry, &[], &[])? {
        let Some(StoredOperation::Put(stored)) = unmasked(view, &registry, events).next().map(|event| &event.operation) else { continue };
        let def = cells::decode_definition(stored)?;
        definitions.insert(def.table.clone(), def);
    }
    Ok(definitions)
}

/// The events of one entity of `table`, newest first, without the versions the lineage's erase ledgers hide or that
/// were written before the table's current generation.
fn unmasked<'e>(view: &'e View<'_>, table: &'e TableRef, events: &'e [StoredEvent]) -> impl Iterator<Item = &'e StoredEvent> + 'e {
    let erasures = view.head.snapshot.lineage_erasures();
    let generation = view.meta().table(table).map_or(0, |definition| definition.generation);
    events.iter().filter(move |event| match &event.operation {
        StoredOperation::Erase => true,
        StoredOperation::Put(stored) if generation > 0
            && written_position(stored).is_none_or(|position| position.0 < generation) => false,
        _ => !erasures.hides(table, event.iid, event.system_from, event.header().ordinal(), event.valid_time),
    })
}

/// The parts of `[lo, hi)` that `covered`, sorted and disjoint, leaves uncovered.
fn uncovered(covered: &[(i64, i64)], lo: i64, hi: i64) -> Vec<(i64, i64)> {
    let mut parts = Vec::new();
    let mut from = lo;
    for &(start, end) in covered {
        if end <= from { continue; }
        if start >= hi { break; }
        if start > from { parts.push((from, start)); }
        from = from.max(end);
        if from >= hi { break; }
    }
    if from < hi { parts.push((from, hi)); }
    parts
}

fn cover(covered: &mut Vec<(i64, i64)>, lo: i64, hi: i64) {
    covered.push((lo, hi));
    covered.sort_unstable();
    let mut merged: Vec<(i64, i64)> = Vec::with_capacity(covered.len());
    for &(start, end) in covered.iter() {
        match merged.last_mut() {
            Some(last) if start <= last.1 => last.1 = last.1.max(end),
            _ => merged.push((start, end)),
        }
    }
    *covered = merged;
}

/// The versions of one row visible at the head of system time, newest first: each version's valid interval less what
/// newer versions cover, a delete covering without showing, and nothing before the newest erase.
fn visible_rows<'e>(def: &TableDef, id: &[u8], events: impl Iterator<Item = &'e StoredEvent>) -> Result<Vec<typed::Row>> {
    let mut covered = Vec::new();
    let mut rows = Vec::new();
    for event in events {
        let stored = match &event.operation {
            StoredOperation::Put(stored) => Some(stored),
            StoredOperation::Delete | StoredOperation::Redacted => None,
            StoredOperation::Erase => break,
        };
        let (lo, hi) = (event.valid_time.lower().0, event.valid_time.upper().0);
        if let Some(stored) = stored {
            for (from, to) in uncovered(&covered, lo, hi) {
                rows.push(cells::row(def, id, rtdb_value::time::Interval::from_micros(from, to)?, stored)?);
            }
        }
        cover(&mut covered, lo, hi);
    }
    Ok(rows)
}

fn entity_rows(view: &View<'_>, def: &TableDef, id: &[u8]) -> Result<Vec<typed::Row>> {
    let table = def.table.table_ref();
    let iid = view.reads.entity_iid(&table, &entity_id(id))?;
    visible_rows(def, id, unmasked(view, &table, view.reads.point(&table, iid)?))
}

/// Every row of a table with its visible versions.
fn table_rows(view: &View<'_>, def: &TableDef) -> Result<Vec<(Vec<u8>, Vec<typed::Row>)>> {
    let table = def.table.table_ref();
    let mut rows = Vec::new();
    for (id, events) in view.reads.range(&table, &[], &[])? {
        let visible = visible_rows(def, id, unmasked(view, &table, events))?;
        if !visible.is_empty() { rows.push((id.clone(), visible)); }
    }
    Ok(rows)
}

/// The changes to `table` after `since`: for every row written, deleted or erased after it, the image of each version
/// written since, at its written position, and each version visible at `since`, at the position of the row's first
/// later change. An erase in the lineage's erase ledgers after `since`, a restore that undid batches after it, and a
/// generation begun after it change the table as a whole.
fn table_changes(view: &View<'_>, def: &TableDef, since: Version) -> Result<std::result::Result<TableChanges, ChangeError>> {
    let head = view.cut;
    let after = match view.exact(Basis::new(head.basis.database_id(), since.0)) {
        Ok(cut) => cut.system_time,
        Err(error) if error.code == db_writer::NEED_READS => return Err(error),
        Err(_) => return Ok(Err(ChangeError::Unavailable)),
    };
    let window = i64::try_from(view.meta().readable_window().as_micros()).unwrap_or(i64::MAX);
    if crate::adapter::judge_step::retired_basis(since.0, after.0, head.system_time.0, window) {
        return Ok(Err(ChangeError::Retired { floor: Version(head.basis.position()) }));
    }
    let latest = Version(head.basis.position());
    let table = def.table.table_ref();
    let mut changes = TableChanges::default();
    for (id, events) in view.reads.range(&table, &[], &[])? {
        let events: Vec<&StoredEvent> = unmasked(view, &table, events).collect();
        let later: Vec<&StoredEvent> = events.iter().copied().filter(|event| event.system_from > after).collect();
        if later.is_empty() { continue; }
        let at = |event: &StoredEvent| match &event.operation {
            StoredOperation::Put(stored) => written_position(stored).unwrap_or(latest),
            _ => latest,
        };
        if later.iter().any(|event| matches!(event.operation, StoredOperation::Erase)) {
            changes.wholesale = Some(latest);
        }
        let first = later.iter().map(|event| at(event)).min().unwrap_or(latest);
        for event in &later {
            if let StoredOperation::Put(stored) = &event.operation {
                changes.images.push((at(event), cells::row(def, id, event.valid_time, stored)?));
            }
        }
        let before = visible_rows(def, id, events.iter().copied().filter(|event| event.system_from <= after))?;
        changes.images.extend(before.into_iter().map(|row| (first, row)));
    }
    let erased = view.head.snapshot.lineage_erasures().table(&table)
        .is_some_and(|erased| erased.iter().any(|(_, t_e)| t_e > after));
    let restored = view.meta().restores().iter().any(|restore| restore.at > since.0);
    let regenerated = view.meta().table(&table).is_some_and(|definition| definition.generation > since.0);
    if erased || restored || regenerated {
        changes.wholesale = Some(latest);
    }
    Ok(Ok(changes))
}

/// Every stored version, in every typed table, that carries one of `units` and that no erase already hides.
fn unit_versions(view: &View<'_>, definitions: &BTreeMap<TableName, TableDef>, units: &BTreeSet<Vec<u8>>) -> Result<Vec<UnitVersion>> {
    let mut found = Vec::new();
    for def in definitions.values() {
        let table = def.table.table_ref();
        for (id, events) in view.reads.range(&table, &[], &[])? {
            let mut versions = Vec::new();
            let mut stored_versions = 0usize;
            for event in unmasked(view, &table, events) {
                let stored = match &event.operation {
                    StoredOperation::Put(stored) => stored,
                    StoredOperation::Erase => break,
                    StoredOperation::Delete | StoredOperation::Redacted => continue,
                };
                stored_versions += 1;
                let row = cells::row(def, id, event.valid_time, stored)?;
                if row.in_units(units) {
                    let version = VersionAt { system_from: event.system_from, ordinal: event.header().ordinal() };
                    let origin = written_position(stored).map_or(0, |position| position.0);
                    versions.push(UnitVersion { table: def.table.clone(), version, row, origin, whole_row: false });
                }
            }
            let whole_row = versions.len() == stored_versions;
            found.extend(versions.into_iter().map(|version| UnitVersion { whole_row, ..version }));
        }
    }
    Ok(found)
}

fn written_position(cells: &StructFields<Value>) -> Option<Version> {
    match cells.get(SystemColumn::WrittenBasis.name())? {
        Value::Binary(bytes) => Basis::from_bytes(bytes).ok().map(|basis| Version(basis.position())),
        _ => None,
    }
}

/// An answer that records nothing: a replay, a validation or an unrecorded refusal, at the decision's head.
fn answer(request: &Transact, cut: Cut, evidence: Evidence) -> Receipt {
    Receipt {
        key: request.key.clone(), basis: cut.basis, system_time: cut.system_time, outcome: Outcome::Then, replayed: false,
        erasure: None, adapter: Some(evidence), not_after: None,
    }
}

pub(super) struct AdapterResolve<'a> {
    pub(super) request: &'a Transact,
    pub(super) principal: &'a [u8; 32],
    pub(super) submit: &'a adapter::Submit,
    pub(super) stored: Option<&'a StoredReceipt>,
    pub(super) position: u64,
    /// The time the grant of `position` assigned; `None` where no grant assigned one, and the observed time assigns it here.
    pub(super) time: Option<GrantedTime>,
    pub(super) commit_ts: Option<Timestamp>,
    pub(super) now: Timestamp,
    pub(super) canonical_request: CanonicalRequest,
    pub(super) receipt_retention: std::time::Duration,
}

/// One adapter submission, decided at `view`. A submission that resolves to writes records them, and its submit frame,
/// at `position`, at the time its grant assigned; everything else answers at the head.
pub(super) fn resolve_adapter(view: &View<'_>, input: AdapterResolve<'_>) -> Result<Decision> {
    let AdapterResolve { request, principal, submit, stored, position, time, commit_ts, now, canonical_request, receipt_retention } = input;
    if request.key != adapter::receipt_key(principal, &submit.retry_key) || !request.require.is_empty()
        || request.window != Window::default() || !request.guards.is_empty() || !request.otherwise.is_empty()
        || !request.requires.is_empty() || request.request_digest.is_some()
    {
        return Err(adapter_shape());
    }
    let predecessor = ViewPredecessor::read(view, request.key.clone(), submit, stored, receipt_retention)?;
    let resolved = SubmitJudge::judge_at(&predecessor, *principal, submit, now, |previous| match time {
        Some(Ok(granted)) => Ok(granted),
        Some(Err(refusal)) => Err(refusal.into()),
        None => crate::system_time::assign(None, previous, crate::system_time::TimeReq::Observed(now.0))
            .map(Timestamp)
            .map_err(Refusal::from),
    });
    let resolution = match resolved {
        Ok(resolution) => resolution,
        Err(refusal) => return Ok(Decision::Answer(answer(request, view.cut, Evidence::Unrecorded(refusal)))),
    };
    let batch = match resolution {
        Resolution::Replay(_) => {
            let stored = stored.ok_or_else(|| Anomaly::fault("rtdb.adapter/replay", "A replayed submission has no stored receipt"))?;
            return Ok(Decision::Answer(replay(&stored.receipt)));
        }
        Resolution::Validated { head, branch } => {
            return Ok(Decision::Answer(answer(request, view.cut, Evidence::Validated { head, branch })));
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
            then.execute(&lower(writes)?, &request.key)?;
            then.check_constraints()?;
            (Outcome::Then, then.into_effects())
        }
        BatchOutcome::Refused(_) => (Outcome::Refused { error: clock_refused() }, Vec::new()),
    };
    let receipt = Receipt {
        key: request.key.clone(), basis: cut.basis, system_time: cut.system_time, outcome, replayed: false,
        erasure: None, adapter: Some(evidence), not_after: None,
    };
    let commit_ts = commit_ts.unwrap_or_else(|| cut.system_time.max(view.meta().census_fold().moment_time()));
    Ok(Decision::Append {
        position,
        tx: ResolvedTransact {
            fingerprint: *batch.fingerprint(), receipt, effects, receipt_namespace: None, admitted_at: now, commit_ts,
            request: Some(canonical_request),
            adapter_frame: Some(frame), receipt_elsewhere: false,
        },
        cut,
    })
}

fn clock_refused() -> Anomaly {
    Anomaly::new(AnomalyCategory::Conflict, ADAPTER_CLOCK_REFUSED, "The submission's requested time cannot be assigned")
}

/// The batch's writes as table operations, in order. A definition is a registry row; one that replaces another drops
/// the table first, and every definition declares the table erasable, its schema redeclaring a dropped table.
pub(super) fn lower(writes: &[adapter::Write]) -> Result<Vec<Op>> {
    let registry = cells::definitions();
    let mut ops = Vec::with_capacity(writes.len());
    let put = |table: TableRef, id: &[u8], stored: StructFields<Value>| Op::Put {
        table,
        rows: vec![Row { id: entity_id(id), valid: None, cells: stored.into_iter().map(|(name, value)| (name, Cell::Value(value))).collect() }],
        if_absent: false,
    };
    for write in writes {
        match write {
            adapter::Write::Define { def, replaces } => {
                let table = def.table.table_ref();
                if *replaces {
                    ops.push(Op::Declare { table: table.clone(), change: Declaration::Drop });
                }
                ops.push(Op::Declare { table: table.clone(), change: Declaration::Schema(system_schema()) });
                ops.push(Op::Declare { table, change: Declaration::Erasable });
                let id = cells::definition_id(&def.table);
                ops.push(put(registry.clone(), &id, StructFields::from([(cells::DEFINITION_CELL.to_owned(), cells::encode_definition(def)?)])));
            }
            adapter::Write::Drop(table) => {
                ops.push(Op::Declare { table: table.table_ref(), change: Declaration::Drop });
                ops.push(Op::Delete { table: registry.clone(), ids: vec![entity_id(&cells::definition_id(table))], valid: None });
            }
            adapter::Write::Put { table, row } => {
                let stored = cells::cells(row)?;
                let def_valid = row.valid != typed::ValidTime::ALWAYS;
                let mut op = put(table.table_ref(), &row.id, stored);
                if def_valid {
                    if let Op::Put { rows, .. } = &mut op {
                        rows[0].valid = Some(ValidTime::Literal(rtdb_value::time::Interval::from_micros(
                            row.valid.from, row.valid.to.unwrap_or(i64::MAX),
                        )?));
                    }
                }
                ops.push(op);
            }
            adapter::Write::Delete { table, id } => {
                ops.push(Op::Delete { table: table.table_ref(), ids: vec![entity_id(id)], valid: None });
            }
            adapter::Write::Erase { table, id, permit } => {
                ops.push(Op::Erase { table: table.table_ref(), ids: vec![entity_id(id)], permit_digest: Some(*permit) });
            }
        }
    }
    Ok(ops)
}

/// The system columns every typed table declares, which redeclare a dropped table.
fn system_schema() -> StructFields<LogicalType> {
    StructFields::from([(typed::PLACE.to_owned(), LogicalType::Scalar(rtdb_value::logical::ScalarType::Binary))])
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
        || tx.receipt_namespace.is_some()
        || receipt.erasure.is_some()
    {
        return Err(invalid_record());
    }
    match frame.outcome() {
        BatchOutcome::Writes { branch, writes, adds: added, row_deadlines, erasures } => {
            let ops = match branch {
                adapter::Branch::Primary => submit.ops.as_slice(),
                adapter::Branch::Alternative => &submit.alternative.as_ref().ok_or_else(invalid_record)?.on_false,
            };
            let mut adds = added.iter();
            let mut erased = erasures.iter();
            let mut deadlines = row_deadlines.iter();
            for (ordinal, op) in ops.iter().enumerate() {
                if let adapter::Op::Add(spec) = op {
                    let add = adds.next().ok_or_else(invalid_record)?;
                    let refuses = spec.overflow == adapter::Overflow::Refuse;
                    if add.mutation_ordinal as usize != ordinal
                        || !(spec.delta.min(0)..=spec.delta.max(0)).contains(&add.effective_delta)
                        || refuses && add.effective_delta != spec.delta
                    {
                        return Err(invalid_record());
                    }
                }
                if matches!(op, adapter::Op::Erase(_))
                    && erased.next() != Some(&adapter::erasure_id(applied.cut.through, u32::try_from(ordinal).map_err(|_| invalid_record())?))
                {
                    return Err(invalid_record());
                }
                if let adapter::Op::RowDeadline(edit) = op {
                    let expected = crate::adapter::row_deadline_receipt(edit, ordinal, frame.fingerprint(), receipt.system_time, applied.cut.through)
                        .map_err(|_| invalid_record())?;
                    if deadlines.next() != Some(&expected) { return Err(invalid_record()); }
                }
            }
            if adds.next().is_some() || erased.next().is_some() || deadlines.next().is_some() {
                return Err(invalid_record());
            }
            // Each row the frame puts (0), deletes (1) or erases (2) is exactly a row effect; declarations add metadata.
            let written = lower(writes)?.iter().flat_map(|op| match op {
                Op::Put { table, rows, .. } => rows.iter().map(|row| (table.clone(), row.id.clone(), 0u8)).collect::<Vec<_>>(),
                Op::Delete { table, ids, .. } => ids.iter().map(|id| (table.clone(), id.clone(), 1)).collect(),
                Op::Erase { table, ids, .. } => ids.iter().map(|id| (table.clone(), id.clone(), 2)).collect(),
                _ => Vec::new(),
            }).collect::<BTreeSet<_>>();
            let effected = tx.effects.iter().filter(|effect| !effect.is_tally() && !matches!(effect, Effect::Meta(_))).map(|effect| match effect {
                Effect::Put { table, cells, .. } => match cells.get("_id") {
                    Some(Value::Binary(key)) => Ok((table.clone(), entity_id(key), 0)),
                    _ => Err(invalid_record()),
                },
                Effect::Delete { table, id, .. } => Ok((table.clone(), id.clone(), 1)),
                Effect::Erase { table, id } => Ok((table.clone(), id.clone(), 2)),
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
