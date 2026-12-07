//! Row-prefix feed projection over databases in a pool watch without waking parked databases.
//!
//! Custody and erase masking apply before any prefix filter so a masked row is never revealed by
//! presence, absence, delete markers, or snapshot pagination boundaries.

use std::{collections::{BTreeMap, BTreeSet}, sync::Arc};

use logkeeper_contract::{Head, Refusal};
use rtdb_fold_core::erase_mask::LineageErasures;
use rtdb_format::data::{StoredEvent, StoredOperation};
use rtdb_log::{feed_key::{FeedInterval, prefix_upper_bound}, log_error};
use rtdb_store::directory::{Cell, Db, Pool};
use rtdb_format::census::COUNTER_FIELD;
use rtdb_tx::adapter_request::VALUE_CELL;
use rtdb_value::{
    error::Result,
    id::TableRef,
    position::WireBasis as Basis,
    timestamp::Timestamp,
    value::Value,
};
use rtdb_writer::DomainStorage;
use uuid::Uuid;

use crate::{
    PoolLogs,
    database_handle::{
        DatabaseHandle,
        ordered_reads::{RangeErasures, SeenRangeErase},
        read_capture::{self, CapturedHead},
        read_files::DatabaseFiles,
        retained_batches::FeedHistory,
    },
    registers::Registers,
};

/// The bytes one row-prefix snapshot or delta read may load before refusing `Overloaded`.
const ROW_FEED_READ_BYTES: u64 = 64 << 20;
/// Maximum commit positions inspected per delta poll.
const ROW_CHANGE_WINDOW: u64 = 1 << 16;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum RowKeySpace {
    Data,
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct RowSelection {
    pub key_space: RowKeySpace,
    pub table: Option<TableRef>,
    pub prefix: Vec<u8>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RowOp {
    Put(Vec<u8>),
    Counter(i64),
    Delete,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RowDelta {
    pub database: Uuid,
    pub key_space: RowKeySpace,
    pub table: TableRef,
    pub row_key: Vec<u8>,
    pub position: u64,
    pub time_micros: Option<i64>,
    pub ordinal: u32,
    pub op: RowOp,
}

impl RowDelta {
    pub fn approx_bytes(&self) -> usize {
        let payload = match &self.op {
            RowOp::Put(bytes) => bytes.len(),
            RowOp::Counter(_) => 10,
            RowOp::Delete => 0,
        };
        64 + self.table.schema.len() + self.table.table.len() + self.row_key.len() + payload
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RowSnapshotCursor {
    pub table: TableRef,
    pub after_key: Vec<u8>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RowSnapshotPage {
    pub cut_position: u64,
    pub cut_time_micros: Option<i64>,
    pub rows: Vec<RowDelta>,
    pub resume: Option<RowSnapshotCursor>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RowChangesOutcome {
    Deltas {
        through: u64,
        through_time_micros: Option<i64>,
        deltas: Vec<RowDelta>,
    },
    Rescan,
    Ended,
}

/// Masking predicate: hides lineage-erased versions, versions covered by an inline erase in the
/// same key's history, revoked custody versions/groups, and custody-protected rows.
pub fn is_masked_row_event(
    masks: &LineageErasures,
    table: &TableRef,
    event: &StoredEvent,
    seen_erase: &SeenRangeErase,
) -> bool {
    rtdb_fold_persisted::snapshot::hides_stored_event(masks, table, event)
        || seen_erase.covers(event)
        || rtdb_format::custody_group(event).is_some()
}

/// Masked result for one key's newest-first event history.
pub struct MaskedKeyHistory<'a> {
    pub unmasked: Vec<&'a StoredEvent>,
    pub saw_window_erase: bool,
    pub had_masked_put: bool,
}

/// Stage 1 (masking): applies custody and erase masking to a newest-first key history before any
/// prefix selection runs.
pub fn mask_key_history<'a>(
    masks: &LineageErasures,
    table: &TableRef,
    events: &'a [StoredEvent],
    window: Option<(Timestamp, Timestamp)>,
) -> MaskedKeyHistory<'a> {
    let mut seen_erase = SeenRangeErase::default();
    let mut saw_window_erase = false;
    let mut had_masked_put = false;
    let mut unmasked = Vec::new();
    for event in events {
        if matches!(event.operation, StoredOperation::Erase) {
            seen_erase.observe(event);
            if let Some((after_time, through_time)) = window
                && event.system_from > after_time && event.system_from <= through_time
            {
                saw_window_erase = true;
            }
            continue;
        }
        if is_masked_row_event(masks, table, event, &seen_erase) {
            if matches!(event.operation, StoredOperation::Put(_)) {
                had_masked_put = true;
            }
            continue;
        }
        unmasked.push(event);
    }
    MaskedKeyHistory { unmasked, saw_window_erase, had_masked_put }
}

/// Stage 2 (prefix filtering): matches an unmasked row key against the requested row selections.
pub fn matches_row_selections(selections: &[RowSelection], table: &TableRef, row_key: &[u8]) -> bool {
    selections.iter().any(|selection| {
        selection.key_space == RowKeySpace::Data
            && selection.table.as_ref().is_none_or(|selected| selected == table)
            && row_key.starts_with(&selection.prefix)
    })
}

fn selected_tables(head: &CapturedHead, selections: &[RowSelection]) -> Vec<TableRef> {
    let keys_index = rtdb_fold_persisted::meta::store_rows::store_keys_table();
    if selections.iter().any(|selection| selection.table.is_none()) {
        head.tables()
            .into_iter()
            .filter(|table| table.schema != rtdb_fold_core::temporal::time_map::SCHEMA && *table != keys_index)
            .collect()
    } else {
        let mut tables = BTreeSet::new();
        for selection in selections {
            if let Some(table) = &selection.table
                && head.contains_table(table)
            {
                tables.insert(table.clone());
            }
        }
        tables.into_iter().collect()
    }
}

/// Minimal disjoint half-open byte ranges covering all selections that apply to `table`.
fn table_prefix_ranges(
    selections: &[RowSelection],
    table: &TableRef,
    after_key: Option<&[u8]>,
) -> Vec<(Vec<u8>, Option<Vec<u8>>)> {
    let min_lo = after_key.map(|key| [key, &[0u8][..]].concat());
    let mut raw: Vec<(Vec<u8>, Option<Vec<u8>>)> = selections
        .iter()
        .filter(|selection| {
            selection.key_space == RowKeySpace::Data
                && selection.table.as_ref().is_none_or(|selected| selected == table)
        })
        .filter_map(|selection| {
            let mut lo = selection.prefix.clone();
            let hi = prefix_upper_bound(&selection.prefix);
            if let Some(min_lo) = &min_lo
                && *min_lo > lo
            {
                lo = min_lo.clone();
            }
            if hi.as_ref().is_some_and(|hi| *hi <= lo) {
                return None;
            }
            Some((lo, hi))
        })
        .collect();
    raw.sort_by(|a, b| a.0.cmp(&b.0));
    let mut merged: Vec<(Vec<u8>, Option<Vec<u8>>)> = Vec::new();
    for (lo, hi) in raw {
        if let Some((_, prev_hi)) = merged.last_mut() {
            match prev_hi {
                None => continue,
                Some(end) if lo <= *end => {
                    *prev_hi = match hi {
                        None => None,
                        Some(next_end) => Some(std::cmp::max(end.clone(), next_end)),
                    };
                    continue;
                }
                Some(_) => {}
            }
        }
        merged.push((lo, hi));
    }
    merged
}

pub(crate) async fn row_is_visible(
    head: &CapturedHead, storage: &DatabaseFiles, row: &rtdb_fold_persisted::row_deadlines::RowAddress,
) -> Result<bool> {
    let current = head.cut();
    read_capture::require_erasures_masked(head.fold(), current, [row.table.clone()]).await?;
    let mut through = row.row_key.clone();
    through.push(0);
    let bounds = [(row.row_key.clone(), Some(through.clone()))];
    let histories = storage.range_histories(head, current, &row.table, &bounds, ROW_FEED_READ_BYTES).await?;
    let masks = rtdb_fold_persisted::read::masks(head.fold());
    for (key, events) in histories.range(&row.table, &row.row_key, &through)? {
        if key != &row.row_key { continue; }
        let history = mask_key_history(&masks, &row.table, events, None);
        return Ok(history.unmasked.into_iter().filter(|event| event.system_from <= current.system_time)
            .find(|event| event.valid_time.contains(current.system_time))
            .is_some_and(|event| matches!(&event.operation, StoredOperation::Put(cells) if row_op_of_cells(cells).is_some())));
    }
    Ok(false)
}

fn row_op_of_cells(cells: &rtdb_value::ordered::StructFields<Value>) -> Option<RowOp> {
    match (cells.get(VALUE_CELL), cells.get(COUNTER_FIELD)) {
        (_, Some(Value::I64(counter))) => Some(RowOp::Counter(*counter)),
        (Some(Value::Binary(bytes)), _) => Some(RowOp::Put(bytes.clone())),
        _ => None,
    }
}

fn written_position(cells: &rtdb_value::ordered::StructFields<Value>) -> Option<u64> {
    match cells.get(rtdb_format::protected_row::WRITTEN_BASIS_COLUMN)? {
        Value::Binary(bytes) => Basis::from_bytes(bytes).ok().map(Basis::position),
        _ => None,
    }
}

/// Projects one page of the selected prefix snapshot from `head` at its current cut.
/// Custody and erase masking apply before prefix filtering.
pub async fn snapshot_head_rows(
    head: &CapturedHead,
    storage: &DatabaseFiles,
    database: Uuid,
    selections: &[RowSelection],
    after: Option<&RowSnapshotCursor>,
    byte_budget: usize,
) -> Result<RowSnapshotPage> {
    let current = head.cut();
    let cut_position = current.basis.position();
    let cut_time_micros = (cut_position > 0).then_some(current.system_time.0);
    let tables = selected_tables(head, selections);
    read_capture::require_erasures_masked(head.fold(), current, tables.iter().cloned()).await?;
    let masks = rtdb_fold_persisted::read::masks(head.fold());

    let mut rows: Vec<RowDelta> = Vec::new();
    let mut used_bytes = 0usize;
    let mut ordinal = 0u32;
    for table in tables {
        if let Some(cursor) = after
            && table < cursor.table
        {
            continue;
        }
        let table_after = after.filter(|cursor| cursor.table == table).map(|cursor| cursor.after_key.as_slice());
        let ranges = table_prefix_ranges(selections, &table, table_after);
        if ranges.is_empty() {
            continue;
        }
        let set = storage.range_histories(head, current, &table, &ranges, ROW_FEED_READ_BYTES).await?;
        let mut seen_keys = BTreeSet::new();
        for (lo, hi) in &ranges {
            let held = set.range(&table, lo, hi.as_deref().unwrap_or_default())?;
            for (key, events) in held {
                if !seen_keys.insert(key.as_slice()) {
                    continue;
                }
                if let Some(after_key) = table_after
                    && key.as_slice() <= after_key
                {
                    continue;
                }
                // Masking applies BEFORE prefix filtering so a masked row is never revealed.
                let masked = mask_key_history(&masks, &table, events, None);
                let visible = masked
                    .unmasked
                    .iter()
                    .copied()
                    .filter(|event| event.system_from <= current.system_time)
                    .find(|event| event.valid_time.contains(current.system_time));
                let Some(StoredOperation::Put(cells)) = visible.map(|event| &event.operation) else {
                    continue;
                };
                let Some(op) = row_op_of_cells(cells) else {
                    continue;
                };
                if !matches_row_selections(selections, &table, key) {
                    continue;
                }
                let delta = RowDelta {
                    database,
                    key_space: RowKeySpace::Data,
                    table: table.clone(),
                    row_key: key.clone(),
                    position: cut_position,
                    time_micros: cut_time_micros,
                    ordinal,
                    op,
                };
                let entry_bytes = delta.approx_bytes();
                if !rows.is_empty() && used_bytes.saturating_add(entry_bytes) > byte_budget {
                    let last = rows.last().expect("non-empty snapshot page");
                    return Ok(RowSnapshotPage {
                        cut_position,
                        cut_time_micros,
                        resume: Some(RowSnapshotCursor { table: last.table.clone(), after_key: last.row_key.clone() }),
                        rows,
                    });
                }
                used_bytes = used_bytes.saturating_add(entry_bytes);
                ordinal = ordinal.saturating_add(1);
                rows.push(delta);
            }
        }
    }
    Ok(RowSnapshotPage { cut_position, cut_time_micros, rows, resume: None })
}

/// Projects ordered row deltas in `(after, through]` from `head`.
/// Custody and erase masking apply before prefix filtering.
pub async fn delta_head_rows(
    head: &CapturedHead,
    storage: &DatabaseFiles,
    database: Uuid,
    selections: &[RowSelection],
    after: u64,
) -> Result<RowChangesOutcome> {
    let current = head.cut();
    let seen = current.basis.position();
    let upper = seen.min(after.saturating_add(ROW_CHANGE_WINDOW));
    let time = |position: u64| async move {
        match position {
            0 => Ok(Timestamp::MIN),
            position if position == seen => Ok(current.system_time),
            position => storage.batch_time(head, position).await,
        }
    };
    let history = FeedHistory::from_head(head);
    if history.restore(after, upper.max(after)).is_some() {
        return Ok(RowChangesOutcome::Rescan);
    }
    let floor_time = head.history_floor();
    let after_time = match time(after).await {
        Ok(after_time) if after == 0 || after_time >= floor_time => after_time,
        _ => return Ok(RowChangesOutcome::Rescan),
    };
    if after > seen {
        return Ok(RowChangesOutcome::Rescan);
    }
    let bound = history.bound(after, upper.max(after))?;
    let through = bound.through;
    let through_time = time(through).await?;
    if through <= after {
        return Ok(RowChangesOutcome::Deltas {
            through,
            through_time_micros: (through > 0).then_some(through_time.0),
            deltas: Vec::new(),
        });
    }
    let tables = selected_tables(head, selections);
    let from_cut = rtdb_log::applied_cut::Cut {
        basis: Basis::new(current.basis.database_id(), after),
        system_time: after_time,
    };
    read_capture::require_erasures_masked(head.fold(), from_cut, tables.iter().cloned()).await?;
    let masks = rtdb_fold_persisted::read::masks(head.fold());

    let mut positions = BTreeMap::<Timestamp, u64>::new();
    let mut raw_deltas: Vec<(u64, TableRef, Vec<u8>, u64, RowOp)> = Vec::new();
    for table in &tables {
        let erasures = RangeErasures::new(head, table);
        // Any erase on the table in `(after_time, through_time]` triggers a uniform prefix
        // snapshot rebuild regardless of whether the erased key matched a selected prefix.
        if erasures.entries().any(|(_, t_e)| t_e > after_time && t_e <= through_time) {
            return Ok(RowChangesOutcome::Rescan);
        }
        let ranges = table_prefix_ranges(selections, table, None);
        if ranges.is_empty() {
            continue;
        }
        let set = storage.range_histories(head, current, table, &ranges, ROW_FEED_READ_BYTES).await?;
        let mut seen_keys = BTreeSet::new();
        for (lo, hi) in &ranges {
            let held = set.range(table, lo, hi.as_deref().unwrap_or_default())?;
            for (key, events) in held {
                if !seen_keys.insert(key.as_slice()) {
                    continue;
                }
                // Masking applies BEFORE prefix filtering so a masked row is never revealed.
                let masked = mask_key_history(&masks, table, events, Some((after_time, through_time)));
                if masked.saw_window_erase {
                    return Ok(RowChangesOutcome::Rescan);
                }
                let unmasked_puts = masked
                    .unmasked
                    .iter()
                    .filter(|event| matches!(event.operation, StoredOperation::Put(_)))
                    .collect::<Vec<_>>();
                let mut key_deltas = Vec::new();
                for event in &masked.unmasked {
                    if event.system_from <= after_time || event.system_from > through_time {
                        continue;
                    }
                    let (stamped, op) = match &event.operation {
                        StoredOperation::Put(cells) => match row_op_of_cells(cells) {
                            Some(op) => (written_position(cells), op),
                            None => continue,
                        },
                        StoredOperation::Delete | StoredOperation::Redacted => {
                            let has_unmasked_prior = unmasked_puts
                                .iter()
                                .any(|prior| prior.system_from <= event.system_from);
                            let possibly_masked_prior = masked.had_masked_put
                                || erasures.time(event.iid).is_some()
                                || !masks.revoked_groups().is_empty();
                            if !has_unmasked_prior && possibly_masked_prior {
                                continue;
                            }
                            (None, RowOp::Delete)
                        }
                        StoredOperation::Erase => continue,
                    };
                    let at = match stamped {
                        Some(at) => at,
                        None => position_at(head, storage, &mut positions, event.system_from).await?,
                    };
                    if at <= after || at > through {
                        continue;
                    }
                    key_deltas.push((at, event.header().ordinal(), op));
                }
                if key_deltas.is_empty() {
                    continue;
                }
                if !matches_row_selections(selections, table, key) {
                    continue;
                }
                for (at, event_ordinal, op) in key_deltas {
                    raw_deltas.push((at, table.clone(), key.clone(), event_ordinal, op));
                }
            }
        }
    }

    raw_deltas.sort_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.cmp(&b.1)).then_with(|| a.2.cmp(&b.2)).then_with(|| a.3.cmp(&b.3)));
    let mut times = BTreeMap::from([(through, through_time)]);
    for at in raw_deltas.iter().map(|entry| entry.0).collect::<BTreeSet<_>>() {
        if let std::collections::btree_map::Entry::Vacant(entry) = times.entry(at) {
            entry.insert(time(at).await?);
        }
    }
    let mut ordinals = BTreeMap::<u64, u32>::new();
    let deltas = raw_deltas
        .into_iter()
        .map(|(at, table, row_key, _, op)| {
            let ordinal = ordinals.entry(at).or_insert(0);
            let current_ordinal = *ordinal;
            *ordinal = ordinal.saturating_add(1);
            let time_micros = (at > 0).then(|| times[&at].0);
            RowDelta {
                database,
                key_space: RowKeySpace::Data,
                table,
                row_key,
                position: at,
                time_micros,
                ordinal: current_ordinal,
                op,
            }
        })
        .collect();
    Ok(RowChangesOutcome::Deltas {
        through,
        through_time_micros: (through > 0).then_some(through_time.0),
        deltas,
    })
}

async fn position_at(
    head: &CapturedHead,
    storage: &DatabaseFiles,
    positions: &mut BTreeMap<Timestamp, u64>,
    time: Timestamp,
) -> Result<u64> {
    if let Some(position) = positions.get(&time) {
        return Ok(*position);
    }
    let position = storage.batch_written_at(head, time).await?;
    positions.insert(time, position);
    Ok(position)
}

#[async_trait::async_trait]
pub trait RowFeedReader: Send + Sync {
    async fn databases(
        &self,
        pool: &str,
        intervals: &[FeedInterval],
        database: Option<Uuid>,
    ) -> Result<Vec<(Vec<u8>, Uuid)>>;

    async fn snapshot(
        &self,
        pool: &str,
        database: Uuid,
        selections: &[RowSelection],
        after: Option<&RowSnapshotCursor>,
        byte_budget: usize,
    ) -> Result<Option<RowSnapshotPage>>;

    async fn deltas(
        &self,
        pool: &str,
        database: Uuid,
        selections: &[RowSelection],
        after: u64,
    ) -> Result<RowChangesOutcome>;
}

pub struct DomainRowFeedReader {
    pool: Pool,
    cell: Cell,
    registers: Registers,
    logs: Arc<dyn PoolLogs>,
    storage: DomainStorage,
}

impl DomainRowFeedReader {
    pub fn new(
        pool: Pool,
        cell: Cell,
        registers: Registers,
        logs: Arc<dyn PoolLogs>,
        storage: DomainStorage,
    ) -> Self {
        Self { pool, cell, registers, logs, storage }
    }

    async fn open_read_only(&self, database: Uuid) -> Result<Option<DatabaseHandle>> {
        self.registers.shared().quarantines().require_clear(&self.cell, Db(database)).await?;
        let log = self.logs.of(&self.pool)?.database(database);
        let head = match log.head().await {
            Ok(head) => head,
            Err(Refusal::NotFound) => return Ok(None),
            Err(error) => return Err(log_error(error)),
        };
        if matches!(head.value, Head::End { .. }) {
            return Ok(None);
        }
        let buffers = self.storage.buffers();
        let db = self.storage.reader_at_head(log, head, buffers.object_store().as_ref(), None).await?;
        Ok(Some(DatabaseHandle::open(db)))
    }
}

#[async_trait::async_trait]
impl RowFeedReader for DomainRowFeedReader {
    async fn databases(
        &self,
        pool: &str,
        intervals: &[FeedInterval],
        database: Option<Uuid>,
    ) -> Result<Vec<(Vec<u8>, Uuid)>> {
        if pool != self.pool.as_str() {
            return Ok(Vec::new());
        }
        if let Some(db) = database {
            let Some(named) = self.registers.shared().named_records().named(&self.cell, Db(db)).await? else {
                return Ok(Vec::new());
            };
            let feed_key = rtdb_log::feed_key::at_birth(&named.value.feed_key, db);
            if intervals.iter().any(|range| range.contains(&feed_key)) {
                return Ok(vec![(feed_key, db)]);
            }
            return Ok(Vec::new());
        }
        let mut seen = BTreeSet::new();
        let mut matched = Vec::new();
        let mut after: Option<String> = None;
        loop {
            let names = self.registers.names().page(&self.pool, after.as_deref(), 1000).await?;
            let done = names.len() < 1000;
            after = names.last().cloned();
            for name in names {
                let Some(record) = self.registers.names().name(&self.pool, &name).await? else {
                    continue;
                };
                let Some(db) = record.value.serving() else {
                    continue;
                };
                if !seen.insert(db.0) {
                    continue;
                }
                let feed_key = self
                    .registers
                    .shared()
                    .named_records()
                    .named(&self.cell, db)
                    .await?
                    .map(|named| rtdb_log::feed_key::at_birth(&named.value.feed_key, db.0))
                    .unwrap_or_else(|| db.0.as_bytes().to_vec());
                if intervals.iter().any(|range| range.contains(&feed_key)) {
                    matched.push((feed_key, db.0));
                }
            }
            if done {
                break;
            }
        }
        matched.sort_by_key(|(_, db)| *db);
        Ok(matched)
    }

    async fn snapshot(
        &self,
        pool: &str,
        database: Uuid,
        selections: &[RowSelection],
        after: Option<&RowSnapshotCursor>,
        byte_budget: usize,
    ) -> Result<Option<RowSnapshotPage>> {
        if pool != self.pool.as_str() {
            return Ok(None);
        }
        let Some(handle) = self.open_read_only(database).await? else {
            return Ok(None);
        };
        let head = handle.current_head().await?;
        let files = handle.files();
        snapshot_head_rows(&head, &files, database, selections, after, byte_budget).await.map(Some)
    }

    async fn deltas(
        &self,
        pool: &str,
        database: Uuid,
        selections: &[RowSelection],
        after: u64,
    ) -> Result<RowChangesOutcome> {
        if pool != self.pool.as_str() {
            return Ok(RowChangesOutcome::Ended);
        }
        let Some(handle) = self.open_read_only(database).await? else {
            return Ok(RowChangesOutcome::Ended);
        };
        let head = handle.current_head().await?;
        let files = handle.files();
        delta_head_rows(&head, &files, database, selections, after).await
    }
}

#[cfg(test)]
mod tests {
    use rtdb_fold_core::erase_mask::EraseMark;
    use rtdb_format::CUSTODY_GROUP_COLUMN;
    use rtdb_value::{id::Iid, ordered::StructFields, time::Interval};

    use super::*;

    fn put_event(iid: Iid, time: i64, value: &[u8], custody_group: Option<[u8; 16]>) -> StoredEvent {
        let mut cells = StructFields::new();
        cells.insert(VALUE_CELL.into(), Value::Binary(value.to_vec()));
        if let Some(group) = custody_group {
            cells.insert(CUSTODY_GROUP_COLUMN.into(), Value::Binary(group.to_vec()));
        }
        StoredEvent {
            position: None,
            origin: None,
            entity_key: None,
            iid,
            system_from: Timestamp(time),
            commit_position: 0,
            valid_time: Interval::new(Timestamp(time), Timestamp::MAX).unwrap(),
            operation: StoredOperation::Put(cells),
            recency: None,
        }
    }

    fn erase_event(iid: Iid, time: i64) -> StoredEvent {
        StoredEvent {
            position: None,
            origin: None,
            entity_key: None,
            iid,
            system_from: Timestamp(time),
            commit_position: 0,
            valid_time: Interval::new(Timestamp(time), Timestamp::MAX).unwrap(),
            operation: StoredOperation::Erase,
            recency: None,
        }
    }

    #[test]
    fn custody_and_erase_masking_hides_rows_before_prefix_filtering() {
        let table = TableRef::new("bijection", "store");
        let erased_iid = Iid([1; 16]);
        let revoked_iid = Iid([2; 16]);
        let protected_iid = Iid([3; 16]);
        let plain_iid = Iid([4; 16]);
        let revoked_group = [9; 16];

        let mut masks = LineageErasures::default();
        masks.erase_through(&table, erased_iid, EraseMark { time: Timestamp(20), ordinal: u64::MAX });
        masks.mask_revoked_group(revoked_group);

        let erased_history = vec![put_event(erased_iid, 10, b"secret", None)];
        let masked_erased = mask_key_history(&masks, &table, &erased_history, None);
        assert!(masked_erased.unmasked.is_empty());
        assert!(masked_erased.had_masked_put);

        let inline_erased = vec![erase_event(plain_iid, 20), put_event(plain_iid, 10, b"gone", None)];
        let masked_inline = mask_key_history(&masks, &table, &inline_erased, Some((Timestamp(15), Timestamp(25))));
        assert!(masked_inline.unmasked.is_empty());
        assert!(masked_inline.saw_window_erase);

        let revoked_history = vec![put_event(revoked_iid, 10, b"revoked", Some(revoked_group))];
        let masked_revoked = mask_key_history(&masks, &table, &revoked_history, None);
        assert!(masked_revoked.unmasked.is_empty());
        assert!(masked_revoked.had_masked_put);

        let protected_history = vec![put_event(protected_iid, 10, b"sealed", Some([7; 16]))];
        let masked_protected = mask_key_history(&masks, &table, &protected_history, None);
        assert!(masked_protected.unmasked.is_empty());
        assert!(masked_protected.had_masked_put);

        let plain_history = vec![put_event(plain_iid, 10, b"visible", None)];
        let masked_plain = mask_key_history(&masks, &table, &plain_history, None);
        assert_eq!(masked_plain.unmasked.len(), 1);
        assert!(!masked_plain.had_masked_put);

        let selections = [RowSelection { key_space: RowKeySpace::Data, table: Some(table.clone()), prefix: b"m/".to_vec() }];
        assert!(matches_row_selections(&selections, &table, b"m/row-1"));
        assert!(!matches_row_selections(&selections, &table, b"other/row-1"));
    }

    #[test]
    fn prefix_ranges_coalesce_overlapping_selections_and_respect_resume_key() {
        let table = TableRef::new("bijection", "store");
        let selections = [
            RowSelection { key_space: RowKeySpace::Data, table: Some(table.clone()), prefix: b"m/1".to_vec() },
            RowSelection { key_space: RowKeySpace::Data, table: Some(table.clone()), prefix: b"m/12".to_vec() },
            RowSelection { key_space: RowKeySpace::Data, table: Some(table.clone()), prefix: b"z/".to_vec() },
        ];
        assert_eq!(
            table_prefix_ranges(&selections, &table, None),
            vec![
                (b"m/1".to_vec(), Some(b"m/2".to_vec())),
                (b"z/".to_vec(), Some(b"z0".to_vec())),
            ],
        );
        assert_eq!(
            table_prefix_ranges(&selections, &table, Some(b"m/15")),
            vec![
                (b"m/15\0".to_vec(), Some(b"m/2".to_vec())),
                (b"z/".to_vec(), Some(b"z0".to_vec())),
            ],
        );
    }

    #[tokio::test]
    async fn snapshot_and_deltas_deliver_selected_prefix_rows_and_preserve_row_keys_across_fork() {
        use rtdb_fold_persisted::{meta::DEFAULT_HISTORY_WINDOW, placed_roots::ForkCut};
        use rtdb_tx::adapter_request::{Key, Op, Submit, SubmitSeal};
        use rtdb_value::lineage::LineageDbId;

        let cell = rtdb_testkit::placed::TestCell::new(Arc::new(|| Timestamp(10)));
        let parent_id = Uuid::from_u128(10);
        let child_id = Uuid::from_u128(11);
        cell.create(parent_id).await;
        let parent = DatabaseHandle::open(cell.writer(parent_id, 1).await);
        let writer = parent.adapter_writer().await.unwrap();
        let table = TableRef::new("bijection", "store");
        let submit = |retry: u8, ops: Vec<Op>| Submit {
            database_id: writer.db_log.0,
            retry_key: vec![retry; 16],
            requested: Timestamp(10 + i64::from(retry)),
            guards: Vec::new(),
            ops,
            alternative: None,
            anchor: None,
        };
        parent.adapter_submit(writer.epoch, [1; 32], submit(1, vec![
            Op::Put { key: Key { table: table.clone(), bytes: bytes::Bytes::from_static(b"m/a") }, value: bytes::Bytes::from_static(b"v1") },
            Op::Put { key: Key { table: table.clone(), bytes: bytes::Bytes::from_static(b"other/x") }, value: bytes::Bytes::from_static(b"ignored") },
        ]), SubmitSeal::ReceiptOnly, None).await.unwrap();

        let selections = [RowSelection { key_space: RowKeySpace::Data, table: Some(table.clone()), prefix: b"m/".to_vec() }];
        let head = parent.current_head().await.unwrap();
        let snapshot = snapshot_head_rows(&head, &parent.files(), parent_id, &selections, None, 1 << 20).await.unwrap();
        assert_eq!(snapshot.rows.len(), 1);
        assert_eq!(snapshot.rows[0].row_key, b"m/a");
        assert_eq!(snapshot.rows[0].op, RowOp::Put(b"v1".to_vec()));
        let after = snapshot.cut_position;

        parent.adapter_submit(writer.epoch, [1; 32], submit(2, vec![
            Op::Put { key: Key { table: table.clone(), bytes: bytes::Bytes::from_static(b"m/b") }, value: bytes::Bytes::from_static(b"v2") },
            Op::Delete(Key { table: table.clone(), bytes: bytes::Bytes::from_static(b"m/a") }),
        ]), SubmitSeal::ReceiptOnly, None).await.unwrap();

        let head2 = parent.current_head().await.unwrap();
        let RowChangesOutcome::Deltas { deltas, .. } = delta_head_rows(&head2, &parent.files(), parent_id, &selections, after).await.unwrap()
        else { panic!("expected deltas") };
        assert_eq!(deltas.len(), 2);
        assert_eq!(deltas[0].row_key, b"m/a");
        assert_eq!(deltas[0].op, RowOp::Delete);
        assert_eq!(deltas[1].row_key, b"m/b");
        assert_eq!(deltas[1].op, RowOp::Put(b"v2".to_vec()));

        // Fork preserves the physical row key under the child database id.
        let cut = head2.cut();
        drop(parent);
        let mut forker = cell.writer(parent_id, 2).await;
        let (at, root) = forker.forks().fork(LineageDbId(child_id), cut.basis.position()).await.unwrap();
        forker.flush_writer().park().await.unwrap();
        cell.logs().bear_fork(child_id, parent_id, at, root, ForkCut::Head, DEFAULT_HISTORY_WINDOW).await.unwrap();
        let child = DatabaseHandle::open(cell.reader(child_id).await);
        let child_head = child.current_head().await.unwrap();
        let child_snapshot = snapshot_head_rows(&child_head, &child.files(), child_id, &selections, None, 1 << 20).await.unwrap();
        assert_eq!(child_snapshot.rows.len(), 1);
        assert_eq!(child_snapshot.rows[0].database, child_id);
        assert_eq!(child_snapshot.rows[0].row_key, b"m/b");
        assert_eq!(child_snapshot.rows[0].op, RowOp::Put(b"v2".to_vec()));
    }
}
