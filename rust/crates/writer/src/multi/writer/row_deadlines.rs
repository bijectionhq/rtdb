use std::collections::{BTreeMap, BTreeSet};

use logkeeper_contract::{Head, Lsn, Record as KeeperRecord, Refusal, WriteError};
use rtdb_fold_persisted::row_deadlines::{RowAddress, RowDeadlineIndex};
use rtdb_log::{DatabaseLog, deadline::{RowDeadlineAppend, RowDeadlineHead, row::{Refusal as SlotRefusal, Slots}}};
use rtdb_store::directory::{Db, Pool};
use crate::due::RowDeadlineDue;
use rtdb_tx::{
    adapter::{BatchOutcome, SubmitFrame},
    adapter_request::{Branch, Op, RowDeadlineEdit, RowDeadlineEdited},
    transact::{Effect, TransactionRecord},
};
use rtdb_value::{error::{Anomaly, AnomalyCategory, Result}, id::EntityId};

use super::{Append, AttemptError, Authority};

struct DeadlineEdits {
    edits: Vec<(RowDeadlineEdit, RowDeadlineEdited)>,
    deleted: BTreeSet<RowAddress>,
}

impl DeadlineEdits {
    fn from_sections(sections: &rtdb_history::Entry) -> Result<Option<Self>> {
        let Some(batch) = sections.decode_section::<rtdb_fold_persisted::sections::TxBatch>()? else { return Ok(None); };
        if !TransactionRecord::is_adapter_record(&batch.payload) { return Ok(None); }
        let TransactionRecord::Tx(tx) = TransactionRecord::decode(&batch.payload)? else { return Err(invalid_frame()); };
        let frame = SubmitFrame::decode(tx.adapter_frame().ok_or_else(invalid_frame)?)?;
        let BatchOutcome::Writes { branch, row_deadlines, .. } = frame.outcome() else { return Ok(None); };
        let deleted = tx.effects().iter().filter_map(|effect| match effect {
            Effect::Delete { table, id: EntityId::Binary(key), .. } =>
                Some(RowAddress { table: table.clone(), row_key: key.clone() }),
            _ => None,
        }).collect::<BTreeSet<_>>();
        if deleted.is_empty() && row_deadlines.is_empty() { return Ok(None); }
        let request = tx.canonical_request().ok_or_else(invalid_frame)?.decode()?;
        let (_, submit) = request.adapter_submit().ok_or_else(invalid_frame)?;
        let ops = match branch {
            Branch::Primary => &submit.ops,
            Branch::Alternative => &submit.alternative.as_ref().ok_or_else(invalid_frame)?.on_false,
        };
        let edits = row_deadlines.iter().map(|receipt| {
            let Some(Op::RowDeadline(edit)) = ops.get(receipt.mutation_ordinal as usize) else { return Err(invalid_frame()); };
            Ok((edit.clone(), receipt.clone()))
        }).collect::<Result<Vec<_>>>()?;
        Ok(Some(Self { edits, deleted }))
    }
}

impl Authority {
    pub(super) async fn reserve_row_deadlines(
        &self, writes: &[Append], records: &[(Lsn, KeeperRecord)],
    ) -> std::result::Result<Option<DatabaseLog>, AttemptError> {
        let mut decisions = writes.iter().zip(records).filter_map(|(write, (at, record))| {
            DeadlineEdits::from_sections(&write.entry.sections).transpose().map(|edits| edits.map(|edits| (edits, *at, record.plain_commit)))
        });
        let Some((edits, at, plain_commit)) = decisions.next().transpose().map_err(AttemptError::BeforeAppend)? else { return Ok(None); };
        if writes.len() != 1 { return Err(AttemptError::BeforeAppend(invalid_frame())); }
        let Some(objects) = &self.row_deadline_store else {
            if edits.edits.is_empty() { return Ok(None); }
            return Err(AttemptError::BeforeAppend(timer_unavailable()));
        };
        let seat = self.db_log.seat().ok_or_else(|| AttemptError::BeforeAppend(rtdb_log::no_writer()))?;
        let log = seat.log.clone();
        let db = Db(self.db_log.database);
        let pool = Pool::new(log.db.pool.as_str());
        let index = RowDeadlineIndex::new(objects, &self.memory, &pool, db);
        let mut observed = log.head().await.map_err(|error| AttemptError::BeforeAppend(rtdb_log::log_error(error)))?;
        for _ in 0..8 {
            if observed.value.segment().is_none_or(|segment| segment.id != seat.segment().id) {
                return Err(AttemptError::BeforeAppend(rtdb_log::no_writer()));
            }
            let RowDeadlineHead::Open(roots) = RowDeadlineHead::from_head(&observed)
                .map_err(|error| AttemptError::BeforeAppend(rtdb_log::log_error(error)))? else {
                return Err(AttemptError::BeforeAppend(rtdb_log::no_writer()));
            };
            let mut rows = BTreeMap::new();
            let mut timers = BTreeMap::new();
            for (edit, receipt) in &edits.edits {
                let key = &edit.address.key;
                let row = RowAddress { table: key.table.clone(), row_key: key.bytes.to_vec() };
                let slots = match rows.entry(row.clone()) {
                    std::collections::btree_map::Entry::Occupied(entry) => entry.into_mut(),
                    std::collections::btree_map::Entry::Vacant(entry) =>
                        entry.insert(index.slots(roots, &row).await.map_err(AttemptError::BeforeAppend)?),
                };
                let role = &edit.address.role;
                let armed = slots.edit(role, edit.edit, || receipt.armed.expect("an arming edit has an arming receipt").event_id)
                    .map_err(|error| AttemptError::BeforeAppend(refused(receipt.mutation_ordinal, error)))?;
                if armed != receipt.armed { return Err(AttemptError::BeforeAppend(invalid_frame())); }
                let timer_key = (row, role);
                if let Some(armed) = armed {
                    let timer = RowDeadlineDue {
                        table: key.table.clone(), row_key: key.bytes.to_vec(), role: role.to_owned(),
                        at_micros: armed.at_micros, event_id: armed.event_id,
                    };
                    timers.insert(timer_key, timer);
                } else {
                    timers.remove(&timer_key);
                }
            }
            for row in &edits.deleted { rows.insert(row.clone(), Slots::default()); }
            timers.retain(|(row, _), _| !edits.deleted.contains(row));
            let reporter = self.due_reporter.as_ref();
            if reporter.is_none() && !timers.is_empty() { return Err(AttemptError::BeforeAppend(timer_unavailable())); }
            let next = index.stage_rows(roots, rows).await.map_err(AttemptError::BeforeAppend)?;
            if next == roots { return Ok(None); }
            let append = RowDeadlineAppend::new(at, plain_commit, next).ok_or_else(|| AttemptError::BeforeAppend(invalid_frame()))?;
            match log.reserve_row_deadline_append(observed, append).await {
                Ok(reserved) => {
                    if let Some(reporter) = reporter {
                        for timer in timers.values() {
                            if let Err(error) = reporter.arm_row_deadline(db.0, timer).await {
                                log.cancel_unwritten_row_deadline_append(reserved, append).await.map_err(log_failure)?;
                                return Err(AttemptError::BeforeAppend(error));
                            }
                        }
                    }
                    return Ok(Some(log));
                }
                Err(WriteError::Definite(Refusal::HeadMoved { current })) => observed = *current,
                Err(error) => return Err(log_failure(error)),
            }
        }
        Err(AttemptError::BeforeAppend(rtdb_log::log_error(Refusal::Busy)))
    }
}

pub(super) async fn settle(log: &DatabaseLog) -> Result<()> {
    for _ in 0..8 {
        let head = log.head().await.map_err(rtdb_log::log_error)?;
        if matches!(head.value, Head::End { .. }) { return Ok(()); }
        match log.settle_row_deadline_append(head).await {
            Ok(_) | Err(WriteError::Definite(Refusal::Ended { .. })) => return Ok(()),
            Err(WriteError::Definite(Refusal::HeadMoved { .. })) => {}
            Err(error) => return Err(rtdb_log::write_error(error)),
        }
    }
    Err(rtdb_log::log_error(Refusal::Busy))
}

fn refused(ordinal: u32, refusal: SlotRefusal) -> Anomaly {
    let error = Anomaly::new(AnomalyCategory::Incorrect, "rtdb.adapter/row-deadline-edit",
        format!("Row deadline mutation {ordinal} was refused: {refusal:?}"));
    match refusal {
        SlotRefusal::Limit => error.with_context("kind", "limit".into()),
        _ => error,
    }
}

fn log_failure(error: WriteError) -> AttemptError {
    match error {
        WriteError::Definite(_) => AttemptError::BeforeAppend(rtdb_log::write_error(error)),
        WriteError::Unknown(_) => AttemptError::Local(rtdb_log::write_error(error)),
    }
}

fn invalid_frame() -> Anomaly { Anomaly::fault("rtdb.adapter/row-deadline-frame", "The row deadline cannot be bound to this Submit") }

fn timer_unavailable() -> Anomaly { Anomaly::unsupported("rtdb.cell/row-deadline-timer", "The pool has no row-deadline timer sink") }
