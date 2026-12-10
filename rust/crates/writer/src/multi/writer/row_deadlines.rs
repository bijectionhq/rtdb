use std::collections::BTreeMap;

use logkeeper_contract::{Head, Lsn, Record as KeeperRecord, Refusal, WriteError};
use rtdb_fold_persisted::row_deadlines::{DeadlineTransition, RowAddress, RowDeadlineIndex, RowRemovals};
use rtdb_log::{DatabaseLog, deadline::{RowDeadlineAppend, RowDeadlineHead, row::Refusal as SlotRefusal}};
use rtdb_store::register::{Db, Pool};
use crate::due::RowDeadlineDue;
use rtdb_tx::{
    adapter::{BatchOutcome, SubmitFrame},
    adapter_request::{Branch, Mutation, RowDeadlineEdit, RowDeadlineEdited},
    transact::TransactionRecord,
};
use rtdb_value::error::{Anomaly, Result};

use super::{Append, AttemptError, Authority};

/// The row-deadline changes a record decides: the rows it removes, whose deadlines all end first
/// (NoDeadlineOutlivesItsRow), then its own deadline edits.
pub(in crate::multi) struct DeadlineEdits {
    removals: RowRemovals,
    edits: Vec<(RowDeadlineEdit, RowDeadlineEdited)>,
    transition: DeadlineTransition,
}

impl DeadlineEdits {
    /// Every transaction's removals count, however it was decided: a typed or SQL delete, erase or drop, the expired-row
    /// sweep, or an erase resolution ([`rtdb_tx::transact::db_writer::row_removals`]).
    fn from_append(write: &Append) -> Result<Option<Self>> {
        let Some(TransactionRecord::Tx(tx)) = TransactionRecord::from_entry(&write.entry.sections)? else {
            return Ok((!write.head_removals.is_empty())
                .then(|| Self { removals: write.head_removals.clone(), edits: Vec::new(), transition: DeadlineTransition::LineageMask }));
        };
        Self::of_transaction(&tx)
    }

    /// The edits a shard's frame decides (SHARD-v2 R12): its own transaction, or the share of a cross-shard transaction
    /// it carries (a participant's `Copy`, the coordinator's `Xact`), which holds the rows the shard owns alone. A frame
    /// that carries no transaction edits nothing.
    pub(in crate::multi) fn of_frame(record: &rtdb_format::log_record::Record, sections: &rtdb_history::Entry) -> Result<Option<Self>> {
        let tx = match TransactionRecord::from_entry(sections)? {
            Some(TransactionRecord::Tx(tx)) => tx,
            None => match record {
                rtdb_format::log_record::Record::Shard(record) => match record.share_of() {
                    Some((_, share)) => {
                        let TransactionRecord::Tx(tx) = rtdb_tx::log_entry::share_transaction(share)?;
                        tx
                    }
                    None => return Ok(None),
                },
                _ => return Ok(None),
            },
        };
        Self::of_transaction(&tx)
    }

    fn of_transaction(tx: &rtdb_tx::transact::ResolvedTransact) -> Result<Option<Self>> {
        let removals = tx.row_removals();
        let row_deadlines = match tx.adapter_frame().map(SubmitFrame::decode).transpose()? {
            Some(frame) => match frame.outcome() {
                BatchOutcome::Writes { branch, row_deadlines, .. } if !row_deadlines.is_empty() => Some((*branch, row_deadlines.clone())),
                BatchOutcome::Writes { .. } | BatchOutcome::Refused(_) | BatchOutcome::Staged { .. } => None,
            },
            None => None,
        };
        let Some((branch, row_deadlines)) = row_deadlines else {
            return Ok((!removals.is_empty()).then_some(Self { removals, edits: Vec::new(), transition: DeadlineTransition::Transaction }));
        };
        let request = tx.canonical_request().ok_or_else(invalid_frame)?.decode()?;
        let (_, submit) = request.adapter_submit().ok_or_else(invalid_frame)?;
        let ops = match branch {
            Branch::Primary => &submit.ops,
            Branch::Alternative => &submit.alternative.as_ref().ok_or_else(invalid_frame)?.on_false,
        };
        let edits = row_deadlines.iter().map(|receipt| {
            let Some(Mutation::RowDeadline(edit)) = ops.get(receipt.mutation_ordinal as usize) else { return Err(invalid_frame()); };
            Ok((edit.clone(), receipt.clone()))
        }).collect::<Result<Vec<_>>>()?;
        Ok(Some(Self { removals, edits, transition: DeadlineTransition::Transaction }))
    }
}

/// Whether `write` edits row deadlines (or its frame cannot say), so its batch may reserve a row-deadline append on the
/// head: such a write is a batch alone, sent with nothing in flight, and nothing is sent behind it until it lands and
/// settles its reservation.
pub(super) fn reserves(write: &Append) -> bool {
    !matches!(DeadlineEdits::from_append(write), Ok(None))
}

impl Authority {
    /// Reserves the append of the row-deadline edits `writes` carry, arming their new deadlines first. Answers the log
    /// to settle the append on, and the fired slots the edits end (claimed, re-armed or cleared with their row), which
    /// the pool forgets once the append settled ([`ReservedRowDeadlines::settle`]).
    pub(super) async fn reserve_row_deadlines(
        &self, writes: &[Append], records: &[(Lsn, KeeperRecord)],
    ) -> std::result::Result<Option<ReservedRowDeadlines>, AttemptError> {
        let mut decisions = writes.iter().zip(records).filter_map(|(write, (at, record))| {
            DeadlineEdits::from_append(write).transpose().map(|edits| edits.map(|edits| (edits, *at, record.plain_commit)))
        });
        let Some((edits, at, plain_commit)) = decisions.next().transpose().map_err(AttemptError::BeforeAppend)? else { return Ok(None); };
        if writes.len() != 1 { return Err(AttemptError::BeforeAppend(invalid_frame())); }
        let Some(objects) = &self.row_deadline_store else {
            if edits.edits.is_empty() { return Ok(None); }
            return Err(AttemptError::BeforeAppend(timer_unavailable()));
        };
        let seat = self.db_log.seat().ok_or_else(|| AttemptError::BeforeAppend(rtdb_log::no_writer()))?;
        reserve_edits(seat, objects, &self.memory, self.due_reporter.as_ref(), Db(self.db_log.database), edits, at, plain_commit).await
    }
}

/// Reserves the append at `at` of the row-deadline edits `edits` on `seat`'s log head: the removals end every slot on
/// their rows, then the edits arm their deadlines (R12). The append is the record's own, so the roots and the record
/// commit together; the caller settles it once the record landed ([`ReservedRowDeadlines::settle`]).
pub(in crate::multi) async fn reserve_edits(
    seat: &rtdb_log::segment_log::SeatedLog, objects: &rtdb_store::register::RegisterStore,
    memory: &std::sync::Arc<rtdb_budget::memory::MemoryBudget>,
    reporter: Option<&std::sync::Arc<dyn crate::due::DueReporter>>, db: Db, edits: DeadlineEdits, at: Lsn,
    plain_commit: [u8; 32],
) -> std::result::Result<Option<ReservedRowDeadlines>, AttemptError> {
    let log = seat.log.clone();
    let pool = Pool::new(log.db.pool.as_str());
    let index = RowDeadlineIndex::new(objects, memory, &pool, db);
    let mut observed = log.head().await.map_err(|error| AttemptError::BeforeAppend(rtdb_log::log_error(error)))?;
    for _ in 0..8 {
        if observed.value.segment().is_none_or(|segment| segment.id != seat.segment().id) {
            return Err(AttemptError::BeforeAppend(rtdb_log::no_writer()));
        }
        let RowDeadlineHead::Open(roots) = RowDeadlineHead::from_head(&observed)
            .map_err(|error| AttemptError::BeforeAppend(rtdb_log::log_error(error)))? else {
            return Err(AttemptError::BeforeAppend(rtdb_log::no_writer()));
        };
        // The removals end every slot on their rows before the record's own edits, which arm only rows present
        // at the commit.
        let (mut rows, cancelled) = index.removed(roots, &edits.removals).await.map_err(AttemptError::BeforeAppend)?;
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
        if reporter.is_none() && !timers.is_empty() { return Err(AttemptError::BeforeAppend(timer_unavailable())); }
        let (next, ended) = index.stage_rows_ending(roots, rows, edits.transition).await.map_err(AttemptError::BeforeAppend)?;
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
                let ended = ended.iter().map(|fired| RowDeadlineDue {
                    table: fired.row.table.clone(), row_key: fired.row.row_key.clone(), role: fired.role.clone(),
                    at_micros: fired.slot.armed.at_micros, event_id: fired.slot.armed.event_id,
                }).chain(cancelled.iter().map(RowDeadlineDue::from)).collect();
                return Ok(Some(ReservedRowDeadlines { log, db, ended, reporter: reporter.cloned() }));
            }
            Err(WriteError::Definite(Refusal::HeadMoved { current })) => observed = *current,
            Err(error) => return Err(log_failure(error)),
        }
    }
    Err(AttemptError::BeforeAppend(rtdb_log::log_error(Refusal::Busy)))
}

/// A reserved row-deadline append, the fired slots it ends and the armed timers it cancels by removing their row.
pub(in crate::multi) struct ReservedRowDeadlines {
    log: DatabaseLog,
    db: Db,
    ended: Vec<RowDeadlineDue>,
    reporter: Option<std::sync::Arc<dyn crate::due::DueReporter>>,
}

impl ReservedRowDeadlines {
    /// The deadlines this append ends with its record: the fired slots and the armed timers its removals cancel.
    pub(in crate::multi) fn ended(&self) -> &[RowDeadlineDue] { &self.ended }

    /// Settles the written append, then tells the pool which deadlines it ended. The pool forgets them only after the
    /// append settled, so a fired deadline never leaves the pool's fired-unclaimed index while it is still pending. A
    /// failure to forget leaves a spurious entry that the index's readers verify and forget: it is logged, never the
    /// write's error, since the write is durable.
    pub(in crate::multi) async fn settle(self) -> Result<()> {
        settle(&self.log).await?;
        if let Some(reporter) = self.reporter.filter(|_| !self.ended.is_empty())
            && let Err(error) = reporter.row_deadlines_ended(self.db.0, &self.ended).await
        {
            tracing::warn!(code = %error.code, database = %self.db.0,
                "The pool did not forget the fired row deadlines this write ended; its readers forget them");
        }
        Ok(())
    }
}

pub(in crate::multi) async fn settle(log: &DatabaseLog) -> Result<()> {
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
    let code = match refusal {
        SlotRefusal::Limit => crate::errors::ROW_DEADLINE_LIMIT,
        _ => crate::errors::ROW_DEADLINE_EDIT,
    };
    Anomaly::from_code(code, format!("Row deadline mutation {ordinal} was refused: {refusal:?}"))
}

fn log_failure(error: WriteError) -> AttemptError {
    match error {
        WriteError::Definite(_) => AttemptError::BeforeAppend(rtdb_log::write_error(error)),
        WriteError::Unknown(_) => AttemptError::Local(rtdb_log::write_error(error)),
    }
}

fn invalid_frame() -> Anomaly { Anomaly::from_code(crate::errors::ROW_DEADLINE_FRAME, "The row deadline cannot be bound to this Submit") }

fn timer_unavailable() -> Anomaly { Anomaly::from_code(crate::errors::ROW_DEADLINE_TIMER, "The pool has no row-deadline timer sink") }

/// The anomaly of a failed settlement attempt, as a shard's log reports it.
pub(in crate::multi) fn attempt_anomaly(error: AttemptError) -> Anomaly {
    match error {
        AttemptError::BeforeAppend(error) | AttemptError::Local(error) => error,
        AttemptError::SegmentLog(error) => rtdb_log::segment_log::segment_log_error(error),
    }
}

/// The row-deadline slots of a shard's database held in memory, for the memory logs of tests and the simulator: what a
/// log's head annex holds with a Logkeeper database (SHARD-v2 R12). A frame's edits settle in the append that holds it:
/// its removals end every slot on their rows, then its own edits arm and disarm.
#[derive(Default)]
pub(in crate::multi) struct MemoryDeadlines {
    slots: std::sync::Mutex<BTreeMap<(rtdb_value::id::TableRef, Vec<u8>, String), rtdb_log::deadline::row::Armed>>,
}

impl MemoryDeadlines {
    /// Settles `edits` and answers the slots its removals ended, in row and role order.
    pub(in crate::multi) fn settle(&self, edits: &DeadlineEdits) -> Vec<RowDeadlineDue> {
        let mut slots = self.slots.lock().unwrap_or_else(|error| error.into_inner());
        let mut ended = Vec::new();
        slots.retain(|(table, row_key, role), armed| {
            let removed = edits.removals.removes(&RowAddress { table: table.clone(), row_key: row_key.clone() });
            if removed {
                ended.push(RowDeadlineDue {
                    table: table.clone(), row_key: row_key.clone(), role: role.clone(),
                    at_micros: armed.at_micros, event_id: armed.event_id,
                });
            }
            !removed
        });
        for (edit, receipt) in &edits.edits {
            let key = (edit.address.key.table.clone(), edit.address.key.bytes.to_vec(), edit.address.role.clone());
            match receipt.armed {
                Some(armed) => { slots.insert(key, armed); }
                None => { slots.remove(&key); }
            }
        }
        ended
    }

    /// The slots armed now, in row and role order.
    pub(in crate::multi) fn armed(&self) -> Vec<RowDeadlineDue> {
        self.slots.lock().unwrap_or_else(|error| error.into_inner()).iter().map(|((table, row_key, role), armed)| RowDeadlineDue {
            table: table.clone(), row_key: row_key.clone(), role: role.clone(), at_micros: armed.at_micros, event_id: armed.event_id,
        }).collect()
    }
}
