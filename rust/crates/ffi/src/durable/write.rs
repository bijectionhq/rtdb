//! A write under construction, its commit, and what became of it.
#![forbid(unsafe_code)]

use std::sync::Arc;
use arrow_array::{RecordBatch, StructArray};
use arrow_schema::Schema;
use parking_lot::Mutex;
use prost::Message as _;
use rtdb_adapter_api::{data::v1 as data, typed};
use rtdb_budget::memory::MemoryReservation;
use rtdb_embedded::{Decided, EmbeddedDatabase, SubmitError};
use rtdb_format::ipc::funded::RetainedBytes;
use rtdb_typed::{
    judge::judge_step::RetryRoute, purge::ErasureState,
    submit::{ColumnarSubmitBatch, EraseUnits, Evidence, Mutation, Refusal, Submit},
};
use rtdb_value::{coord::LogId, labels::DecisionVisibility, timestamp::Timestamp};
use crate::{errors, fault::{Answer, Fault, Status}, handles::{Handle, NativeBytes, Room}, wire::{self, receipt::Outcome}};
use super::{Durable, OWNER, malformed, storage};

struct Draft {
    request: Submit,
    /// The first commit fixes the request: a retry says the same thing or is refused.
    sealed: bool,
    charge: Vec<Arc<MemoryReservation>>,
}

pub(crate) struct Write { durable: Arc<Durable>, draft: Mutex<Option<Draft>> }

impl Write {
    pub(crate) fn open(durable: Arc<Durable>, bytes: &[u8]) -> Answer<Arc<Self>> {
        durable.reads(|_| Ok(()))?;
        let charge = durable.memory().reserve(crate::add(crate::mul(bytes.len(), 4)?, 1024)?)?;
        let request = wire::WriteRequest::decode(bytes).map_err(malformed)?;
        let request = Submit {
            database_id: LogId::of(durable.id).bytes(),
            retry_key: typed::retry_key_from_wire(request.retry_key.as_ref()).map_err(malformed)?,
            guards: request.guards.iter().map(typed::guard).collect::<Result<_, _>>().map_err(malformed)?,
            ops: Vec::new(), alternative: None, within: None, fence_lineage: None, blinding: None,
        };
        Ok(Arc::new(Self { durable, draft: Mutex::new(Some(Draft { request, sealed: false, charge: vec![charge] })) }))
    }
    pub(crate) fn durable(&self) -> &Arc<Durable> { &self.durable }
    pub(crate) fn close(&self) { self.draft.lock().take(); }

    fn change_draft(&self, add: impl FnOnce(&mut Draft) -> Answer<()>) -> Answer<()> {
        self.durable.standing().check()?;
        let mut draft = self.draft.lock();
        let draft = draft.as_mut().ok_or_else(crate::closed)?;
        if draft.sealed { return Err(Fault::refused(errors::WRITE_SEALED, "The write was committed or settled, and takes no more changes")); }
        add(draft)
    }

    pub(crate) fn change(&self, bytes: &[u8]) -> Answer<()> {
        self.change_draft(|draft| {
            let charge = self.durable.memory().reserve(crate::add(crate::mul(bytes.len(), 4)?, 1024)?)?;
            let change = wire::Change::decode(bytes).map_err(malformed)?;
            draft.request.ops.push(mutation(change)?);
            draft.charge.push(charge);
            Ok(())
        })
    }

    /// Puts every row of `rows` or none.
    pub(crate) fn rows(&self, table: &str, schema: &Schema, rows: StructArray) -> Answer<()> {
        self.change_draft(|draft| {
            let (space, name) = table.split_once('.').ok_or_else(|| crate::invalid("A table is named app.<name>"))?;
            let table = typed::table(Some(&data::Table { schema: space.to_owned(), name: name.to_owned() })).map_err(malformed)?;
            let rows = ColumnarSubmitBatch::from_batches(schema, vec![RecordBatch::from(rows)]).map_err(malformed)?;
            let bytes = (0..rows.len()).try_fold(1024, |sum, row| {
                crate::add(sum, crate::add(rows.row_charged_bytes(row).unwrap_or(0), 512)?)
            })?;
            let charge = self.durable.memory().reserve(bytes)?;
            let puts = (0..rows.len()).map(|row| Ok(Mutation::Put { table: table.clone(), row: rows.put_row(row)? }))
                .collect::<Result<Vec<_>, &'static str>>().map_err(malformed)?;
            draft.request.ops.extend(puts);
            draft.charge.push(charge);
            Ok(())
        })
    }

    /// Decides the request, once however often it is called, and gives the handle of its receipt.
    pub(crate) fn commit(&self) -> Answer<u64> { self.receive(|durable, database, request| submit(durable, database, request)) }

    /// Tells what became of a request that an earlier opening may have decided. It decides nothing.
    pub(crate) fn settle(&self) -> Answer<u64> {
        self.receive(|durable, database, request| {
            let route = database.snapshot().map_err(|error| storage(&error))?.retry_route(OWNER, &request.retry_key, None);
            match route {
                RetryRoute::Fresh => Ok(ended(Outcome::Excluded)),
                RetryRoute::Expired => Ok(ended(Outcome::HistoryEnded)),
                // The database has the answer, and compares the request with the one that it answered.
                RetryRoute::Retained => match submit(durable, database, request) {
                    Err(fault) if lapsed(&fault) => Ok(ended(Outcome::HistoryEnded)),
                    answer => answer,
                },
            }
        })
    }

    fn receive(&self, decide: impl FnOnce(&Durable, &mut EmbeddedDatabase, &Submit) -> Answer<wire::Receipt>) -> Answer<u64> {
        let mut draft = self.draft.lock();
        let draft = draft.as_mut().ok_or_else(crate::closed)?;
        // Everything that the receipt needs is there before the decision. None is lost for want of room.
        let erases = draft.request.ops.iter().filter(|op| matches!(op, Mutation::Erase(_))).count();
        let memory = self.durable.memory();
        let reservation = memory.reserve(crate::add(1024, crate::mul(erases, 64)?)?)?;
        let room = Room::take(memory)?;
        draft.sealed = true;
        let key = &draft.request.retry_key;
        let answer = self.durable.writes(|database| {
            let receipt = decide(&self.durable, database, &draft.request)?;
            let kept = RetainedBytes::with_reservation(receipt.encode_to_vec(), reservation).and_then(|value| {
                room.fill(Handle::Bytes(Arc::new(NativeBytes {
                    value, memory: Arc::clone(memory), standing: Arc::clone(self.durable.standing()),
                })))
            });
            kept.map_err(|error| Fault::unknown(errors::COMMIT_UNKNOWN, format!("The write was decided and its receipt was lost: {error}")))
        });
        answer.map_err(|fault| if fault.status == Status::Unknown { fault.settled_by(key) } else { fault })
    }
}

fn ended(outcome: Outcome) -> wire::Receipt { wire::Receipt { outcome: outcome.into(), ..Default::default() } }

fn lapsed(fault: &Fault) -> bool {
    let reason = fault.detail.as_ref().and_then(|detail| detail.refusal.as_ref()).and_then(|refusal| refusal.reason.as_ref());
    matches!(reason, Some(data::refusal::Reason::KeyExpired(_)))
}

fn submit(durable: &Durable, database: &mut EmbeddedDatabase, request: &Submit) -> Answer<wire::Receipt> {
    let Decided { outcome, interrupted } = database.submit(request, OWNER, &DecisionVisibility::unrestricted()).map_err(|error| match error {
        SubmitError::Reserved => Fault::from(crate::invalid("The write names a table that the database keeps for itself")),
        SubmitError::TooLarge => Fault::refused(errors::DATABASE_FULL, "The database has no room for the write under its allocation limit"),
        SubmitError::Refused(reason) => Fault::failed(errors::STORAGE, format!("The log refused the write: {reason}")),
        SubmitError::Unknown(_) | SubmitError::DeclaredLoss(_) | SubmitError::Withheld { .. } | SubmitError::Storage(_) => {
            Fault::unknown(errors::COMMIT_UNKNOWN, format!("Nobody knows whether the write is durable: {error}"))
        }
    })?;
    match outcome {
        Ok(Evidence::Applied { head, erasures, .. }) => {
            let owed = |id: &[u8; 16]| !matches!(database.erase_status(id), Ok(Ok(state)) if !matches!(state, ErasureState::Pending { .. }));
            Ok(wire::Receipt {
                outcome: Outcome::Applied.into(),
                cut: Some(typed::submit_cut_to_wire(durable.id, head)),
                erase_pending: interrupted.is_some() || erasures.iter().any(owed),
                erasures: erasures.iter().map(|id| id.to_vec()).collect(),
            })
        }
        Ok(Evidence::Refused(refusal) | Evidence::Unrecorded(refusal)) | Err(refusal) => {
            let fault = Fault::judged(durable.id, &refusal);
            Err(match refusal.site_and_cause().1 {
                // The stored history is the cause, and not the request.
                Refusal::StoredContradiction { .. } | Refusal::HistoryRegressed { .. } | Refusal::EvidenceUnavailable => {
                    Fault { status: Status::Failed, ..fault }
                }
                _ => fault,
            })
        }
        Ok(Evidence::Validated { .. }) => Err(Fault::failed(errors::STORAGE, "The database judged the write and did not commit it")),
    }
}

fn mutation(change: wire::Change) -> Answer<Mutation> {
    use wire::change::Change;
    let digest = |bytes: &[u8]| <[u8; 32]>::try_from(bytes).map_err(|_| crate::invalid("A permit digest is 32 bytes"));
    Ok(match change.change.ok_or_else(|| crate::invalid("The change is empty"))? {
        Change::Define(def) => {
            let typed::DecodedDefinition { def, visibility, uncovered_fields } = typed::definition(&def).map_err(malformed)?;
            match visibility {
                visibility if !uncovered_fields.is_empty() => Mutation::DefineWithCoverage { def, visibility, uncovered_fields },
                Some(visibility) => Mutation::DefineGoverned { def, visibility },
                None => Mutation::Define(def),
            }
        }
        Change::DropTable(drop) => Mutation::DropTable {
            table: typed::table(drop.table.as_ref()).map_err(malformed)?, permit: digest(&drop.permit_digest)?,
        },
        Change::DeleteRow(delete) => {
            let row = delete.row.ok_or_else(|| crate::invalid("The delete names no row"))?;
            Mutation::Delete {
                table: typed::table(row.table.as_ref()).map_err(malformed)?, place: row.place.to_vec(), id: row.id.to_vec(),
                units: delete.units.iter().map(|unit| unit.to_vec()).collect(),
            }
        }
        Change::Erase(erase) => {
            erase.whole().map_err(|_| crate::invalid("The erase does not count its lists, or counts them wrongly"))?;
            match &erase.spared {
                Some(data::erase_units::Spared::NoHold(_)) => {}
                Some(data::erase_units::Spared::Hold(_)) => return Err(unsupported("An embedded database keeps no legal holds")),
                None => return Err(crate::invalid("The erase says neither which hold it spares nor that there is none").into()),
            }
            if !erase.generation_units.is_empty() { return Err(unsupported("An embedded database erases by unit and not by generation")); }
            Mutation::Erase(EraseUnits {
                units: erase.units.iter().map(|unit| unit.to_vec()).collect(), permit: digest(&erase.permit_digest)?, hold: None,
                requested_at: erase.requested_micros.map(Timestamp),
            })
        }
    })
}

fn unsupported(message: &'static str) -> Fault { Fault::refused(errors::UNSUPPORTED, message) }
