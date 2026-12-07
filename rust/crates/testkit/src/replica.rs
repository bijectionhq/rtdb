
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::mem::size_of;
use std::sync::Arc;

use arrow_array::{ArrayRef, RecordBatch, RecordBatchOptions};
use arrow_buffer::Buffer;
use arrow_schema::Schema;
use bytes::Bytes;
use rtdb_columnar::{EntityIdRef, OwnedBatch};
use rtdb_budget::memory::MemoryBudget;
use rtdb_format::catalog::{DECLARED_COLUMNS, schema_declarations};
use rtdb_format::{event::{EncodedEvent, StoredOperation}, envelope::decode_replica_outcome_attempt, generated::xtdb::log::proto::ResolvedTx};
use rtdb_fold_persisted::live::{StagedWrite, TableWrite};
use rtdb_fold_persisted::live::IndexBatch;
use {
    rtdb_value::{error::{Anomaly, Result}, id::{EntityId, TableRef}, time::{EventOp, Interval}, logical::{LogicalType, ScalarType, TimeUnit}, ordered::StructFields, timestamp::Timestamp, position::{TransactionKey, TxId}, value::Value},
    rtdb_keys::lineage::LineageKeys,
    rtdb_budget::position::SourcePosition,
};
use rtdb_format::{PlacedAttempt, ipc::OwnedStream};

const PLACED_ATTEMPT_OUTCOME_TABLE: &str = "placed_attempt_outcomes";

const RECEIPT_WINDOW_MICROS: i64 = 3_600_000_000;
use rtdb_tx::transaction_result::{RetainedAnomaly, TransactionResult};
use crate::placed_attempt::PlacedTerminal;

const ADOPTED_HISTORY_METADATA: &str = "rtdb:adopted-history";


const MAX_RETIRED_OUTCOMES: usize = 128;

pub struct ReplayedTransaction {
    pub writes: StagedWrite,
    pub result: TransactionResult,
    pub source_position: SourcePosition,
    pub placed_attempt: Option<PlacedAttempt>,
}

/// Decodes the complete transaction for atomic application by the caller, checking its iids under `lineage_keys`, the key
/// of the database it applies to.
pub fn decode_replica(
    message: &ResolvedTx, predecessor: Option<TransactionKey>, memory: &Arc<MemoryBudget>, lineage_keys: &LineageKeys,
) -> Result<ReplayedTransaction> {
    let source_position = message.src_msg_id.map(SourcePosition)
        .ok_or_else(|| invalid("Resolved transaction does not record its source position"))?;
    let direct = message.checked_direct_placed_admission()?;
    if let Some(wire) = message.placed_slot_terminal.as_deref() {
        let terminal = PlacedTerminal::decode(wire)?;
        if message.placed_attempt.is_none() || (terminal.fenced && (
            message.committed != Some(false) || message.acceptance_stage.is_some()
            || message.external_source_token.is_some()
            || message.table_data.keys().any(|table| table != "xt/txs" && table != "xt/placed_attempt_outcomes")
        )) {
            return Err(invalid("A placed receiver fence cannot publish effects"));
        }
    }
    let placed = if let Some(placed) = message.placed_attempt.as_deref() {
        let attempt = decode_replica_outcome_attempt(placed).map_err(|_| invalid("Invalid placed attempt identity"))?;
        let position = Some(attempt.position().0);
        if message.src_msg_id != position || message.tx_id.is_none() || message.committed.is_none()
            || !message.table_data.contains_key(&format!("xt/{PLACED_ATTEMPT_OUTCOME_TABLE}"))
        {
            return Err(invalid("Placed attempt and transaction outcome disagree"));
        }
        Some(attempt)
    } else {
        if message.table_data.contains_key(&format!("xt/{PLACED_ATTEMPT_OUTCOME_TABLE}")) {
            return Err(invalid("Outcome table has no placed attempt authority"));
        }
        None
    };
    let key = TransactionKey { tx_id: TxId(message.tx_id.unwrap_or_default()), system_time: Timestamp(message.system_time_micros.unwrap_or_default()) };
    let result = if message.committed.unwrap_or_default() {
        TransactionResult::Committed { tx_key: key }
    } else {
        let error = message.error.as_deref().filter(|error| !error.is_empty()).map(|error| decode_error(error, memory)).transpose()?;
        TransactionResult::Aborted { tx_key: key, error }
    };
    let mut tables = BTreeMap::new();
    for (name, bytes) in &message.table_data {
        let (schema, physical_name) = name.split_once('/').ok_or_else(|| invalid("Replica table must use schema/table"))?;
        if schema.is_empty() || physical_name.is_empty() || physical_name.contains('/') { return Err(invalid("Invalid replica table name")); }
        let table = TableRef::new(schema, physical_name);
        if TableRef::retired_owned_schema(schema) {
            return Err(invalid("Resolved transaction targets a retired owned relation"));
        }
        let pages = decode_pages(bytes, memory)?;
        if pages.len() != 1 { return Err(invalid("Resolved transaction table must contain exactly one record batch")); }
        let page = pages.into_iter().next().ok_or_else(|| invalid("Replica table has no batch"))?;
        let schema = page.batch().schema_ref();
        if schema.metadata().contains_key(ADOPTED_HISTORY_METADATA) {
            return Err(invalid("Resolved transaction uses retired history adoption"));
        }
        let declarations = schema_declarations(schema)?;
        if !declarations.is_empty() && message.committed != Some(true) {
            return Err(invalid("An uncommitted transaction cannot declare columns"));
        }
        let batch = IndexBatch::from_owned(strip_replay_metadata(page)?)?;
        if batch.view().has_entity_keys() {
            return Err(invalid("Resolved transaction uses the retired owned entity-key layout"));
        }
        let write = TableWrite::new(StructFields::new(), Some(batch)).with_declarations(declarations);
        tables.insert(table, write);
    }
    let receipt_time = checked_result_clock(&tables, key, direct.as_ref().map(|admission| admission.submitted_at), lineage_keys)?;
    let direct_receipt_time = receipt_time.filter(|_| direct.is_some());
    if let Some(attempt) = placed {
        check_placed_outcome(&tables, attempt, direct_receipt_time, &result, memory, lineage_keys)?;
    }
    Ok(ReplayedTransaction { writes: StagedWrite::new(key, predecessor, tables)?, result, source_position, placed_attempt: placed })
}

fn decode_pages(bytes: &Bytes, memory: &Arc<MemoryBudget>) -> Result<Vec<OwnedBatch>> {
    Ok(OwnedStream::read_buffer(Buffer::from(bytes.clone()), memory)?.into_pages())
}

fn strip_replay_metadata(page: OwnedBatch) -> Result<OwnedBatch> {
    let batch = page.batch();
    let schema = batch.schema_ref();
    let removed = usize::from(schema.metadata().contains_key(DECLARED_COLUMNS));
    if removed == 0 { return Ok(page); }

    let retained = schema.metadata().iter().filter(|(key, _)| {
        key.as_str() != DECLARED_COLUMNS
    });
    let overflow = || invalid("Replica schema metadata exceeds addressable memory");
    let descriptors = batch.num_columns().checked_mul(2 * size_of::<ArrayRef>())
        .and_then(|bytes| bytes.checked_add(2 * size_of::<RecordBatch>() + size_of::<Schema>() + 128))
        .ok_or_else(overflow)?;
    let entry_bound = 4 * (size_of::<(String, String)>() + 1);
    let bytes = retained.clone().try_fold(descriptors, |bytes, (key, value)| {
        bytes.checked_add(entry_bound)
            .and_then(|bytes| bytes.checked_add(key.len()))
            .and_then(|bytes| bytes.checked_add(value.len()))
            .ok_or_else(overflow)
    })?;
    let reservation = page.reservation().budget().reserve(bytes)?;
    let mut metadata = HashMap::with_capacity(schema.metadata().len() - removed);
    metadata.extend(retained.map(|(key, value)| (key.clone(), value.clone())));
    let schema = Arc::new(Schema::new_with_metadata(schema.fields().clone(), metadata));
    let options = RecordBatchOptions::new().with_row_count(Some(batch.num_rows()));
    let rows = RecordBatch::try_new_with_options(schema, batch.columns().to_vec(), &options)
        .map_err(|error| invalid(error.to_string()))?;
    Ok(page.with_retained_buffers(rows).with_schema_reservation(reservation))
}



fn checked_result_clock(
    tables: &BTreeMap<TableRef, TableWrite>, key: TransactionKey, submitted_at: Option<Timestamp>, lineage_keys: &LineageKeys,
) -> Result<Option<Timestamp>> {
    let mismatch = || invalid("The transaction result has no canonical receipt clock");
    let Some(result) = tables.get(&TableRef::new("xt", "txs")) else {
        return if submitted_at.is_none() { Ok(None) } else { Err(mismatch()) };
    };
    let batch = result.batch()
        .filter(|batch| batch.len() == 1).ok_or_else(mismatch)?;
    let row = batch.view().borrow_event(0)?;
    let ty = LogicalType::Scalar(ScalarType::Timestamp { unit: TimeUnit::Microsecond, timezone: Some("UTC".into()) });
    let clock = |column| match row.put_cell(column, &ty)?.as_ref() {
        Value::Timestamp { value, unit: TimeUnit::Microsecond, .. } => Ok(Timestamp(*value)),
        _ => Err(mismatch()),
    };
    if let Some(submitted_at) = submitted_at {
        let header = row.header();
        let identity = EntityIdRef::Integer(key.tx_id.0);
        if header.op != EventOp::Put || !header.written_in(key) || header.commit_position != 0
            || header.iid != identity.iid_in(&lineage_keys.table(&TableRef::new("xt", "txs"))) || row.put_identity()? != Some(identity)
            || clock("source_log_time")? != submitted_at
        {
            return Err(invalid("A direct placed admission differs from its transaction clocks"));
        }
    }
    Ok(Some(clock("receipt_time")?))
}

fn check_placed_outcome(
    tables: &BTreeMap<TableRef, TableWrite>, attempt: PlacedAttempt,
    direct_receipt_time: Option<Timestamp>, result: &TransactionResult, memory: &Arc<MemoryBudget>, lineage_keys: &LineageKeys,
) -> Result<()> {
    let key = result.tx_key();
    let mismatch = || invalid("Resolved transaction differs from its ordered placed attempt");
    let outcome = tables
        .get(&TableRef::new("xt", PLACED_ATTEMPT_OUTCOME_TABLE))
        .and_then(TableWrite::batch)
        .filter(|batch| (1..=MAX_RETIRED_OUTCOMES + 1).contains(&batch.len()))
        .ok_or_else(mismatch)?;
    let _decode = memory.reserve(
        outcome
            .arrow()
            .get_array_memory_size()
            .checked_mul(4)
            .and_then(|bytes| bytes.checked_add(8192))
            .ok_or_else(mismatch)?,
    )?;
    let mut proof = None;
    let mut retired = BTreeSet::new();
    let expected = lineage_keys.table(&TableRef::new("xt", PLACED_ATTEMPT_OUTCOME_TABLE)).of(&Value::Utf8(attempt.outcome_key()).entity_id()?);
    for row in 0..outcome.len() {
        let header = outcome.header(row)?;
        if !header.written_in(key) || header.commit_position != 0 { return Err(mismatch()); }
        if header.op == EventOp::Erase
            && header.valid_time == Interval::ALL && header.iid != expected && retired.insert(header.iid)
        {
            continue;
        }
        if header.op != EventOp::Put || header.iid != expected || proof.is_some()
            || direct_receipt_time.is_some_and(|receipt_time| {
                header.valid_time.lower() != receipt_time
                    || header.valid_time.upper() != Timestamp(receipt_time.0.saturating_add(RECEIPT_WINDOW_MICROS))
            })
        {
            return Err(mismatch());
        }
        let event = outcome.view().read_event(row)?;
        let StoredOperation::Put(row) = event.operation else { return Err(mismatch()); };
        proof = Some(row);
    }
    let proof = proof.ok_or_else(mismatch)?;
    if !matches!(proof.get("_id"), Some(Value::Utf8(id)) if id == &attempt.outcome_key())
        || proof.get("committed") != Some(&Value::Bool(result.committed()))
        || proof.get("tx_id") != Some(&Value::I64(key.tx_id.0))
        || !matches!(proof.get("tx_system_time"), Some(Value::Timestamp { value, unit: rtdb_value::logical::TimeUnit::Microsecond, .. }) if *value == key.system_time.0)
    {
        return Err(mismatch());
    }
    Ok(())
}



fn decode_error(bytes: &[u8], memory: &Arc<MemoryBudget>) -> Result<RetainedAnomaly> {
    let _reservation = memory.reserve(bytes.len().checked_mul(64).and_then(|bytes| bytes.checked_add(4096)).ok_or_else(|| invalid("Error allocation overflow"))?)?;
    RetainedAnomaly::from_json(bytes, memory)
}
fn invalid(message: impl Into<String>) -> Anomaly { Anomaly::fault("rtdb.tx/invalid-replica-transaction", message) }

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_format::ipc::funded as ipc;
    use rtdb_format::event::StoredEvent;
    use rtdb_format::batch::owned_event_batch;
    use rtdb_fold_persisted::PartitionState;
    use rtdb_fold_persisted::live::TransactionBuffer;
    use rtdb_value::id::{EntityId, Iid};

    #[test]
    fn a_replica_targeting_a_retired_owned_relation_is_refused() {
        let retired = ResolvedTx {
            src_msg_id: Some(1),
            table_data: [("rtdb_owned_v1/old_relation".into(), Bytes::new())].into_iter().collect(),
            ..Default::default()
        };
        let memory = MemoryBudget::new(1 << 20);
        let refused = decode_replica(&retired, None, &memory, &crate::keys::lineage_keys()).err().unwrap();
        assert_eq!(refused.code, "rtdb.tx/invalid-replica-transaction");
        assert_eq!(refused.message.as_deref(), Some("Resolved transaction targets a retired owned relation"));
    }

    #[test]
    fn a_replica_preserves_only_explicit_declarations_as_provenance() -> Result<()> {
        let memory = MemoryBudget::new(1 << 24);
        let state = PartitionState::empty(Default::default(), crate::keys::lineage_keys())?;
        let table = TableRef::new("public", "orders");
        let key = TransactionKey { tx_id: TxId(1), system_time: Timestamp(10) };
        let mut transaction = TransactionBuffer::new(state.snapshot(), key, Arc::clone(&memory))?;
        transaction.declare_table(table.clone(), ["declared".to_owned()])?;
        transaction.record_sql_declaration(&table, &[("declared".into(), rtdb_value::logical::LogicalType::Scalar(rtdb_value::logical::ScalarType::Utf8))])?;
        transaction.put(table.clone(), StructFields::from([
            ("_id".into(), Value::Utf8("one".into())),
            ("row_only".into(), Value::I64(7)),
        ]), Interval::ALL)?;
        let staged = transaction.stage()?;
        let write = &staged.tables()[&table];
        let batch = write.batch().unwrap().arrow();
        let schema = rtdb_format::catalog::schema_with_declarations(batch.schema_ref().as_ref().clone(), write.declared_columns())?;
        let batch = batch.clone().with_schema(Arc::new(schema)).unwrap();
        let bytes = ipc::encode(batch.schema_ref(), [&batch], &memory)?;
        let mut frame = ResolvedTx {
            tx_id: Some(key.tx_id.0),
            src_msg_id: Some(key.tx_id.0),
            system_time_micros: Some(key.system_time.0),
            committed: Some(true),
            ..Default::default()
        };
        frame.table_data.insert(table.schema_and_table(), bytes.into_bytes());
        let replayed = decode_replica(&frame, None, &memory, &crate::keys::lineage_keys())?;
        let replayed_batch = replayed.writes.tables()[&table].batch().unwrap();
        assert!(!replayed_batch.arrow().schema_ref().metadata().contains_key(DECLARED_COLUMNS));
        state.apply(&replayed.writes)?;
        let snapshot = state.snapshot();
        assert!(snapshot.column_types(&table).contains_key("row_only"));
        assert_eq!(&snapshot.declared_columns(&table), write.declared_columns());
        Ok(())
    }

    #[test]
    fn replay_metadata_stripping_retains_decoded_arrays_and_their_charge() -> Result<()> {
        let memory = MemoryBudget::new(1 << 24);
        let event = StoredEvent {
            position: None, origin: None, commit_position: 0, entity_key: None,
            iid: Iid([1; 16]), system_from: Timestamp(10), valid_time: Interval::ALL,
            operation: StoredOperation::Delete, recency: None,
        };
        let page = owned_event_batch(&[event], None, false, &memory)?;
        let retained_metadata = HashMap::from([("retained".to_owned(), "value".to_owned())]);
        let mut metadata = retained_metadata.clone();
        metadata.insert(DECLARED_COLUMNS.into(), "{}".into());
        let source = page.batch();
        let schema = Schema::new_with_metadata(source.schema_ref().fields().clone(), metadata);
        let source = source.clone().with_schema(Arc::new(schema)).unwrap();
        let bytes = ipc::encode(source.schema_ref(), [&source], &memory)?.into_bytes();

        let replay_memory = MemoryBudget::new(memory.limit_bytes());
        let decoded = decode_pages(&bytes, &replay_memory)?.pop().unwrap();
        let arrays = decoded.batch().columns().to_vec();
        let fields = decoded.batch().schema_ref().fields().clone();
        let decoded_bytes = replay_memory.used_bytes();
        let batch = IndexBatch::from_owned(strip_replay_metadata(decoded)?)?;
        assert_eq!(batch.len(), 1);
        assert_eq!(batch.arrow().schema_ref().metadata(), &retained_metadata);
        assert_eq!(batch.arrow().schema_ref().fields(), &fields);
        assert!(batch.arrow().columns().iter().zip(&arrays).all(|(after, before)| Arc::ptr_eq(after, before)));
        assert!(replay_memory.used_bytes() > decoded_bytes + IndexBatch::header_bytes(1)?);

        drop(fields);
        drop(batch);
        assert_eq!(replay_memory.used_bytes(), decoded_bytes);
        drop(arrays);
        assert_eq!(replay_memory.used_bytes(), 0);
        Ok(())
    }



}
