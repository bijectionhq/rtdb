use std::{collections::{BTreeMap, BTreeSet}, sync::Arc};

use arrow_array::Array;
use rtdb_value::transit_value::TransitValue as T;
use rtdb_query::QueryCursor;
use rtdb_tx::{ArrowDocumentWrite, TxOp, source::Operation};
use rtdb_value::{error::{Anomaly, AnomalyCategory, Result}, time::{EventHeader, EventOp, Interval}, id::{Iid, TableRef}, timestamp::Timestamp, transit_value::AnomalyTransitContext};

use super::{
    check_table, interval, mutation_encoding::{OutputColumn, mutation_column}, overflow,
    transaction_reads::TransactionReads, transaction_writes::TransactionWrites,
};

#[derive(Clone, Copy)]
pub(super) enum DocumentWrite { Insert, Put }

pub(super) struct TransactionDocuments<'t, 'a> {
    writes: &'t mut TransactionWrites<'a>,
    reads: &'t TransactionReads<'a>,
}

impl<'t, 'a> TransactionDocuments<'t, 'a> {
    pub(super) fn new(writes: &'t mut TransactionWrites<'a>, reads: &'t TransactionReads<'a>) -> Self {
        Self { writes, reads }
    }

    pub(super) async fn put_documents(
        &mut self, table: &TableRef, documents: &rtdb_tx::Documents, from: Option<Timestamp>, to: Option<Timestamp>,
        write: DocumentWrite,
    ) -> Result<()> {
        check_table(table)?;
        let documents = rtdb_tx::source::owned_row_documents(documents, &self.reads.context.memory)?;
        self.put_arrow_documents(table, &documents, from, to, matches!(write, DocumentWrite::Insert)).await
    }

    pub(super) async fn put_arrow_documents(&mut self, table: &TableRef, documents: &rtdb_tx::ArrowDocuments, from: Option<Timestamp>, to: Option<Timestamp>, create_only: bool) -> Result<()> {
        let array = documents.array();
        let memory = Arc::clone(&self.reads.context.memory);
        let header_bytes = rtdb_fold_persisted::live::IndexBatch::header_bytes(array.len())?;
        let fields = array.fields().len();
        let column_bytes = fields.checked_mul(
            2 * (std::mem::size_of::<arrow_schema::FieldRef>() + std::mem::size_of::<arrow_array::ArrayRef>()),
        ).ok_or_else(overflow)?;
        let bytes = header_bytes.checked_add(column_bytes).and_then(|bytes| bytes.checked_add(4096)).ok_or_else(overflow)?;
        let _scratch = memory.reserve(bytes)?;
        let id = documents.id_reader()?;
        let endpoint = |name: &str| -> Result<_> {
            array.fields().iter().enumerate()
                .find(|(_, field)| field.name() == name && field.data_type() != &arrow_schema::DataType::Null)
                .map(|(index, field)| OutputColumn::new(field, array.column(index).as_ref()))
                .transpose()
        };
        let row_from = endpoint("_valid_from")?;
        let row_to = endpoint("_valid_to")?;
        let row_time = |column: &Option<OutputColumn<'_>>, row: usize, default| {
            match column { Some(column) => column.time(row, default), None => Ok(default) }
        };
        let system_from = self.writes.tx_key().system_time;
        let rows = self.writes.row_iids(table);
        let header = |row| {
            let iid = documents.with_entity_id(row, id.as_ref(), &memory,
                |id| super::transaction_writes::document_iid(&rows, id, |column| documents.value_at(row, column, &memory)))??;
            let valid_time = interval(row_time(&row_from, row, from.unwrap_or(system_from))?, row_time(&row_to, row, to.unwrap_or(Timestamp::MAX))?)?;
            Ok(EventHeader { position: None, commit_position: 0, iid, system_from, valid_time, op: EventOp::Put })
        };
        let (fields, columns): (Vec<_>, Vec<_>) = array.fields().iter().zip(array.columns())
            .filter(|(field, _)| !matches!(field.name().as_str(), "_valid_from" | "_valid_to"))
            .map(|(field, column)| (Arc::clone(field), Arc::clone(column))).unzip();
        let content = rtdb_columnar::build_struct_array(fields.into(), &columns, array.len(), None)?;
        if create_only {
            // A header error is left to the ordered replay, which reports it after any earlier row's conflict.
            if array.len() > 1
                && let Ok(headers) = (0..array.len()).map(header).collect::<Result<Vec<_>>>()
                && self.insert_batch_is_absent(table, &headers).await?
            {
                return self.writes.buffer.append_put_documents(table, content, headers, documents.source_bytes());
            }
            // Replay in order when the group conflicts, so a later conflict cannot mask an earlier failure.
            for row in 0..array.len() {
                let event = header(row)?;
                if let Some(cursor) = self.reads.scan_insert_intervals(&self.writes, table, [event.iid].into(), event.valid_time, &["_iid"]).await? {
                    require_empty_insert(cursor).await?;
                }
                self.writes.buffer.append_put_documents(table, content.slice(row, 1), vec![event], documents.source_bytes())?;
            }
            return Ok(());
        }
        let headers = (0..array.len()).map(header).collect::<Result<Vec<_>>>()?;
        self.writes.buffer.append_put_documents(table, content, headers, documents.source_bytes())
    }

    async fn insert_batch_is_absent(&self, table: &TableRef, headers: &[EventHeader]) -> Result<bool> {
        let _scratch = self.reads.context.memory.reserve(headers.len().checked_mul(96).ok_or_else(overflow)?)?;
        let mut intervals = BTreeMap::<(Iid, Timestamp), Timestamp>::new();
        let mut iids = BTreeSet::new();
        let mut lower = Timestamp::MAX;
        let mut upper = Timestamp::MIN;
        for header in headers {
            let valid = header.valid_time;
            if insert_interval_overlaps(&intervals, header.iid, valid) { return Ok(false); }
            intervals.insert((header.iid, valid.lower()), valid.upper());
            iids.insert(header.iid);
            lower = lower.min(valid.lower());
            upper = upper.max(valid.upper());
        }
        let Some(mut cursor) = self.reads.scan_insert_intervals(&self.writes, table, iids, Interval::new(lower, upper)?, &["_iid", "_valid_from", "_valid_to"]).await? else { return Ok(true); };
        while let Some(batch) = cursor.next_batch().await? {
            let batch = batch.batch();
            let iids = mutation_column(batch, "_iid")?;
            let from = mutation_column(batch, "_valid_from")?;
            let to = mutation_column(batch, "_valid_to")?;
            for row in 0..batch.num_rows() {
                let valid = Interval::new(from.time(row, Timestamp::MIN)?, to.time(row, Timestamp::MAX)?)?;
                if insert_interval_overlaps(&intervals, iids.iid(row)?, valid) { return Ok(false); }
            }
        }
        Ok(true)
    }
}

async fn require_empty_insert(mut cursor: QueryCursor) -> Result<()> {
    while let Some(batch) = cursor.next_batch().await? {
        if batch.batch().num_rows() != 0 {
            return Err(insert_exists());
        }
    }
    Ok(())
}

fn insert_interval_overlaps(intervals: &BTreeMap<(Iid, Timestamp), Timestamp>, iid: Iid, valid: Interval) -> bool {
    intervals.range((iid, Timestamp::MIN)..(iid, valid.upper())).next_back()
        .is_some_and(|(_, end)| *end > valid.lower())
}

fn insert_exists() -> Anomaly {
    Anomaly::new(AnomalyCategory::Conflict, "rtdb.tx/exists", "Insert overlaps an existing document")
}

pub(super) fn validate_document_operation(operation: &Operation) -> Result<()> {
    let put_columns = &["_id", "_fn", "_valid_from", "_valid_to"][..];
    let (table, columns, verb, permitted) = match operation {
        Operation::Public(TxOp::InsertDocs { table, documents, .. }) =>
            (table, documents.columns(), "insert", put_columns),
        Operation::Public(TxOp::WriteArrowDocs { table, documents, write: ArrowDocumentWrite::Insert, .. }) =>
            (table, documents.columns(), "insert", put_columns),
        Operation::Public(TxOp::PutDocs { table, documents, .. }) =>
            (table, documents.columns(), "put", put_columns),
        Operation::Public(TxOp::PutArrowDocs { table, documents } | TxOp::WriteArrowDocs { table, documents, write: ArrowDocumentWrite::Put, .. }) =>
            (table, documents.columns(), "put", put_columns),
        Operation::Public(TxOp::PatchDocs { table, documents, .. }) =>
            (table, documents.columns(), "patch", &["_id", "_fn"][..]),
        Operation::Public(TxOp::WriteArrowDocs { table, documents, write: ArrowDocumentWrite::Patch, .. }) =>
            (table, documents.columns(), "patch", &["_id", "_fn"][..]),
        _ => return Ok(()),
    };
    check_table(table)?;
    validate_document_columns(table, columns, verb, permitted)
}

fn validate_document_columns(table: &TableRef, columns: &[String], verb: &str, permitted: &[&str]) -> Result<()> {
    let forbidden: Vec<_> = columns.iter().map(String::as_str)
        .filter(|name| name.starts_with('_') && !permitted.contains(name)).collect();
    if forbidden.is_empty() { return Ok(()); }
    Err(Anomaly::incorrect("xtdb/forbidden-columns", format!("Cannot {verb} documents with columns: [{}]", forbidden.join(", ")))
        .with_transit_context("table", &T::table_ref(table))?
        .with_context("forbidden-cols", serde_json::json!(forbidden)))
}
