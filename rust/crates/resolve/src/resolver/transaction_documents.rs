#[path = "transaction_documents_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod transaction_documents_step;
use transaction_documents_step as step;

use std::{collections::{BTreeMap, BTreeSet}, sync::Arc};

use arrow_array::Array;
use rtdb_query::QueryCursor;
use rtdb_tx_contract::values::ArrowDocumentWrite;
use rtdb_storage_encoding::{time::{EventHeader, EventOp}, id::Iid};
use {rtdb_value::{error::{Anomaly, Result}, time::Interval, timestamp::Timestamp}, rtdb_storage_encoding::id::TableRef};

use super::{
    check_table, interval, mutation_encoding::{OutputColumn, mutation_column}, overflow,
    table_ref_context, transaction_reads::TransactionReads, transaction_writes::TransactionWrites,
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
        &mut self, table: &TableRef, documents: &rtdb_columnar::documents::Documents, from: Option<Timestamp>, to: Option<Timestamp>,
        write: DocumentWrite,
    ) -> Result<()> {
        check_table(table)?;
        let documents = rtdb_columnar::documents::ArrowDocuments::from_rows(documents, &self.reads.context.memory)?;
        self.put_arrow_documents(table, &documents, from, to, matches!(write, DocumentWrite::Insert)).await
    }

    pub(super) async fn put_arrow_documents(&mut self, table: &TableRef, documents: &rtdb_columnar::documents::ArrowDocuments, from: Option<Timestamp>, to: Option<Timestamp>, create_only: bool) -> Result<()> {
        let array = documents.array();
        let memory = Arc::clone(&self.reads.context.memory);
        let header_bytes = rtdb_fold_persisted::live::IndexBatch::header_bytes(array.len())?;
        let fields = array.fields().len();
        let column_bytes = fields.checked_mul(
            2 * (std::mem::size_of::<arrow_schema::FieldRef>() + std::mem::size_of::<arrow_array::ArrayRef>()),
        ).ok_or_else(overflow)?;
        let bytes = step::scratch_bytes(header_bytes, column_bytes).ok_or_else(overflow)?;
        let _scratch = memory.reserve(bytes)?;
        let id = documents.id_reader()?;
        let row_from = endpoint(array, "_valid_from")?;
        let row_to = endpoint(array, "_valid_to")?;
        let system_from = self.writes.tx_key().system_time;
        let rows = self.writes.row_iids(table);
        let from = Timestamp(step::default_time(from.map(|at| at.0), system_from.0));
        let to = Timestamp(step::default_time(to.map(|at| at.0), Timestamp::MAX.0));
        let header = |row| {
            let iid = documents.with_entity_id(row, id.as_ref(), &memory,
                |id| super::transaction_writes::document_iid(&rows, id, |column| documents.value_at(row, column, &memory)))??;
            let from = row_time(&row_from, row, from)?;
            let to = row_time(&row_to, row, to)?;
            let valid_time = interval(from, to)
                .map_err(|error| error.with_context("table", table_ref_context(table)))?;
            Ok(EventHeader { position: None, commit_position: 0, iid, system_from, valid_time, op: EventOp::Put })
        };
        let content = document_content(array)?;
        if create_only {
            return self.insert_documents(table, documents, content, header).await;
        }
        let headers = (0..array.len()).map(header).collect::<Result<Vec<_>>>()?;
        self.writes.buffer.append_put_documents(table, content, headers, documents.source_bytes())
    }

    async fn insert_documents(
        &mut self, table: &TableRef, documents: &rtdb_columnar::documents::ArrowDocuments,
        content: arrow_array::ArrayRef, header: impl Fn(usize) -> Result<EventHeader>,
    ) -> Result<()> {
        // A header error is left to ordered replay, after any earlier row's conflict.
        if step::try_batch(content.len())
            && let Ok(headers) = (0..content.len()).map(&header).collect::<Result<Vec<_>>>()
            && self.insert_batch_is_absent(table, &headers).await?
        {
            return self.writes.buffer.append_put_documents(table, content, headers, documents.source_bytes());
        }
        self.insert_ordered(table, documents, content, header).await
    }

    async fn insert_ordered(
        &mut self, table: &TableRef, documents: &rtdb_columnar::documents::ArrowDocuments,
        content: arrow_array::ArrayRef, header: impl Fn(usize) -> Result<EventHeader>,
    ) -> Result<()> {
        for row in 0..content.len() {
            let event = header(row)?;
            if let Some(cursor) = self.reads.scan_insert_intervals(&self.writes, table, [event.iid].into(), event.valid_time, &["_iid"]).await? {
                require_empty_insert(cursor).await?;
            }
            self.writes.buffer.append_put_documents(table, content.slice(row, 1), vec![event], documents.source_bytes())?;
        }
        Ok(())
    }

    async fn insert_batch_is_absent(&self, table: &TableRef, headers: &[EventHeader]) -> Result<bool> {
        let _scratch = self.reads.context.memory.reserve(step::interval_bytes(headers.len()).ok_or_else(overflow)?)?;
        let mut intervals = BTreeMap::new();
        let mut iids = BTreeSet::new();
        let Some((lower, upper)) = index_intervals(headers, &mut intervals, &mut iids) else { return Ok(false); };
        let Some(mut cursor) = self.reads.scan_insert_intervals(&self.writes, table, iids, Interval::new(lower, upper)?, &["_iid", "_valid_from", "_valid_to"]).await? else { return Ok(true); };
        while let Some(batch) = cursor.next_batch().await? {
            if !batch_is_absent(batch.as_record_batch(), &intervals)? { return Ok(false); }
        }
        Ok(true)
    }
}

fn index_intervals(
    headers: &[EventHeader], intervals: &mut BTreeMap<(Iid, Timestamp), Timestamp>, iids: &mut BTreeSet<Iid>,
) -> Option<(Timestamp, Timestamp)> {
    let mut lower = Timestamp::MAX;
    let mut upper = Timestamp::MIN;
    for header in headers {
        let valid = header.valid_time;
        let overlap = insert_interval_overlaps(intervals, header.iid, valid);
        let (start, end) = step::include_interval(overlap, lower.0, upper.0, valid.lower().0, valid.upper().0)?;
        intervals.insert((header.iid, valid.lower()), valid.upper());
        iids.insert(header.iid);
        lower = Timestamp(start);
        upper = Timestamp(end);
    }
    Some((lower, upper))
}

fn batch_is_absent(batch: &arrow_array::RecordBatch, intervals: &BTreeMap<(Iid, Timestamp), Timestamp>) -> Result<bool> {
    let iids = mutation_column(batch, "_iid")?;
    let from = mutation_column(batch, "_valid_from")?;
    let to = mutation_column(batch, "_valid_to")?;
    for row in 0..batch.num_rows() {
        let valid = Interval::new(from.time(row, Timestamp::MIN)?, to.time(row, Timestamp::MAX)?)?;
        if insert_interval_overlaps(intervals, iids.iid(row)?, valid) { return Ok(false); }
    }
    Ok(true)
}

fn endpoint<'a>(array: &'a arrow_array::StructArray, name: &str) -> Result<Option<OutputColumn<'a>>> {
    array.fields().iter().enumerate()
        .find(|(_, field)| step::endpoint(field.name() == name, field.data_type() == &arrow_schema::DataType::Null))
        .map(|(index, field)| OutputColumn::new(field, array.column(index).as_ref()))
        .transpose()
}

fn row_time(column: &Option<OutputColumn<'_>>, row: usize, default: Timestamp) -> Result<Timestamp> {
    match column { Some(column) => column.time(row, default), None => Ok(default) }
}

fn document_content(array: &arrow_array::StructArray) -> Result<arrow_array::ArrayRef> {
    let (fields, columns): (Vec<_>, Vec<_>) = array.fields().iter().zip(array.columns())
        .filter(|(field, _)| step::content_field(field.name() == "_valid_from", field.name() == "_valid_to"))
        .map(|(field, column)| (Arc::clone(field), Arc::clone(column))).unzip();
    rtdb_columnar::build_struct_array(fields.into(), &columns, array.len(), None)
}

async fn require_empty_insert(mut cursor: QueryCursor) -> Result<()> {
    while let Some(batch) = cursor.next_batch().await? {
        if step::has_conflict(batch.num_rows()) {
            return Err(insert_exists());
        }
    }
    Ok(())
}

fn insert_interval_overlaps(intervals: &BTreeMap<(Iid, Timestamp), Timestamp>, iid: Iid, valid: Interval) -> bool {
    let previous = intervals.range((iid, Timestamp::MIN)..(iid, valid.upper())).next_back();
    step::overlaps(previous.map(|(_, end)| end.0), valid.lower().0)
}

fn insert_exists() -> Anomaly {
    Anomaly::from_code(crate::errors::EXISTS, "Insert overlaps an existing document")
}

pub(super) fn validate_document_operation(table: &TableRef, columns: &[String], write: ArrowDocumentWrite) -> Result<()> {
    let put_columns = &["_id", "_fn", "_valid_from", "_valid_to"][..];
    let (verb, permitted) = match write {
        ArrowDocumentWrite::Insert => ("insert", put_columns),
        ArrowDocumentWrite::Put => ("put", put_columns),
        ArrowDocumentWrite::Patch => ("patch", &["_id", "_fn"][..]),
    };
    check_table(table)?;
    validate_document_columns(table, columns, verb, permitted)
}

fn validate_document_columns(table: &TableRef, columns: &[String], verb: &str, permitted: &[&str]) -> Result<()> {
    let forbidden: Vec<_> = columns.iter().map(String::as_str)
        .filter(|name| step::forbidden(rtdb_storage_encoding::id::reserved_column(&name), permitted.contains(name))).collect();
    if forbidden.is_empty() { return Ok(()); }
    Err(Anomaly::from_code(crate::errors::FORBIDDEN_COLUMNS, format!("Cannot {verb} documents with columns: [{}]", forbidden.join(", ")))
        .with_context("table", table_ref_context(table))
        .with_context("forbidden-cols", serde_json::json!(forbidden)))
}
