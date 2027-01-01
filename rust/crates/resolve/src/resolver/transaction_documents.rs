#[path = "transaction_documents_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod transaction_documents_step;
use transaction_documents_step as step;

use std::{collections::BTreeSet, sync::Arc};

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
        let headers = document_headers(array.len(), header)?;
        self.writes.buffer.append_put_documents(table, content, headers, documents.source_bytes())
    }

    async fn insert_documents(
        &mut self, table: &TableRef, documents: &rtdb_columnar::documents::ArrowDocuments,
        content: arrow_array::ArrayRef, header: impl Fn(usize) -> Result<EventHeader>,
    ) -> Result<()> {
        let count = content.len();
        // A header error is left to ordered replay, after any earlier row's conflict.
        let prepared = if step::try_batch(count) { document_headers(count, &header).ok() } else { None };
        let ready = match prepared {
            Some(headers) if self.insert_batch_is_absent(table, &headers).await? => {
                return self.writes.buffer.append_put_documents(table, content, headers, documents.source_bytes());
            }
            Some(headers) => headers,
            None => Vec::new(),
        };
        for (row, event) in ordered_headers(ready, count, header).enumerate() {
            let event = event?;
            if let Some(cursor) = self.reads.scan_insert_intervals(&self.writes, table, [event.iid].into(), event.valid_time, &["_iid"]).await? {
                require_empty_insert(cursor).await?;
            }
            self.writes.buffer.append_put_documents(table, content.slice(row, 1), vec![event], documents.source_bytes())?;
        }
        Ok(())
    }

    async fn insert_batch_is_absent(&self, table: &TableRef, headers: &[EventHeader]) -> Result<bool> {
        let _scratch = self.reads.context.memory.reserve(step::interval_bytes(headers.len()).ok_or_else(overflow)?)?;
        let Some(intervals) = InsertIntervals::disjoint(headers) else { return Ok(false); };
        let valid = Interval::new(intervals.lower, intervals.upper)?;
        let Some(mut cursor) = self.reads.scan_insert_intervals(&self.writes, table, intervals.iids(), valid, &["_iid", "_valid_from", "_valid_to"]).await? else { return Ok(true); };
        while let Some(batch) = cursor.next_batch().await? {
            if !batch_is_absent(batch.as_record_batch(), &intervals)? { return Ok(false); }
        }
        Ok(true)
    }
}

fn document_headers(count: usize, header: impl Fn(usize) -> Result<EventHeader>) -> Result<Vec<EventHeader>> {
    let mut headers = Vec::with_capacity(count);
    for row in 0..count { headers.push(header(row)?); }
    Ok(headers)
}

fn ordered_headers(
    ready: Vec<EventHeader>, count: usize, header: impl Fn(usize) -> Result<EventHeader>,
) -> impl Iterator<Item = Result<EventHeader>> {
    let remaining = ready.len()..count;
    ready.into_iter().map(Ok).chain(remaining.map(header))
}

/// Only this index is sorted. The headers keep their original order for staging and conflict replay.
struct InsertIntervals {
    entries: Vec<(Iid, Interval)>,
    lower: Timestamp,
    upper: Timestamp,
}

impl InsertIntervals {
    /// Once the prefix is disjoint, only its last interval can meet the next start of the same iid.
    fn disjoint(headers: &[EventHeader]) -> Option<Self> {
        let mut entries: Vec<_> = headers.iter().map(|header| (header.iid, header.valid_time)).collect();
        entries.sort_unstable();
        let (&(first_iid, first), rest) = entries.split_first()?;
        let mut lower = first.lower();
        let mut upper = first.upper();
        let mut previous = (first_iid, upper.0);
        for &(iid, valid) in rest {
            let end = (previous.0 == iid).then_some(previous.1);
            let overlap = step::overlaps(end, valid.lower().0);
            let (start, end) = step::include_interval(overlap, lower.0, upper.0, valid.lower().0, valid.upper().0)?;
            previous = (iid, valid.upper().0);
            lower = Timestamp(start);
            upper = Timestamp(end);
        }
        Some(Self { entries, lower, upper })
    }

    fn iids(&self) -> BTreeSet<Iid> {
        self.entries.iter().map(|(iid, _)| *iid).collect()
    }

    fn overlaps(&self, iid: Iid, valid: Interval) -> bool {
        let at = self.entries.partition_point(|(key, slot)| {
            step::before_probe_end(key.cmp(&iid), slot.lower().0, valid.upper().0)
        });
        let previous = at.checked_sub(1).and_then(|index| self.entries.get(index));
        let end = previous.filter(|(key, _)| *key == iid).map(|(_, slot)| slot.upper().0);
        step::overlaps(end, valid.lower().0)
    }
}

fn batch_is_absent(batch: &arrow_array::RecordBatch, intervals: &InsertIntervals) -> Result<bool> {
    let iids = mutation_column(batch, "_iid")?;
    let from = mutation_column(batch, "_valid_from")?;
    let to = mutation_column(batch, "_valid_to")?;
    for row in 0..batch.num_rows() {
        let valid = Interval::new(from.time(row, Timestamp::MIN)?, to.time(row, Timestamp::MAX)?)?;
        if intervals.overlaps(iids.iid(row)?, valid) { return Ok(false); }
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
    let content = |field: &arrow_schema::FieldRef| step::content_field(field.name() == "_valid_from", field.name() == "_valid_to");
    if array.nulls().is_none() && array.fields().iter().all(content) {
        return Ok(Arc::new(array.clone()));
    }
    let mut fields = Vec::with_capacity(array.fields().len());
    let mut columns = Vec::with_capacity(array.fields().len());
    for (field, column) in array.fields().iter().zip(array.columns()) {
        if content(field) {
            fields.push(Arc::clone(field));
            columns.push(Arc::clone(column));
        }
    }
    rtdb_columnar::build_struct_array_owned(fields.into(), columns, array.len(), None)
}

async fn require_empty_insert(mut cursor: QueryCursor) -> Result<()> {
    while let Some(batch) = cursor.next_batch().await? {
        if step::has_conflict(batch.num_rows()) {
            return Err(insert_exists());
        }
    }
    Ok(())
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

#[cfg(test)]
mod tests {
    use super::*;

    fn put(id: u8, lower: i64, upper: i64) -> EventHeader {
        EventHeader {
            position: None, commit_position: 0, iid: Iid([id; 16]), system_from: Timestamp(0),
            valid_time: Interval::from_micros(lower, upper).unwrap(), op: EventOp::Put,
        }
    }

    #[test]
    fn replay_uses_validated_headers_but_leaves_failed_batches_lazy() {
        let calls = std::cell::Cell::new(0);
        let read = |row| {
            calls.set(calls.get() + 1);
            Ok(put(row as u8, 1, 4))
        };
        let ready = document_headers(3, read).unwrap();
        let replayed = ordered_headers(ready, 3, read).collect::<Result<Vec<_>>>().unwrap();
        assert_eq!(calls.get(), 3);
        assert_eq!(replayed, [put(0, 1, 4), put(1, 1, 4), put(2, 1, 4)]);

        let mut replay = ordered_headers(Vec::new(), 2, |row| {
            if row == 0 { read(row) } else { Err(overflow()) }
        });
        assert_eq!(calls.get(), 3);
        assert_eq!(replay.next().unwrap().unwrap(), put(0, 1, 4));
        assert_eq!(calls.get(), 4);
        assert!(replay.next().unwrap().is_err());
    }

    #[test]
    fn content_shares_unchanged_fields_and_projects_even_null_validity_columns() {
        use arrow_array::{Int64Array, NullArray, StructArray};
        use arrow_schema::{DataType, Field};

        let id = Arc::new(Field::new("_id", DataType::Int64, false));
        let values = Arc::new(Int64Array::from(vec![42])) as arrow_array::ArrayRef;
        let plain = StructArray::new(vec![Arc::clone(&id)].into(), vec![Arc::clone(&values)], None);
        let shared = document_content(&plain).unwrap();
        let shared = shared.as_any().downcast_ref::<StructArray>().unwrap();
        assert_eq!(shared.fields().as_ptr(), plain.fields().as_ptr());
        assert!(Arc::ptr_eq(shared.column(0), &values));

        let from = Arc::new(Field::new("_valid_from", DataType::Null, true));
        let to = Arc::new(Field::new("_valid_to", DataType::Int64, false));
        let timed = StructArray::new(vec![from, id, to].into(), vec![
            Arc::new(NullArray::new(1)), Arc::clone(&values), Arc::new(Int64Array::from(vec![99])),
        ], None);
        let projected = document_content(&timed).unwrap();
        let projected = projected.as_any().downcast_ref::<StructArray>().unwrap();
        assert_eq!(projected.fields(), plain.fields());
        assert!(Arc::ptr_eq(projected.column(0), &values));
    }

    #[test]
    fn disjoint_insert_probes_match_half_open_intersections_without_reordering_the_writes() {
        let headers = [put(3, 5, 9), put(1, -3, 2), put(3, 1, 5), put(1, 4, 8), put(3, -4, 0)];
        let intervals = InsertIntervals::disjoint(&headers).unwrap();
        assert_eq!((intervals.lower, intervals.upper), (Timestamp(-4), Timestamp(9)));
        assert_eq!(intervals.iids(), BTreeSet::from([Iid([1; 16]), Iid([3; 16])]));
        assert_eq!(headers[0], put(3, 5, 9));
        for id in 0..=4 {
            for start in -5..=9 {
                for end in start + 1..=10 {
                    let probe = put(id, start, end);
                    let overlap = headers.iter().any(|h| h.iid == probe.iid && h.valid_time.intersects(probe.valid_time));
                    assert_eq!(intervals.overlaps(probe.iid, probe.valid_time), overlap, "{probe:?}");
                }
            }
        }
    }

    #[test]
    fn duplicate_starts_and_nested_or_crossing_intervals_require_ordered_insert() {
        let outer = put(1, 1, 5);
        for conflict in [outer, put(1, 1, 3), put(1, 2, 4), put(1, 3, 6), put(1, 0, 3)] {
            let other = put(2, i64::MIN, i64::MAX);
            for headers in [[outer, other, conflict], [conflict, other, outer]] {
                assert!(InsertIntervals::disjoint(&headers).is_none());
            }
        }
    }
}
