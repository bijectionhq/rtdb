use std::sync::Arc;

use async_trait::async_trait;
use arrow_array::{ArrayRef, RecordBatch, RecordBatchOptions, builder::{Int64Builder, StringBuilder, TimestampMicrosecondBuilder}};
use arrow_schema::{Field, Schema};
use rtdb_columnar::{MemoryBudget, MemoryReservation, OwnedBatch};
use rtdb_format::{envelope::{ReplicaBody, SourceBody, SourceMessage}, log::proto};
use rtdb_plan::{CatalogInspection, CatalogRows, InspectionRequest, InspectionRow};
use rtdb_storage::{ReadReservation, log::LogRange};
use rtdb_types::{Anomaly, ReplicaPosition, Result, SourcePosition};

use crate::{Database, inspection_render as edn};

enum Input {
    Log { range: Box<dyn LogRange>, source: bool, tx_ops: bool },
    Done,
}

struct Inspection { database: Arc<Database>, memory: Arc<MemoryBudget>, input: Input }

pub(crate) async fn open(database: Arc<Database>, request: InspectionRequest, memory: Arc<MemoryBudget>) -> Result<Box<dyn CatalogInspection>> {
    if database.object_store().local_erasure_custody().is_some() {
        return Err(Anomaly::unsupported("rtdb/erasure-inspection",
            "An enrolled Local erasure residence serves data through its captured catalog"));
    }
    let input = match request {
        InspectionRequest::SourceLog { from, to, tx_ops } => Input::Log { range: database.logs.source_range(SourcePosition(from), SourcePosition(to)).await?, source: true, tx_ops },
        InspectionRequest::ReplicaLog { from, to } => Input::Log { range: database.logs.replica_range(ReplicaPosition(from), ReplicaPosition(to)).await?, source: false, tx_ops: false },
        InspectionRequest::BlockFiles { .. } | InspectionRequest::TableBlock { .. } => return Err(Anomaly::unsupported(
            "rtdb/block-inspection-retired", "Block files were retired with the block catalog")),
    };
    Ok(Box::new(Inspection { database, memory, input }))
}

#[async_trait]
impl CatalogInspection for Inspection {
    async fn next(&mut self) -> Result<Option<CatalogRows<InspectionRow>>> {
        let Some(batch) = self.next_arrow(1).await? else { return Ok(None); };
        let mut bound = 4096usize;
        for (field, array) in batch.batch().schema_ref().fields().iter().zip(batch.batch().columns()) {
            bound = bound.checked_add(512).and_then(|n| n.checked_add(field.name().len())).ok_or_else(size_error)?;
            bound = bound.checked_add(rtdb_columnar::estimate_read_value_bytes(field, array.as_ref(), 0)?).ok_or_else(size_error)?;
        }
        let reservation = self.memory.reserve(bound)?;
        let row = batch.batch().schema_ref().fields().iter().zip(batch.batch().columns()).map(|(field, array)| {
            Ok((field.name().clone(), rtdb_columnar::read_value(field, array.as_ref(), 0)?))
        }).collect::<Result<InspectionRow>>()?;
        Ok(Some(CatalogRows::new(vec![row], reservation)))
    }

    fn supports_arrow(&self) -> bool { true }

    async fn next_arrow(&mut self, limit: usize) -> Result<Option<OwnedBatch>> {
        self.read_arrow(limit, None).await
    }

    async fn next_arrow_projected(&mut self, limit: usize, columns: &[rtdb_plan::Field]) -> Result<Option<OwnedBatch>> {
        self.read_arrow(limit, Some(columns)).await
    }
}

impl Inspection {
    async fn read_arrow(&mut self, limit: usize, projection: Option<&[rtdb_plan::Field]>) -> Result<Option<OwnedBatch>> {
        let mut page = InspectionPage::new(&self.memory, projection)?;
        while page.rows < limit {
            match std::mem::replace(&mut self.input, Input::Done) {
                Input::Done => break,
                Input::Log { mut range, source, tx_ops } => {
                    let bound = range.allocation_bound();
                    let reservation = self.memory.reserve(bound)?;
                    let Some(record) = range.next(ReadReservation::new(bound, reservation)).await? else { break; };
                    let reservation = self.memory.reserve(allocation(record.payload.len(), 64)?)?;
                    let position = if source { self.database.logs.source_position(record.metadata)?.0 } else { ReplicaPosition::from_epoch_offset(self.database.logs.replica_epoch, record.metadata.offset.0)?.0 };
                    let log_offset = record.metadata.offset.0;
                    let log_timestamp = record.metadata.timestamp.0;
                    let mut operations = None;
                    let mut reservations = vec![reservation];
                    let (kind, message) = if source {
                        let message = SourceMessage::decode(&record.payload)?;
                        if tx_ops && page.wants("tx_ops") {
                            if let Some(SourceMessage::Protobuf(SourceBody::Tx(tx))) = &message {
                                operations = tx.tx_ops.as_deref().map(|bytes| edn::operations(bytes, &self.memory)).transpose()?;
                            }
                        }
                        source_message(message.as_ref(), page.wants("msg"))
                    } else {
                        let record = self.database.logs.decode_replica(record)?;
                        match record {
                            None => ("unknown", unknown_message(page.wants("msg"))),
                            Some(record) => {
                                let record = self.database.logs.resolve_oversized(record).await?;
                                reservations.push(self.memory.reserve(allocation(record.retained_bytes(), 8)?)?);
                                replica_message(&record.envelope.message, page.wants("msg"))?
                            }
                        }
                    };
                    let cells = [
                        ("msg_id", Cell::I64(Some(position))),
                        ("log_offset", Cell::I64(Some(log_offset))),
                        ("log_timestamp", Cell::Timestamp(Some(log_timestamp))),
                        ("msg_type", Cell::Text(Some(kind))),
                        ("msg", Cell::Text(message.as_deref())),
                    ];
                    if source {
                        page.append(cells.into_iter().chain([("tx_ops", Cell::Text(operations.as_ref().map(edn::OperationText::as_str)))]))?;
                    } else {
                        page.append(cells)?;
                    }
                    self.input = Input::Log { range, source, tx_ops };
                }
            }
        }
        page.finish()
    }
}

fn unknown_message(render: bool) -> Option<String> {
    render.then(|| "{:type :unknown}".into())
}

fn source_message(message: Option<&SourceMessage>, render: bool) -> (&'static str, Option<String>) {
    match message {
        Some(SourceMessage::Protobuf(SourceBody::Tx(tx))) => ("tx", render.then(|| edn::map([
            ("type", ":tx".into()),
            ("default-tz", edn::quoted(tx.default_tz.as_deref().unwrap_or("UTC"))),
            ("user", tx.user.as_deref().map_or("nil".into(), edn::quoted)),
            ("system-time", tx.system_time_micros.map_or("nil".into(), edn::instant)),
        ]))),
        Some(SourceMessage::Protobuf(SourceBody::FlushBlock(block))) => ("flush-block", render.then(|| edn::map([
            ("type", ":flush-block".into()), ("expected-block-idx", block.expected_block_idx.unwrap_or_default().to_string()),
        ]))),
        Some(SourceMessage::Protobuf(SourceBody::TriesAdded(tries))) => ("tries-added", render.then(|| tries_message(tries, false))),
        Some(SourceMessage::Protobuf(SourceBody::AttachDatabase(attach))) => ("attach-database", render.then(|| edn::map([
            ("type", ":attach-database".into()), ("db-name", edn::quoted(attach.db_name.as_deref().unwrap_or_default())),
            ("config", edn::quoted(&format!("{:?}", attach.config))),
        ]))),
        Some(SourceMessage::Protobuf(SourceBody::DetachDatabase(detach))) => ("detach-database", render.then(|| edn::map([
            ("type", ":detach-database".into()), ("db-name", edn::quoted(detach.db_name.as_deref().unwrap_or_default())),
        ]))),
        Some(SourceMessage::Protobuf(SourceBody::ServingTransact(_))) => ("serving-transact", render.then(|| "{:type :serving-transact}".into())),
        None => ("unknown", unknown_message(render)),
    }
}

fn replica_message(message: &ReplicaBody, render: bool) -> Result<(&'static str, Option<String>)> {
    Ok(match message {
        ReplicaBody::ResolvedTx(tx) => {
            let error = tx.error.as_deref().filter(|bytes| !bytes.is_empty()).map(rtdb_format::transit::decode_anomaly).transpose()?;
            ("resolved-tx", render.then(|| {
                let mut fields = vec![
                    ("type", ":resolved-tx".into()), ("tx-id", tx.tx_id.unwrap_or_default().to_string()),
                    ("system-time", edn::instant(tx.system_time_micros.unwrap_or_default())),
                    ("committed", tx.committed.unwrap_or_default().to_string()),
                    ("error", error.as_ref().map_or("nil".into(), |error| edn::quoted(&error.to_string()))),
                    ("table-names", edn::vector(tx.table_data.keys().map(|name| edn::quoted(name)))),
                ];
                if let Some(op) = &tx.db_op {
                    let (op, name) = match op {
                        proto::resolved_tx::DbOp::AttachDatabase(attach) => (":attach", attach.db_name.as_deref()),
                        proto::resolved_tx::DbOp::DetachDatabase(detach) => (":detach", detach.db_name.as_deref()),
                    };
                    fields.push(("db-op", edn::map([("op", op.into()), ("db-name", edn::quoted(name.unwrap_or_default()))])));
                }
                edn::map(fields)
            }))
        }
        ReplicaBody::TriesAdded(tries) => ("tries-added", render.then(|| tries_message(tries, true))),
        ReplicaBody::NoOp(_) => ("no-op", render.then(|| "{:type :no-op}".into())),
        ReplicaBody::TablesRetired(retired) => ("tables-retired", render.then(|| edn::map([
            ("type", ":tables-retired".into()),
            ("table-names", edn::vector(retired.table_names.iter().map(|name| edn::quoted(name)))),
            ("as-of", edn::instant(retired.as_of_micros.unwrap_or_default())),
        ]))),
        _ => ("unknown", unknown_message(render)),
    })
}
fn tries_message(message: &proto::TriesAdded, replica: bool) -> String {
    let mut fields = vec![("type", ":tries-added".into()), ("storage-version", message.storage_version.unwrap_or_default().to_string()), ("storage-epoch", message.storage_epoch.unwrap_or_default().to_string()), ("tries", tries(&message.tries))];
    if replica { fields.push(("source-msg-id", message.source_msg_id.unwrap_or_default().to_string())); }
    edn::map(fields)
}
fn tries(tries: &[proto::TrieDetails]) -> String { edn::vector(tries.iter().map(|trie| edn::map([("table-name", edn::quoted(trie.table_name.as_deref().unwrap_or_default())), ("trie-key", edn::quoted(trie.trie_key.as_deref().unwrap_or_default())), ("data-file-size", trie.data_file_size.unwrap_or_default().to_string())]))) }
enum Cell<'a> { Text(Option<&'a str>), I64(Option<i64>), Timestamp(Option<i64>) }

enum Column {
    Text(StringBuilder),
    I64(Int64Builder),
    Timestamp(TimestampMicrosecondBuilder),
}

impl Column {
    fn for_cell(cell: &Cell<'_>) -> Self {
        match cell {
            Cell::Text(_) => Self::Text(StringBuilder::with_capacity(0, 0)),
            Cell::I64(_) => Self::I64(Int64Builder::with_capacity(0)),
            Cell::Timestamp(_) => Self::Timestamp(TimestampMicrosecondBuilder::with_capacity(0).with_timezone("UTC")),
        }
    }

    fn append(&mut self, cell: Cell<'_>) -> Result<()> {
        match (self, cell) {
            (Self::Text(builder), Cell::Text(value)) => {
                let end = builder.values_slice().len().checked_add(value.map_or(0, str::len)).ok_or_else(size_error)?;
                i32::try_from(end).map_err(|_| size_error())?;
                builder.append_option(value);
            }
            (Self::I64(builder), Cell::I64(value)) => builder.append_option(value),
            (Self::Timestamp(builder), Cell::Timestamp(value)) => builder.append_option(value),
            _ => return Err(size_error()),
        }
        Ok(())
    }

    fn finish(self) -> ArrayRef {
        match self {
            Self::Text(mut builder) => Arc::new(builder.finish()),
            Self::I64(mut builder) => Arc::new(builder.finish()),
            Self::Timestamp(mut builder) => Arc::new(builder.finish()),
        }
    }
}

struct InspectionPage<'a> {
    projection: Option<&'a [rtdb_plan::Field]>,
    rows: usize,
    columns: Vec<(&'static str, Column)>,
    reservation: Arc<MemoryReservation>,
}

impl<'a> InspectionPage<'a> {
    fn new(memory: &Arc<MemoryBudget>, projection: Option<&'a [rtdb_plan::Field]>) -> Result<Self> {
        Ok(Self { projection, rows: 0, columns: Vec::new(), reservation: memory.reserve(0)? })
    }

    fn wants(&self, name: &str) -> bool { wants(self.projection, name) }

    fn append<'cell>(&mut self, fields: impl IntoIterator<Item = (&'static str, Cell<'cell>)>) -> Result<()> {
        let lease = Arc::get_mut(&mut self.reservation).expect("An inspection page owns its reservation");
        if self.rows == 0 { lease.grow_to(4096)?; }
        let projection = self.projection;
        for (index, (name, cell)) in fields.into_iter().filter(|(name, _)| wants(projection, name)).enumerate() {
            let payload = match &cell { Cell::Text(Some(value)) => value.len(), _ => 0 };
            let bytes = payload.checked_mul(4).and_then(|size| size.checked_add(512)).ok_or_else(size_error)?;
            lease.grow_to(lease.bytes().checked_add(bytes).ok_or_else(size_error)?)?;
            if self.rows == 0 { self.columns.push((name, Column::for_cell(&cell))); }
            let (expected, column) = self.columns.get_mut(index).ok_or_else(size_error)?;
            if *expected != name { return Err(size_error()); }
            column.append(cell)?;
        }
        self.rows += 1;
        Ok(())
    }

    fn finish(mut self) -> Result<Option<OwnedBatch>> {
        if self.rows == 0 { return Ok(None); }
        let (fields, arrays): (Vec<_>, Vec<_>) = self.columns.into_iter().map(|(name, column)| {
            let array = column.finish();
            let field = Field::new(name, array.data_type().clone(), array.null_count() != 0);
            (field, array)
        }).unzip();
        let options = RecordBatchOptions::new().with_row_count(Some(self.rows));
        let batch = RecordBatch::try_new_with_options(Arc::new(Schema::new(fields)), arrays, &options)
            .map_err(|error| Anomaly::fault("rtdb.node/inspection-arrow", error.to_string()))?;
        let bytes = rtdb_columnar::shared_allocation_size(&batch)?.checked_add(4096).ok_or_else(size_error)?;
        let lease = Arc::get_mut(&mut self.reservation).expect("An inspection page owns its reservation");
        if bytes > lease.bytes() { lease.grow_to(bytes)?; } else { lease.shrink_to(bytes)?; }
        OwnedBatch::with_reservation(batch, self.reservation).map(Some)
    }
}
fn wants(projection: Option<&[rtdb_plan::Field]>, name: &str) -> bool {
    projection.is_none_or(|columns| columns.iter().any(|field| field.name == name))
}
fn allocation(bytes: usize, multiplier: usize) -> Result<usize> { bytes.checked_mul(multiplier).and_then(|bytes| bytes.checked_add(65_536)).ok_or_else(size_error) }
fn size_error() -> Anomaly { Anomaly::incorrect("rtdb.node/inspection-allocation", "Inspection allocation exceeds its reservation or addressable memory") }

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn arrow_surface_inspection_columns_keep_window_order_and_edn_strings() {
        let memory = MemoryBudget::new(1 << 20);
        let scan_field = |id, name: &str, scalar| rtdb_plan::Field {
            id: rtdb_plan::ColumnId(id), name: name.into(), data_type: rtdb_types::LogicalType::Scalar(scalar),
            qualifier: None, qualified_only: false, unnamed: false,
        };
        let fields = [
            scan_field(0, "msg_id", rtdb_types::ScalarType::I64),
            scan_field(1, "msg", rtdb_types::ScalarType::Utf8),
        ];
        let mut page = InspectionPage::new(&memory, Some(&fields)).unwrap();
        page.append([("msg_id", Cell::I64(Some(7))), ("msg", Cell::Text(Some("{:type :tx}"))), ("tx_ops", Cell::Text(Some("[]")))]).unwrap();
        page.append([("msg_id", Cell::I64(Some(9))), ("msg", Cell::Text(None)), ("tx_ops", Cell::Text(None))]).unwrap();
        let page = page.finish().unwrap().unwrap();
        assert_eq!(page.batch().num_columns(), 2);
        let ids = page.batch().column(0).as_any().downcast_ref::<arrow_array::Int64Array>().unwrap();
        let text = page.batch().column(1).as_any().downcast_ref::<arrow_array::StringArray>().unwrap();
        assert_eq!(ids.values().as_ref(), &[7, 9]);
        assert_eq!(text.iter().collect::<Vec<_>>(), [Some("{:type :tx}"), None]);
    }

    #[test]
    fn arrow_surface_inspection_preserves_rows_with_an_empty_projection() {
        let memory = MemoryBudget::new(1 << 20);
        let mut page = InspectionPage::new(&memory, Some(&[])).unwrap();
        for id in [7, 9] {
            page.append([("msg_id", Cell::I64(Some(id)))]).unwrap();
        }
        let page = page.finish().unwrap().unwrap();
        assert_eq!(page.batch().num_columns(), 0);
        assert_eq!(page.batch().num_rows(), 2);
    }

    #[test]
    fn replica_inspection_still_validates_a_persisted_error() {
        let error = vec![0xc1];
        let expected = rtdb_format::transit::decode_anomaly(&error).unwrap_err().code;
        let body = ReplicaBody::ResolvedTx(proto::ResolvedTx { error: Some(error.into()), ..Default::default() });
        assert_eq!(replica_message(&body, false).unwrap_err().code, expected);
    }
}
