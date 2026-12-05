use std::{collections::BTreeSet, sync::Arc, time::Duration};

use arrow_array::{
    ArrayRef, BinaryArray, BooleanArray, RecordBatch, StringArray,
    TimestampMicrosecondArray, UInt64Array,
};
use arrow_buffer::{Buffer, OffsetBuffer};
use arrow_flight::FlightData;
use arrow_schema::{ArrowError, DataType, Field, Schema, TimeUnit as ArrowTime};
use rtdb_native_api::{error, flight::wire, tokens::cursor_expired};
use rtdb_session::{ChangeImages, ChangeKind, ChangeOrder, Changes, StatementRead};
use rtdb_session::node_runtime::Database;
use rtdb_types::{StructFields, TableRef, TimeUnit, Timestamp, Value, applied_cut::RestoreMark, rtdb_v1::Basis};
use tonic::{Response, Status};

use crate::service::{Call, Output, Service};

use super::{MAX_CHANGE_GROUPS, MAX_WAIT, proto, trailer};

pub(super) const PROGRESS_ONLY: &str = "changes.progress-only";
pub(super) const APPLIED_POSITIONS: &str = "changes.applied-positions";

impl Service {
    pub(super) async fn v1_changes(
        &self,
        call: Call,
        request: proto::ChangesRequest,
    ) -> Result<Response<Output<FlightData>>, Status> {
        let database = self
            .wire_database(&call, &request.branch, proto::Layer::Merged)
            .await
            .map_err(|status| call.error(status))?;
        self.applied_changes(call, database, request).await
    }

    async fn applied_changes(
        &self,
        call: Call,
        database: Arc<Database>,
        request: proto::ChangesRequest,
    ) -> Result<Response<Output<FlightData>>, Status> {
        let progress_only = request.progress_only;
        let observe_positions = request.observe_applied_positions;
        let (page, images, context, initial, headers, cutoff, custody_release_proof) = async {
            let driver = database.serving_driver();
            let mut visibility = self.serving_scope(&call, driver)?;
            if request.custody_release_evidence {
                self.authorize_scoped_custody(&call)?;
                visibility.as_mut().ok_or_else(|| error::unsupported(super::custody::SCOPED_CUSTODY))?
                    .custody_evidence = true;
            }
            if observe_positions && (
                !call.session.caller.verified_credential || visibility.is_some()
                    || call.session.fresh_replica
                    || !database.wire_tokens_supported()
            ) {
                return Err(error::unsupported(APPLIED_POSITIONS));
            }
            let database_id = visibility.as_ref().map_or_else(|| driver.database_id(), |scope| {
                scope.labels.main_read_database_id(driver.database_id())
            });
            let tables = tables(&request.tables)?;
            let read_basis = |basis: proto::Basis| {
                Basis::from_bytes(&basis.value)
                    .ok()
                    .filter(|basis| basis.database_id() == database_id)
                    .ok_or_else(cursor_expired)
            };
            let after = request.after.map(read_basis).transpose()?;
            let until = request.until.map(read_basis).transpose()?;
            let wait = Duration::from_millis(request.wait_millis.unwrap_or_default());
            if wait > MAX_WAIT
                || !(1..=MAX_CHANGE_GROUPS).contains(&request.limit)
                || after.zip(until).is_some_and(|(after, until)| until < after)
            {
                return Err(error::incorrect("Invalid Changes interval, limit or wait"));
            }
            let order = match proto::Order::try_from(request.order)
                .map_err(|_| error::incorrect("Unknown change order"))?
            {
                proto::Order::Ascending => ChangeOrder::Ascending,
                proto::Order::Descending => ChangeOrder::Descending,
            };
            let images = match proto::Images::try_from(request.images)
                .map_err(|_| error::incorrect("Unknown change images"))?
            {
                proto::Images::None => ChangeImages::None,
                proto::Images::Keys => ChangeImages::Keys,
                proto::Images::Before => ChangeImages::Before,
                proto::Images::After => ChangeImages::After,
                proto::Images::Both => ChangeImages::Both,
            };
            if progress_only && images != ChangeImages::None {
                return Err(error::incorrect("Progress-only Changes requires IMAGES_NONE"));
            }
            let change = Changes {
                        tables,
                        after,
                        until,
                        order,
                        images,
                        limit: request.limit as usize,
                        wait,
            };
            let (page, context) = if call.session.caller.principal.workload_grant().is_some() {
                let (page, cut) = change.poll_workload(
                    driver.workload(), self.0.node.runtime_clock(), &call.cancellation,
                    || async {
                        let (admitted, cut) = self.workload_root_cut(&call).await?;
                        if !Arc::ptr_eq(&admitted, &database) || cut.custody_groups.is_some() {
                            return Err(error::unavailable("The Original Changes attachment is unavailable"));
                        }
                        Ok(cut)
                    },
                    error::anomaly,
                    || error::map_status(rtdb_native_api::flight::error::cancelled()),
                ).await?;
                let now = self.0.node.now();
                let source = rtdb_session::cut::QuerySource::new(rtdb_types::rtdb_v1::At::Exactly(cut.basis), rtdb_session::cut::Reads::Tables(change.read_tables()));
                let view = super::workload_root(driver)?.query_workload_root(source, cut, now, &call.cancellation)
                    .await.map_err(error::anomaly)?;
                let read = StatementRead::from_view(
                    &call.database, &database.query_files(), Some(view.snapshot),
                    Arc::clone(call.memory()), now, &call.cancellation,
                ).map_err(error::anomaly)?;
                (page, read.with_plaintext())
            } else if let Some(scope) = &visibility {
                let now = self.0.node.now();
                let page = super::row_visibility(driver)?.changes_scoped(change, scope, &call.cancellation).await.map_err(error::anomaly)?;
                let read = StatementRead::from_view(
                    &call.database, &database.query_files(), None,
                    Arc::clone(call.memory()), now, &call.cancellation,
                ).map_err(error::anomaly)?;
                (page, read.with_plaintext())
            } else {
                let context = self.wire_context(&call, &database, false).await?;
                super::feed(driver)?.changes_with_delivery(change, context, &call.cancellation)
                    .await.map_err(error::anomaly)?
            };
            let mut page = page;
            let custody_release_proof = if request.custody_release_evidence {
                let (source, contributors) = page.scoped_custody.take()
                    .ok_or_else(|| error::unsupported("complete custody release inventory"))?;
                Some(self.scoped_custody_read(&call, &database, page.through, source, page.key_generation, contributors).await?)
            } else {
                None
            };
            self.check_attachment(&call, &database)?;
            let initial = context.delivery_grant().await.map_err(error::anomaly)?;
            let (headers, cutoff) = call
                .delivery_headers(&initial, true)
                .map_err(error::map_status)?;
            Ok((page, images, context, initial, headers, cutoff, custody_release_proof))
        }
        .await
        .map_err(|status| call.error(status))?;
        let mut fields = schema().fields().to_vec();
        fields.push(Arc::new(Field::new("erased", DataType::Boolean, false)));
        if observe_positions {
            fields.push(Arc::new(Field::new("applied_position", DataType::UInt64, false)));
        }
        let schema = Arc::new(Schema::new(fields));
        let service = self.clone();
        let memory = Arc::clone(call.memory());
        let stream: Output<FlightData> = Box::pin(async_stream::try_stream! {
            let mut encoder = wire::Encoder::new(&schema, &memory).map_err(error::map_status)?;
            let schema_frame = wire::schema_data(&schema, &memory).map_err(error::map_status)?;
            service.check_query_delivery(&call, &database, page.through, page.key_generation, &page.custody_groups).await?;
            service.check_attachment(&call, &database)?;
            call.handoff(initial, cutoff).map_err(error::map_status)?;
            yield schema_frame;
            let database_id = page.through.database_id();
            if let Some(mark) = page.restored {
                service.check_attachment(&call, &database)?;
                yield restored_frame(database_id, mark);
            }
            for group in page.groups {
                for row in group.rows.into_iter().filter(|_| !progress_only) {
                    service.check_attachment(&call, &database)?;
                    let erased = row.kind == ChangeKind::Erased;
                    let id = row.id.as_value();
                    let key = match (images, row.erased_written_basis, row.valid) {
                        (ChangeImages::None, _, _) => None,
                        (_, Some(basis), Some(valid)) => Some(write_values([
                            ("_id", &id),
                            ("_valid_from", &time_value(valid.lower())),
                            ("_valid_to", &time_value(valid.upper())),
                            (rtdb_types::rtdb_v1::WRITTEN_BASIS_COLUMN, &Value::Binary(basis.to_bytes().to_vec())),
                        ], &memory)?),
                        _ => Some(write_values([("_id", &id)], &memory)?),
                    };
                    let before = if erased || !matches!(images, ChangeImages::Before | ChangeImages::Both) { None }
                        else { row.before.as_ref().map(|image| write_change_image(image, &id, row.valid, &memory)).transpose()? };
                    let after = if erased || !matches!(images, ChangeImages::After | ChangeImages::Both) { None }
                        else { row.after.as_ref().map(|image| write_change_image(image, &id, row.valid, &memory)).transpose()? };
                    let key = applied_image_array(key).map_err(batch_error)?;
                    let before = applied_image_array(before).map_err(batch_error)?;
                    let after = applied_image_array(after).map_err(batch_error)?;
                    let mut columns: Vec<ArrayRef> = vec![
                        Arc::new(StringArray::from(vec![format!("{}.{}", row.table.schema, row.table.table)])),
                        Arc::new(TimestampMicrosecondArray::from(vec![group.cut.system_time.0]).with_timezone("UTC")),
                        Arc::new(BooleanArray::from(vec![row.kind == ChangeKind::Opened])),
                        Arc::new(key),
                        Arc::new(before),
                        Arc::new(after),
                        Arc::new(BooleanArray::from(vec![erased])),
                    ];
                    if observe_positions {
                        columns.push(Arc::new(UInt64Array::from(vec![group.cut.basis.position()])));
                    }
                    let batch = RecordBatch::try_new(Arc::clone(&schema), columns)
                        .map_err(|error| error::map_status(Status::internal(error.to_string())))?;
                    for frame in encoder.batch(&batch, &memory).map_err(error::map_status)? {
                        let grant = context.delivery_grant().await.map_err(error::anomaly)?;
                        service.check_query_delivery(&call, &database, page.through, page.key_generation, &page.custody_groups).await?;
                        service.check_attachment(&call, &database)?;
                        call.handoff(grant, cutoff).map_err(error::map_status)?;
                        yield frame;
                    }
                }
            }
            let grant = context.delivery_grant().await.map_err(error::anomaly)?;
            service.check_query_delivery(&call, &database, page.through, page.key_generation, &page.custody_groups).await?;
            service.check_attachment(&call, &database)?;
            call.handoff(grant, cutoff).map_err(error::map_status)?;
            yield trailer(proto::ChangesTrailer { through: Some(page.through.into()), complete: page.complete, custody_release_proof });
        });
        let mut response = Response::new(stream);
        *response.metadata_mut() = headers;
        Ok(response)
    }
}

/// The metadata-only frame a change stream yields ahead of every group of a page whose cursor crosses a restore.
fn restored_frame(database_id: [u8; 16], mark: RestoreMark) -> FlightData {
    trailer(proto::ChangesFrame {
        frame: Some(proto::changes_frame::Frame::Restored(proto::ChangesRestored {
            position: Some(Basis::new(database_id, mark.position).into()),
            cap_micros: mark.cap.0,
            at: Some(Basis::new(database_id, mark.at).into()),
        })),
    })
}

fn applied_image_array(image: Option<bytes::Bytes>) -> Result<BinaryArray, ArrowError> {
    match image {
        Some(bytes) => singleton_binary_array(Buffer::from(bytes)),
        None => Ok(BinaryArray::from(vec![None::<&[u8]>])),
    }
}

fn write_change_image(
    cells: &StructFields<Value>,
    id: &Value,
    valid: Option<rtdb_types::Interval>,
    memory: &Arc<rtdb_columnar::MemoryBudget>,
) -> Result<bytes::Bytes, Status> {
    let from = valid.map(|valid| time_value(valid.lower()));
    let to = valid.map(|valid| time_value(valid.upper()));
    let values = [
        ("_id", Some(id)),
        ("_valid_from", from.as_ref()),
        ("_valid_to", to.as_ref()),
    ]
    .into_iter()
    .filter_map(|(name, value)| value.map(|value| (name, value)))
    .chain(cells.iter().filter_map(|(name, value)| {
        (!matches!(name.as_str(), "_id" | "_valid_from" | "_valid_to"))
            .then_some((name.as_str(), value))
    }));
    write_values(values, memory)
}

fn write_values<'a>(
    values: impl IntoIterator<Item = (&'a str, &'a Value)>,
    memory: &Arc<rtdb_columnar::MemoryBudget>,
) -> Result<bytes::Bytes, Status> {
    let values = values.into_iter().collect::<Vec<_>>();
    let workspace = values.iter().try_fold(0, |size, (name, value)| {
        let bytes = value.retained_bytes().map_err(error::anomaly)?;
        let field = wire::add(name.len(), bytes).map_err(error::map_status)?;
        wire::add(size, field).map_err(error::map_status)
    })?;
    let _workspace = memory
        .reserve(wire::mul(workspace, 4).map_err(error::map_status)?)
        .map_err(error::anomaly)?;
    let (fields, columns) = values
        .into_iter()
        .map(|(name, value)| {
            let ty = value.logical_type();
            Ok((
                rtdb_columnar::to_field(name, &ty).map_err(error::anomaly)?,
                rtdb_columnar::build_array_refs(&ty, &[value]).map_err(error::anomaly)?,
            ))
        })
        .collect::<Result<Vec<_>, Status>>()?
        .into_iter()
        .unzip::<_, _, Vec<_>, Vec<_>>();
    let batch = RecordBatch::try_new(Arc::new(Schema::new(fields)), columns)
        .map_err(|error| error::map_status(Status::internal(error.to_string())))?;
    let size = wire::add(
        wire::mul(batch.get_array_memory_size(), 4).map_err(error::map_status)?,
        wire::schema_bound(batch.schema().as_ref()).map_err(error::map_status)?,
    )
    .map_err(error::map_status)?;
    let charge = memory.reserve(size).map_err(error::anomaly)?;
    let bytes = rtdb_format::ipc::write_stream(batch.schema_ref(), std::slice::from_ref(&batch))
        .map_err(error::anomaly)?;
    Ok(wire::retain(bytes, charge))
}

fn tables(names: &[String]) -> Result<BTreeSet<TableRef>, Status> {
    if !(1..=16).contains(&names.len()) {
        return Err(error::incorrect(
            "Changes requires one to sixteen distinct tables",
        ));
    }
    let tables = names
        .iter()
        .map(|name| {
            if name.len() > 512 {
                return Err(error::incorrect("Table name is too long"));
            }
            TableRef::parse(name).map_err(error::anomaly)
        })
        .collect::<Result<BTreeSet<_>, _>>()?;
    if names.len() != tables.len() {
        return Err(error::incorrect(
            "Changes requires one to sixteen distinct tables",
        ));
    }
    Ok(tables)
}

fn schema() -> Schema {
    Schema::new(vec![
        Field::new("table", DataType::Utf8, false),
        Field::new(
            "system_time",
            DataType::Timestamp(ArrowTime::Microsecond, Some("UTC".into())),
            false,
        ),
        Field::new("opened", DataType::Boolean, false),
        Field::new("key_ipc", DataType::Binary, true),
        Field::new("before_ipc", DataType::Binary, true),
        Field::new("after_ipc", DataType::Binary, true),
    ])
}

fn time_value(time: Timestamp) -> Value {
    Value::Timestamp {
        value: time.0,
        unit: TimeUnit::Microsecond,
        timezone: Some("UTC".into()),
    }
}

fn batch_error(error: ArrowError) -> Status {
    error::map_status(Status::internal(error.to_string()))
}

fn singleton_binary_array(values: Buffer) -> Result<BinaryArray, ArrowError> {
    let len = values.len();
    let end = i32::try_from(len).map_err(|_| ArrowError::OffsetOverflowError(len))?;
    BinaryArray::try_new(OffsetBuffer::new(vec![0, end].into()), values, None)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn applied_image_singletons_keep_the_wire_bytes_and_the_image_reservation() {
        let image_memory = rtdb_columnar::MemoryBudget::new(1 << 20);
        let frame_memory = rtdb_columnar::MemoryBudget::new(1 << 20);
        let id = Value::I64(7);
        let cells = StructFields::from([("payload".into(), Value::Utf8("data".repeat(300)))]);
        let valid = rtdb_types::Interval::new(Timestamp(10), Timestamp(20)).unwrap();
        let image = write_change_image(&cells, &id, Some(valid), &image_memory).unwrap();
        let charge = image_memory.used_bytes();
        assert!(charge > 0);
        let pointer = image.as_ptr();
        let schema = Arc::new(Schema::new(vec![
            Field::new("present", DataType::Binary, true),
            Field::new("absent", DataType::Binary, true),
        ]));
        let legacy = RecordBatch::try_new(Arc::clone(&schema), vec![
            Arc::new(BinaryArray::from(vec![Some(image.as_ref())])),
            Arc::new(BinaryArray::from(vec![None::<&[u8]>])),
        ]).unwrap();
        let present = applied_image_array(Some(image)).unwrap();
        assert_eq!(present.value(0).as_ptr(), pointer);
        let shared = RecordBatch::try_new(Arc::clone(&schema), vec![
            Arc::new(present),
            Arc::new(applied_image_array(None).unwrap()),
        ]).unwrap();
        let frame = |batch: &RecordBatch| wire::Encoder::new(&schema, &frame_memory)
            .unwrap().batch(batch, &frame_memory).unwrap();
        assert_eq!(frame(&shared), frame(&legacy));
        assert_eq!(image_memory.used_bytes(), charge);
        drop(shared);
        assert_eq!(image_memory.used_bytes(), 0);
    }
}
