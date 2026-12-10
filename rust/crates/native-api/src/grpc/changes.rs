//! Session-backed `rtdb.v1` change-feed delivery.

use rtdb_grpc::arrow as wire;
use rtdb_grpc::status;
use std::{collections::BTreeSet, sync::Arc, time::Duration};

use arrow_array::{
    ArrayRef, BinaryArray, BooleanArray, RecordBatch, StringArray, TimestampMicrosecondArray,
    UInt64Array,
};
use arrow_buffer::{Buffer, OffsetBuffer};
use arrow_schema::{ArrowError, DataType, Field, Schema, TimeUnit as ArrowTime};
use rtdb_auth::Right;
use rtdb_history::lineage::RestoreMark;
use rtdb_database::feeds::{ChangeImages, ChangeKind, ChangeOrder, Changes};
use rtdb_session::node_runtime::Database;
use rtdb_value::{
    coord::Cut as Basis,
    id::TableRef,
    logical::TimeUnit,
    ordered::StructFields,
    timestamp::Timestamp,
    value::Value,
};
use tonic::{Response, Status};

use rtdb_wire::v1 as proto;

use crate::{
    grpc::cursor_expired,
    grpc::session_service::{MAX_CHANGE_GROUPS, MAX_WAIT, NativeCall, NativeService, Output, changes_ipc},
};

pub const PROGRESS_ONLY: &str = "changes.progress-only";
pub const APPLIED_POSITIONS: &str = "changes.applied-positions";

impl NativeService {
    pub async fn v1_changes(
        &self,
        call: NativeCall,
        request: proto::ChangesRequest,
    ) -> Result<Response<Output<proto::ChangesFrame>>, Status> {
        let database = self.wire_database(&call, proto::Layer::Merged, Right::Read).await?;
        self.applied_changes(call, database, request).await
    }

    async fn applied_changes(
        &self,
        call: NativeCall,
        database: Arc<Database>,
        request: proto::ChangesRequest,
    ) -> Result<Response<Output<proto::ChangesFrame>>, Status> {
        let progress_only = request.progress_only;
        let observe_positions = request.observe_applied_positions;
        let (page, images, context, initial, headers, cutoff) = async {
            let admitted = self.admit_attached(&call, &database, Right::Read)?;
            if observe_positions && admitted.scope().is_some() {
                return Err(status::unsupported(APPLIED_POSITIONS));
            }
            let database_id = admitted.scope().map_or_else(
                || database.database_id(),
                |scope| scope.labels.main_read_database_id(database.database_id()),
            );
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
                return Err(status::incorrect("Invalid Changes interval, limit or wait"));
            }
            let order = match proto::Order::try_from(request.order)
                .map_err(|_| status::incorrect("Unknown change order"))?
            {
                proto::Order::Ascending => ChangeOrder::Ascending,
                proto::Order::Descending => ChangeOrder::Descending,
            };
            let images = match proto::Images::try_from(request.images)
                .map_err(|_| status::incorrect("Unknown change images"))?
            {
                proto::Images::None => ChangeImages::None,
                proto::Images::Keys => ChangeImages::Keys,
                proto::Images::Before => ChangeImages::Before,
                proto::Images::After => ChangeImages::After,
                proto::Images::Both => ChangeImages::Both,
            };
            if progress_only && images != ChangeImages::None {
                return Err(status::incorrect("Progress-only Changes requires IMAGES_NONE"));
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
            let (page, context) = admitted.changes(change, call.memory()).await.map_err(rtdb_wire::grpc::anomaly)?;
            self.check_attachment(&call, &database)?;
            let initial = context.delivery_grant().await.map_err(rtdb_wire::grpc::anomaly)?;
            let (headers, cutoff) = call
                .delivery_headers(&initial, true)
                .map_err(status::map_status)?;
            Ok((page, images, context, initial, headers, cutoff))
        }
        .await?;
        let mut fields = schema().fields().to_vec();
        fields.push(Arc::new(Field::new("erased", DataType::Boolean, false)));
        if observe_positions {
            fields.push(Arc::new(Field::new("applied_position", DataType::UInt64, false)));
        }
        let schema = Arc::new(Schema::new(fields));
        let service = self.clone();
        let memory = Arc::clone(call.memory());
        let stream: Output<proto::ChangesFrame> = Box::pin(async_stream::try_stream! {
            let mut encoder = wire::Encoder::new(&schema, &memory).map_err(status::map_status)?;
            let schema_frame = changes_ipc(wire::schema_data(&schema, &memory).map_err(status::map_status)?, &memory)?;
            service.check_query_delivery(&call, &database, page.through, page.key_generation).await?;
            service.check_attachment(&call, &database)?;
            call.handoff(initial, cutoff.clone()).map_err(status::map_status)?;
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
                            (rtdb_format::SystemColumn::WrittenBasis.name(), &Value::Binary(basis.to_bytes().to_vec())),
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
                        .map_err(|error| status::map_status(Status::internal(error.to_string())))?;
                    for frame in encoder.batch(&batch, &memory).map_err(status::map_status)? {
                        let grant = context.delivery_grant().await.map_err(rtdb_wire::grpc::anomaly)?;
                        service.check_query_delivery(&call, &database, page.through, page.key_generation).await?;
                        service.check_attachment(&call, &database)?;
                        call.handoff(grant, cutoff.clone()).map_err(status::map_status)?;
                        yield changes_ipc(frame, &memory)?;
                    }
                }
            }
            let grant = context.delivery_grant().await.map_err(rtdb_wire::grpc::anomaly)?;
            service.check_query_delivery(&call, &database, page.through, page.key_generation).await?;
            service.check_attachment(&call, &database)?;
            call.handoff(grant, cutoff.clone()).map_err(status::map_status)?;
            yield proto::ChangesFrame {
                frame: Some(proto::changes_frame::Frame::Trailer(proto::ChangesTrailer {
                    through: Some(page.through.into()),
                    complete: page.complete,
                })),
            };
        });
        let mut response = Response::new(stream);
        *response.metadata_mut() = headers;
        Ok(response)
    }
}

fn restored_frame(database_id: [u8; 16], mark: RestoreMark) -> proto::ChangesFrame {
    proto::ChangesFrame {
        frame: Some(proto::changes_frame::Frame::Restored(proto::ChangesRestored {
            position: Some(Basis::new(database_id, mark.position).into()),
            cap_micros: mark.cap.0,
            at: Some(Basis::new(database_id, mark.at).into()),
        })),
    }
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
    valid: Option<rtdb_value::time::Interval>,
    memory: &Arc<rtdb_budget::memory::MemoryBudget>,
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
    memory: &Arc<rtdb_budget::memory::MemoryBudget>,
) -> Result<bytes::Bytes, Status> {
    let values = values.into_iter().collect::<Vec<_>>();
    let workspace = values.iter().try_fold(0, |size, (name, value)| {
        let bytes = value.retained_bytes().map_err(rtdb_wire::grpc::anomaly)?;
        let field = wire::add(name.len(), bytes).map_err(status::map_status)?;
        wire::add(size, field).map_err(status::map_status)
    })?;
    let _workspace = memory
        .reserve(wire::mul(workspace, 4).map_err(status::map_status)?)
        .map_err(rtdb_wire::grpc::anomaly)?;
    let (fields, columns) = values
        .into_iter()
        .map(|(name, value)| {
            let ty = value.logical_type();
            Ok((
                rtdb_columnar::to_field(name, &ty).map_err(rtdb_wire::grpc::anomaly)?,
                rtdb_columnar::build_array_refs(&ty, &[value]).map_err(rtdb_wire::grpc::anomaly)?,
            ))
        })
        .collect::<Result<Vec<_>, Status>>()?
        .into_iter()
        .unzip::<_, _, Vec<_>, Vec<_>>();
    let batch = RecordBatch::try_new(Arc::new(Schema::new(fields)), columns)
        .map_err(|error| status::map_status(Status::internal(error.to_string())))?;
    let size = wire::add(
        wire::mul(batch.get_array_memory_size(), 4).map_err(status::map_status)?,
        wire::schema_bound(batch.schema().as_ref()).map_err(status::map_status)?,
    )
    .map_err(status::map_status)?;
    let charge = memory.reserve(size).map_err(rtdb_wire::grpc::anomaly)?;
    let bytes = rtdb_format::ipc::write_stream(batch.schema_ref(), std::slice::from_ref(&batch))
        .map_err(rtdb_wire::grpc::anomaly)?;
    Ok(wire::retain(bytes, charge))
}

fn tables(names: &[String]) -> Result<BTreeSet<TableRef>, Status> {
    if !(1..=16).contains(&names.len()) {
        return Err(status::incorrect("Changes requires one to sixteen distinct tables"));
    }
    let tables = names
        .iter()
        .map(|name| {
            if name.len() > 512 {
                return Err(status::incorrect("Table name is too long"));
            }
            TableRef::parse(name).map_err(rtdb_wire::grpc::anomaly)
        })
        .collect::<Result<BTreeSet<_>, _>>()?;
    if names.len() != tables.len() {
        return Err(status::incorrect("Changes requires one to sixteen distinct tables"));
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
    status::map_status(Status::internal(error.to_string()))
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
        let image_memory = rtdb_budget::memory::MemoryBudget::new(1 << 20);
        let frame_memory = rtdb_budget::memory::MemoryBudget::new(1 << 20);
        let id = Value::I64(7);
        let cells = StructFields::from([("payload".into(), Value::Utf8("data".repeat(300)))]);
        let valid = rtdb_value::time::Interval::new(Timestamp(10), Timestamp(20)).unwrap();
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
        let frame = |batch: &RecordBatch| {
            wire::Encoder::new(&schema, &frame_memory)
                .unwrap()
                .batch(batch, &frame_memory)
                .unwrap()
        };
        assert_eq!(frame(&shared), frame(&legacy));
        assert_eq!(image_memory.used_bytes(), charge);
        drop(shared);
        assert_eq!(image_memory.used_bytes(), 0);
    }
}
