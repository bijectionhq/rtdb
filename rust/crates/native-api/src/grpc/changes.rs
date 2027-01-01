//! Session-backed `rtdb.v1` change-feed delivery.

use rtdb_grpc::flight::arrow as wire;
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
use rtdb_budget::memory::MemoryBudget;
use rtdb_adapter_feeds::feeds::{Reach, ChangeGroup, ChangeImages, ChangeKind, ChangeOrder, ChangePage, ChangeRow, Changes};
use rtdb_session::{MaterializedDelivery, node_runtime::Database};
use rtdb_storage_encoding::coord::{Cut as Basis, TimedCut};
use {rtdb_storage_encoding::{id::TableRef, logical::TimeUnit, ordered::StructFields, value::Value}, rtdb_value::timestamp::Timestamp};
use tonic::{Response, Status};

use rtdb_adapter_api::{carried::{restored_message, RestoredForm}, v1 as proto};

use crate::{
    grpc::cursor_expired,
    grpc::session_service::{MAX_CHANGE_GROUPS, MAX_WAIT, NativeCall, NativeService, Output, changes_ipc},
};

#[path = "changes_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod changes_step;
use changes_step as step;

pub const PROGRESS_ONLY: &str = "changes.progress-only";

struct OpenedChanges {
    page: ChangePage,
    images: ChangeImages,
    deliver_rows: bool,
    delivery: MaterializedDelivery,
    headers: tonic::metadata::MetadataMap,
}

impl NativeService {
    pub async fn v1_changes(
        &self,
        call: NativeCall,
        request: rtdb_adapter_api::v1::ChangesScan,
    ) -> Result<Response<Output<rtdb_adapter_api::v1::ChangesFrame>>, Status> {
        let database = self.wire_attachment(&call, Right::Read)?;
        self.applied_changes(call, database, request).await
    }

    async fn open_changes(
        &self,
        call: &NativeCall,
        database: &Arc<Database>,
        request: rtdb_adapter_api::v1::ChangesScan,
    ) -> Result<OpenedChanges, Status> {
        let admitted = self.admit_attached(call, database, Right::Read)?;
        if *admitted.reader_scope() != rtdb_domain::scope::ScopeFilter::Database {
            return Err(status::unsupported(rtdb_trust::principal::ROW_VISIBILITY));
        }
        let (change, deliver_rows) = decode_changes(request, database.database_id())?;
        let images = change.images;
        let (page, delivery) = admitted.changes(change).await.map_err(rtdb_wire::grpc::anomaly)?;
        self.check_attachment(call, database)?;
        delivery.grant().await.map_err(rtdb_wire::grpc::anomaly)?;
        let headers = call
            .delivery_headers(Some(database.serving().placed().as_ref()))
            .await
            .map_err(status::map_status)?;
        Ok(OpenedChanges { page, images, deliver_rows, delivery, headers })
    }

    async fn applied_changes(
        &self,
        call: NativeCall,
        database: Arc<Database>,
        request: rtdb_adapter_api::v1::ChangesScan,
    ) -> Result<Response<Output<rtdb_adapter_api::v1::ChangesFrame>>, Status> {
        let observe_positions = request.observe_applied_positions;
        let mut opened = self.open_changes(&call, &database, request).await?;
        let headers = std::mem::take(&mut opened.headers);
        let mut response = Response::new(self.clone().change_stream(call, database, opened, observe_positions));
        *response.metadata_mut() = headers;
        Ok(response)
    }

    async fn check_change_page(&self, delivery: &MaterializedDelivery, call: &NativeCall, database: &Arc<Database>) -> Result<(), Status> {
        delivery.grant().await.map_err(rtdb_wire::grpc::anomaly)?;
        self.renew_caller(call).await?;
        self.check_query_delivery(call, database)
    }

    fn change_stream(
        self, call: NativeCall, database: Arc<Database>, opened: OpenedChanges, observe_positions: bool,
    ) -> Output<proto::ChangesFrame> {
        let OpenedChanges { page, images, deliver_rows, delivery, .. } = opened;
        Box::pin(async_stream::try_stream! {
            use futures::TryStreamExt;
            let frames = self.change_frames(&call, &database, page, images, deliver_rows, observe_positions);
            futures::pin_mut!(frames);
            while let Some(frame) = frames.try_next().await? {
                self.check_change_page(&delivery, &call, &database).await?;
                yield frame;
            }
        })
    }

    fn change_frames<'a>(
        &'a self, call: &'a NativeCall, database: &'a Arc<Database>, page: ChangePage,
        images: ChangeImages, deliver_rows: bool, observe_positions: bool,
    ) -> impl futures::Stream<Item = Result<proto::ChangesFrame, Status>> + Send + 'a {
        async_stream::try_stream! {
            let schema = change_schema(observe_positions);
            let memory = call.memory();
            let mut encoder = wire::Encoder::new(&schema, memory).map_err(status::map_status)?;
            let database_id = bytes::Bytes::copy_from_slice(&page.through.database_id());
            let data = wire::schema_data(&schema, memory).map_err(status::map_status)?;
            yield changes_ipc(database_id.clone(), data, memory)?;
            if let Some(mark) = page.restored {
                yield restored_frame(page.through.database_id(), mark);
            }
            for (cut, row) in change_rows(page.groups, deliver_rows) {
                self.check_attachment(call, database)?;
                let batch = change_batch(&row, cut, images, observe_positions, &schema, memory)?;
                for frame in encoder.batch(&batch, memory).map_err(status::map_status)? {
                    yield changes_ipc(database_id.clone(), frame, memory)?;
                }
            }
            yield change_trailer(page.through, page.coverage.reach());
        }
    }
}

fn change_rows(groups: Vec<ChangeGroup>, deliver: bool) -> impl Iterator<Item = (TimedCut, ChangeRow)> {
    groups.into_iter().flat_map(move |group| {
        let count = step::row_limit(deliver, group.rows.len());
        group.rows.into_iter().take(count).map(move |row| (group.cut, row))
    })
}

fn change_trailer(through: Basis, reach: Reach) -> rtdb_adapter_api::v1::ChangesFrame {
    let trailer = proto::ChangesTrailer { through: Some(through.into()), complete: reach == Reach::Whole };
    rtdb_adapter_api::v1::ChangesFrame { database_id: bytes::Bytes::copy_from_slice(&through.database_id()), outcome: Some(rtdb_adapter_api::v1::changes_frame::Outcome::Trailer(trailer)) }
}

fn decode_changes(request: rtdb_adapter_api::v1::ChangesScan, database_id: [u8; 16]) -> Result<(Changes, bool), Status> {
    let tables = tables(&request.tables)?;
    let read_basis = |basis: rtdb_wire::v1::Basis| {
        let cut = Basis::from_bytes(&basis.value).map_err(|_| cursor_expired())?;
        step::basis_for_database(cut, cut.database_id() == database_id).ok_or_else(cursor_expired)
    };
    let after = request.after.map(read_basis).transpose()?;
    let until = request.until.map(read_basis).transpose()?;
    let wait = Duration::from_millis(request.wait_millis.unwrap_or_default());
    let bounds = after.zip(until).map(|(after, until)| until.order(after));
    if !step::admits_interval(wait.as_millis(), MAX_WAIT.as_millis(), request.limit, MAX_CHANGE_GROUPS, bounds) {
        return Err(status::incorrect("Invalid Changes interval, limit or wait"));
    }
    let order = change_order(request.order)?;
    let images = change_images(request.images)?;
    let deliver_rows = step::deliver_rows(request.progress_only, images)
        .ok_or_else(|| status::incorrect("Progress-only Changes requires IMAGES_NONE"))?;
    Ok((Changes { tables, after, until, order, images, limit: request.limit as usize, wait }, deliver_rows))
}

fn change_order(order: i32) -> Result<ChangeOrder, Status> {
    match proto::Order::try_from(order).map_err(|_| status::incorrect("Unknown change order"))? {
        proto::Order::Ascending => Ok(ChangeOrder::Ascending),
        proto::Order::Descending => Ok(ChangeOrder::Descending),
    }
}

fn change_images(value: i32) -> Result<ChangeImages, Status> {
    Ok(match proto::Images::try_from(value)
        .map_err(|_| status::incorrect("Unknown change images"))?
    {
        proto::Images::None => ChangeImages::None,
        proto::Images::Keys => ChangeImages::Keys,
        proto::Images::Before => ChangeImages::Before,
        proto::Images::After => ChangeImages::After,
        proto::Images::Both => ChangeImages::Both,
    })
}

fn change_schema(observe_positions: bool) -> Arc<Schema> {
    let mut fields = schema().fields().to_vec();
    fields.push(Arc::new(Field::new("erased", DataType::Boolean, false)));
    if observe_positions {
        fields.push(Arc::new(Field::new("applied_position", DataType::UInt64, false)));
    }
    Arc::new(Schema::new(fields))
}

fn change_key(include: bool, row: &ChangeRow, id: &Value, memory: &Arc<MemoryBudget>) -> Result<Option<bytes::Bytes>, Status> {
    Ok(match step::key_image(include, row.erased_written_basis, row.valid) {
        step::KeyImage::Omitted => None,
        step::KeyImage::Written(basis, valid) => Some(write_values([
            ("_id", id),
            ("_valid_from", &time_value(valid.lower())),
            ("_valid_to", &time_value(valid.upper())),
            (rtdb_schema_vocab::SystemColumn::WrittenBasis.name(), &Value::Binary(basis.to_bytes().to_vec())),
        ], memory)?),
        step::KeyImage::Id => Some(write_values([("_id", id)], memory)?),
    })
}

fn change_batch(
    row: &ChangeRow, cut: TimedCut, images: ChangeImages, observe_positions: bool,
    schema: &Arc<Schema>, memory: &Arc<MemoryBudget>,
) -> Result<RecordBatch, Status> {
    let erased = row.kind == ChangeKind::Erased;
    let include = step::row_images(images, erased);
    let id = row.id.as_value();
    let key = change_key(include.key, row, &id, memory)?;
    let encode = |image: &Arc<StructFields<Value>>| write_change_image(image, &id, row.valid, memory);
    let before = step::delivered_image(include.before, row.before.as_ref()).map(encode).transpose()?;
    let after = step::delivered_image(include.after, row.after.as_ref()).map(encode).transpose()?;
    let key = applied_image_array(key).map_err(batch_error)?;
    let before = applied_image_array(before).map_err(batch_error)?;
    let after = applied_image_array(after).map_err(batch_error)?;
    let mut columns: Vec<ArrayRef> = vec![
        Arc::new(StringArray::from(vec![format!("{}.{}", row.table.schema, row.table.table)])),
        Arc::new(TimestampMicrosecondArray::from(vec![cut.system_time.0]).with_timezone("UTC")),
        Arc::new(BooleanArray::from(vec![row.kind == ChangeKind::Opened])),
        Arc::new(key),
        Arc::new(before),
        Arc::new(after),
        Arc::new(BooleanArray::from(vec![erased])),
    ];
    if observe_positions {
        columns.push(Arc::new(UInt64Array::from(vec![cut.basis.position()])));
    }
    RecordBatch::try_new(Arc::clone(schema), columns)
        .map_err(|error| status::map_status(Status::internal(error.to_string())))
}

fn restored_frame(database_id: [u8; 16], mark: RestoreMark) -> rtdb_adapter_api::v1::ChangesFrame {
    let RestoreMark { position, cap, at } = mark;
    rtdb_adapter_api::v1::ChangesFrame {
        database_id: database_id.to_vec().into(), outcome: Some(rtdb_adapter_api::v1::changes_frame::Outcome::Restored(restored_message(RestoredForm {
            cap: position, at, cap_time: step::restore_time(position, cap.0),
        }))),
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
        step::user_cell(name.as_str() == "_id", name.as_str() == "_valid_from", name.as_str() == "_valid_to")
            .then_some((name.as_str(), value))
    }));
    write_values(values, memory)
}

fn image_allocation(bytes: Option<usize>) -> Result<usize, Status> {
    bytes.ok_or_else(|| status::map_status(status::invalid("Flight allocation size overflow")))
}

fn write_values<'a>(
    values: impl IntoIterator<Item = (&'a str, &'a Value)>,
    memory: &Arc<rtdb_budget::memory::MemoryBudget>,
) -> Result<bytes::Bytes, Status> {
    let values = values.into_iter().collect::<Vec<_>>();
    let workspace = values.iter().try_fold(0, |size, (name, value)| {
        let bytes = value.retained_bytes().map_err(rtdb_wire::grpc::anomaly)?;
        image_allocation(step::field_charge(size, name.len(), bytes))
    })?;
    let _workspace = memory
        .reserve(image_allocation(step::image_charge(workspace))?)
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
    let arrays = image_allocation(step::image_charge(batch.get_array_memory_size()))?;
    let schema = wire::schema_bound(batch.schema().as_ref()).map_err(status::map_status)?;
    let size = image_allocation(step::stream_charge(arrays, schema))?;
    let charge = memory.reserve(size).map_err(rtdb_wire::grpc::anomaly)?;
    let bytes = rtdb_ipc::write_stream(batch.schema_ref(), std::slice::from_ref(&batch), memory)
        .map_err(rtdb_wire::grpc::anomaly)?;
    Ok(wire::retain(bytes, charge))
}

fn tables(names: &[String]) -> Result<BTreeSet<TableRef>, Status> {
    if !step::allows_tables(names.len()) {
        return Err(status::incorrect("Changes requires one to sixteen distinct tables"));
    }
    let tables = names
        .iter()
        .map(|name| {
            if !step::allows_name(name.len()) {
                return Err(status::incorrect("Table name is too long"));
            }
            TableRef::parse(name).map_err(rtdb_wire::grpc::anomaly)
        })
        .collect::<Result<BTreeSet<_>, _>>()?;
    if !step::distinct(names.len(), tables.len()) {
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
    Value::instant(time.0, TimeUnit::Microsecond, "UTC")
}

fn batch_error(error: ArrowError) -> Status {
    status::map_status(Status::internal(error.to_string()))
}

fn singleton_binary_array(values: Buffer) -> Result<BinaryArray, ArrowError> {
    let len = values.len();
    let end = step::binary_end(len).ok_or(ArrowError::OffsetOverflowError(len))?;
    BinaryArray::try_new(OffsetBuffer::new(vec![0, end].into()), values, None)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn scan_and_subscription_report_the_same_restore_fields() {
        for (position, time) in [(0, None), (1, Some(99)), (4, Some(99))] {
            let frame = restored_frame([7; 16], RestoreMark { position, cap: Timestamp(99), at: 10 });
            assert_eq!(frame.database_id.as_ref(), &[7; 16]);
            let Some(rtdb_adapter_api::v1::changes_frame::Outcome::Restored(marker)) = frame.outcome else { panic!() };
            assert_eq!((marker.cap, marker.at, marker.cap_time_micros), (Some(position), Some(10), time));
        }
    }

    #[test]
    fn change_bounds_include_the_advertised_limits_and_reject_a_reversed_interval() {
        let database = [7; 16];
        let request = |position| rtdb_adapter_api::v1::ChangesScan {
            tables: vec!["public.events".into()],
            after: Some(Basis::new(database, 3).into()),
            until: Some(Basis::new(database, position).into()),
            wait_millis: Some(MAX_WAIT.as_millis() as u64),
            limit: MAX_CHANGE_GROUPS,
            order: proto::Order::Ascending as i32,
            images: proto::Images::None as i32,
            progress_only: true,
            ..Default::default()
        };
        assert!(matches!(decode_changes(request(3), database), Ok((_, false))));
        assert!(decode_changes(request(2), database).is_err());
        let mut with_images = request(4);
        with_images.images = proto::Images::Both as i32;
        assert!(decode_changes(with_images, database).is_err());
        assert_eq!(step::row_images(ChangeImages::Both, true), step::RowImages { key: true, before: false, after: false });
    }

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
