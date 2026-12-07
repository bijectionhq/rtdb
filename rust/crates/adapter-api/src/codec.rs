use std::{
    collections::HashMap,
    fmt,
    sync::{Arc, LazyLock},
};

use arrow_array::{
    Array, BinaryArray, Int64Array, RecordBatch,
    builder::{BinaryBuilder, Int64Builder},
};
use arrow_buffer::Buffer;
use arrow_flight::{FlightData, FlightDescriptor, SchemaAsIpc, flight_descriptor::DescriptorType};
use arrow_ipc::{
    Endianness, Type,
    reader::read_record_batch,
    root_as_message,
    writer::{CompressionContext, DictionaryTracker, IpcDataGenerator, IpcWriteOptions},
};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use bytes::Bytes;
use prost::Message;

static SCHEMA: LazyLock<SchemaRef> = LazyLock::new(|| {
    Arc::new(Schema::new(vec![
        Field::new("key", DataType::Binary, false),
        Field::new("value", DataType::Binary, true),
        Field::new("counter", DataType::Int64, true),
    ]))
});

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum FrameError {
    UnknownCommand,
    InvalidSchema,
    InvalidBatch,
    InvalidMessage,
    UnexpectedRows,
    Encode,
}

impl fmt::Display for FrameError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::UnknownCommand => f.write_str("unknown adapter command"),
            Self::InvalidSchema => f.write_str("expected adapter Arrow schema"),
            Self::InvalidBatch => f.write_str("expected an uncompressed adapter Arrow record batch"),
            Self::InvalidMessage => f.write_str("invalid adapter message"),
            Self::UnexpectedRows => f.write_str("unexpected adapter request rows"),
            Self::Encode => f.write_str("could not encode adapter Arrow record batch"),
        }
    }
}

impl std::error::Error for FrameError {}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Verb {
    Submit,
    Read,
    Changes,
    ChangesMany,
    SealedChanges,
    PendingRowDues,
    Hold,
    Unhold,
    Handoff,
    Erase,
    Heads,
    RetainedFootprint,
    LogicalCensus,
    PoolWatch,
    PoolHeadReplay,
    FeedPosition,
    SealsAfter,
    RestoreChain,
    ForkFilterOpening,
    GrantRoots,
    Capabilities,
    ServingScope,
    ConfirmScopes,
    WatchSession,
    Create,
    Drop,
    Fork,
    DiscardFork,
    Attach,
    Restore,
    SealTerminal,
    BindSource,
    UnbindSource,
    Suspend,
    ReadSuspension,
    Resume,
}

impl Verb {
    pub const ALL: &'static [Self] = &[
        Self::Submit,
        Self::Read,
        Self::Changes,
        Self::ChangesMany,
        Self::SealedChanges,
        Self::PendingRowDues,
        Self::Hold,
        Self::Unhold,
        Self::Handoff,
        Self::Erase,
        Self::Heads,
        Self::RetainedFootprint,
        Self::LogicalCensus,
        Self::PoolWatch,
        Self::PoolHeadReplay,
        Self::FeedPosition,
        Self::SealsAfter,
        Self::RestoreChain,
        Self::ForkFilterOpening,
        Self::GrantRoots,
        Self::Capabilities,
        Self::ServingScope,
        Self::ConfirmScopes,
        Self::WatchSession,
        Self::Create,
        Self::Drop,
        Self::Fork,
        Self::DiscardFork,
        Self::Attach,
        Self::Restore,
        Self::SealTerminal,
        Self::BindSource,
        Self::UnbindSource,
        Self::Suspend,
        Self::ReadSuspension,
        Self::Resume,
    ];

    pub fn command(self) -> &'static str {
        match self {
            Self::Submit => "rtdb.data.v1.submit",
            Self::Read => "rtdb.data.v1.read",
            Self::Changes => "rtdb.data.v1.changes",
            Self::ChangesMany => "rtdb.data.v1.changes_many",
            Self::SealedChanges => "rtdb.data.v1.sealed_changes",
            Self::PendingRowDues => "rtdb.data.v1.pending_row_dues",
            Self::Hold => "rtdb.data.v1.hold",
            Self::Unhold => "rtdb.data.v1.unhold",
            Self::Handoff => "rtdb.data.v1.handoff",
            Self::Erase => "rtdb.data.v1.erase",
            Self::RetainedFootprint => "rtdb.data.v1.retained_footprint",
            Self::LogicalCensus => "rtdb.data.v1.logical_census",
            Self::Capabilities => "rtdb.data.v1.capabilities",
            Self::Heads => "rtdb.cell.v1.heads",
            Self::SealsAfter => "rtdb.cell.v1.seals_after",
            Self::RestoreChain => "rtdb.cell.v1.restore_chain",
            Self::ForkFilterOpening => "rtdb.cell.v1.fork_filter_opening",
            Self::GrantRoots => "rtdb.cell.v1.grant_roots",
            Self::FeedPosition => "rtdb.cell.v1.feed_position",
            Self::PoolWatch => "rtdb.cell.v1.pool_watch",
            Self::PoolHeadReplay => "rtdb.cell.v1.pool_head_replay",
            Self::ServingScope => "rtdb.cell.v1.serving_scope",
            Self::ConfirmScopes => "rtdb.cell.v1.confirm_scopes",
            Self::WatchSession => "rtdb.cell.v1.watch_session",
            Self::Create => "rtdb.cell.v1.create",
            Self::Drop => "rtdb.cell.v1.drop",
            Self::Fork => "rtdb.cell.v1.fork",
            Self::DiscardFork => "rtdb.cell.v1.discard_fork",
            Self::Attach => "rtdb.cell.v1.attach",
            Self::Restore => "rtdb.cell.v1.restore",
            Self::SealTerminal => "rtdb.cell.v1.seal_terminal",
            Self::BindSource => "rtdb.cell.v1.bind_source",
            Self::UnbindSource => "rtdb.cell.v1.unbind_source",
            Self::Suspend => "rtdb.cell.v1.suspend",
            Self::ReadSuspension => "rtdb.cell.v1.read_suspension",
            Self::Resume => "rtdb.cell.v1.resume",
        }
    }

    pub fn descriptor(self) -> FlightDescriptor {
        FlightDescriptor::new_cmd(self.command().as_bytes().to_vec())
    }

    /// Validate the command descriptor and its Arrow schema before backend admission.
    pub fn from_frame(frame: &FlightData) -> Result<Self, FrameError> {
        let verb = frame
            .flight_descriptor
            .as_ref()
            .and_then(Self::from_descriptor)
            .ok_or(FrameError::UnknownCommand)?;
        check_schema(frame)?;
        Ok(verb)
    }

    pub fn from_descriptor(descriptor: &FlightDescriptor) -> Option<Self> {
        if descriptor.r#type != DescriptorType::Cmd as i32 || !descriptor.path.is_empty() {
            return None;
        }
        match descriptor.cmd.as_ref() {
            b"rtdb.data.v1.submit" => Some(Self::Submit),
            b"rtdb.data.v1.read" => Some(Self::Read),
            b"rtdb.data.v1.changes" => Some(Self::Changes),
            b"rtdb.data.v1.changes_many" => Some(Self::ChangesMany),
            b"rtdb.data.v1.sealed_changes" => Some(Self::SealedChanges),
            b"rtdb.data.v1.pending_row_dues" => Some(Self::PendingRowDues),
            b"rtdb.data.v1.hold" => Some(Self::Hold),
            b"rtdb.data.v1.unhold" => Some(Self::Unhold),
            b"rtdb.data.v1.handoff" => Some(Self::Handoff),
            b"rtdb.data.v1.erase" => Some(Self::Erase),
            b"rtdb.data.v1.retained_footprint" => Some(Self::RetainedFootprint),
            b"rtdb.data.v1.logical_census" => Some(Self::LogicalCensus),
            b"rtdb.data.v1.capabilities" => Some(Self::Capabilities),
            b"rtdb.cell.v1.heads" => Some(Self::Heads),
            b"rtdb.cell.v1.seals_after" => Some(Self::SealsAfter),
            b"rtdb.cell.v1.restore_chain" => Some(Self::RestoreChain),
            b"rtdb.cell.v1.fork_filter_opening" => Some(Self::ForkFilterOpening),
            b"rtdb.cell.v1.grant_roots" => Some(Self::GrantRoots),
            b"rtdb.cell.v1.feed_position" => Some(Self::FeedPosition),
            b"rtdb.cell.v1.pool_watch" => Some(Self::PoolWatch),
            b"rtdb.cell.v1.pool_head_replay" => Some(Self::PoolHeadReplay),
            b"rtdb.cell.v1.serving_scope" => Some(Self::ServingScope),
            b"rtdb.cell.v1.confirm_scopes" => Some(Self::ConfirmScopes),
            b"rtdb.cell.v1.watch_session" => Some(Self::WatchSession),
            b"rtdb.cell.v1.create" => Some(Self::Create),
            b"rtdb.cell.v1.drop" => Some(Self::Drop),
            b"rtdb.cell.v1.fork" => Some(Self::Fork),
            b"rtdb.cell.v1.discard_fork" => Some(Self::DiscardFork),
            b"rtdb.cell.v1.attach" => Some(Self::Attach),
            b"rtdb.cell.v1.restore" => Some(Self::Restore),
            b"rtdb.cell.v1.seal_terminal" => Some(Self::SealTerminal),
            b"rtdb.cell.v1.bind_source" => Some(Self::BindSource),
            b"rtdb.cell.v1.unbind_source" => Some(Self::UnbindSource),
            b"rtdb.cell.v1.suspend" => Some(Self::Suspend),
            b"rtdb.cell.v1.read_suspension" => Some(Self::ReadSuspension),
            b"rtdb.cell.v1.resume" => Some(Self::Resume),
            _ => None,
        }
    }

    /// Served by the control plane through `lifecycle_exchange`, not by a database route.
    pub fn is_lifecycle(self) -> bool {
        matches!(
            self,
            Self::Create
                | Self::Drop
                | Self::Fork
                | Self::DiscardFork
                | Self::Attach
                | Self::Restore
                | Self::SealTerminal
                | Self::BindSource
                | Self::UnbindSource
                | Self::Suspend
                | Self::ReadSuspension
                | Self::Resume
        )
    }

    /// Whether this command can mutate durable state.
    pub fn is_mutating(self) -> bool {
        matches!(
            self,
            Self::Submit
                | Self::Hold
                | Self::Unhold
                | Self::Handoff
                | Self::Erase
                | Self::Create
                | Self::Drop
                | Self::Fork
                | Self::DiscardFork
                | Self::Attach
                | Self::Restore
                | Self::SealTerminal
                | Self::BindSource
                | Self::UnbindSource
                | Self::Suspend
                | Self::Resume
        )
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Row<'a> {
    pub key: &'a [u8],
    pub value: Option<&'a [u8]>,
    pub counter: Option<i64>,
}

/// Arrow-buffer-backed rows. Access borrows the received byte columns.
#[derive(Clone, Debug)]
pub struct Rows(RecordBatch);

impl Rows {
    pub fn schema() -> SchemaRef {
        SCHEMA.clone()
    }

    pub fn new(batch: RecordBatch) -> Option<Self> {
        (batch.schema_ref() == &*SCHEMA).then_some(Self(batch))
    }

    pub fn empty() -> Self {
        Self(RecordBatch::new_empty(Self::schema()))
    }

    pub fn from_rows<'a>(rows: impl IntoIterator<Item = Row<'a>>) -> Self {
        let mut keys = BinaryBuilder::new();
        let mut values = BinaryBuilder::new();
        let mut counters = Int64Builder::new();
        for row in rows {
            keys.append_value(row.key);
            match row.value {
                Some(value) => values.append_value(value),
                None => values.append_null(),
            }
            match row.counter {
                Some(counter) => counters.append_value(counter),
                None => counters.append_null(),
            }
        }
        let batch = RecordBatch::try_new(
            Self::schema(),
            vec![
                Arc::new(keys.finish()),
                Arc::new(values.finish()),
                Arc::new(counters.finish()),
            ],
        )
        .expect("Rows::from_rows matches fixed adapter schema");
        Self(batch)
    }

    pub fn concat<'a>(batches: impl IntoIterator<Item = &'a Self>) -> Self {
        let mut keys = BinaryBuilder::new();
        let mut values = BinaryBuilder::new();
        let mut counters = Int64Builder::new();
        for batch in batches {
            for index in 0..batch.len() {
                if let Some(row) = batch.get(index) {
                    keys.append_value(row.key);
                    match row.value {
                        Some(value) => values.append_value(value),
                        None => values.append_null(),
                    }
                    match row.counter {
                        Some(counter) => counters.append_value(counter),
                        None => counters.append_null(),
                    }
                }
            }
        }
        let batch = RecordBatch::try_new(
            Self::schema(),
            vec![
                Arc::new(keys.finish()),
                Arc::new(values.finish()),
                Arc::new(counters.finish()),
            ],
        )
        .expect("Rows::concat matches fixed adapter schema");
        Self(batch)
    }

    pub fn len(&self) -> usize {
        self.0.num_rows()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn as_record_batch(&self) -> &RecordBatch {
        &self.0
    }

    pub fn into_record_batch(self) -> RecordBatch {
        self.0
    }

    pub fn get(&self, index: usize) -> Option<Row<'_>> {
        if index >= self.len() {
            return None;
        }
        let keys = self.0.column(0).as_any().downcast_ref::<BinaryArray>()?;
        let values = self.0.column(1).as_any().downcast_ref::<BinaryArray>()?;
        let counters = self.0.column(2).as_any().downcast_ref::<Int64Array>()?;
        Some(Row {
            key: keys.value(index),
            value: (!values.is_null(index)).then(|| values.value(index)),
            counter: (!counters.is_null(index)).then(|| counters.value(index)),
        })
    }

    pub fn shared_bytes(&self, index: usize) -> Option<(Bytes, Option<Bytes>)> {
        if index >= self.len() {
            return None;
        }
        let keys = self.0.column(0).as_any().downcast_ref::<BinaryArray>()?;
        let values = self.0.column(1).as_any().downcast_ref::<BinaryArray>()?;
        Some((
            shared_binary(keys, index),
            (!values.is_null(index)).then(|| shared_binary(values, index)),
        ))
    }
}

struct SharedArrowSlice(Buffer);

impl AsRef<[u8]> for SharedArrowSlice {
    fn as_ref(&self) -> &[u8] {
        self.0.as_slice()
    }
}

fn shared_binary(array: &BinaryArray, index: usize) -> Bytes {
    let offsets = array.value_offsets();
    let start = offsets[index] as usize;
    let end = offsets[index + 1] as usize;
    Bytes::from_owner(SharedArrowSlice(
        array.values().slice_with_length(start, end - start),
    ))
}

pub fn schema_frame(verb: Option<Verb>, options: &IpcWriteOptions) -> FlightData {
    let schema = Rows::schema();
    let mut frame: FlightData = SchemaAsIpc::new(&schema, options).into();
    frame.flight_descriptor = verb.map(Verb::descriptor);
    frame
}

pub fn check_schema(frame: &FlightData) -> Result<(), FrameError> {
    if !frame.data_body.is_empty() || !frame.app_metadata.is_empty() {
        return Err(FrameError::InvalidSchema);
    }
    let message = root_as_message(&frame.data_header).map_err(|_| FrameError::InvalidSchema)?;
    let schema = message
        .header_as_schema()
        .ok_or(FrameError::InvalidSchema)?;
    let fields = schema.fields().ok_or(FrameError::InvalidSchema)?;
    if message.bodyLength() != 0
        || schema.endianness() != Endianness::Little
        || fields.len() != SCHEMA.fields().len()
    {
        return Err(FrameError::InvalidSchema);
    }
    for (field, expected) in fields.iter().zip(SCHEMA.fields()) {
        let matching_type = match expected.data_type() {
            DataType::Binary => {
                field.type_type() == Type::Binary && field.type_as_binary().is_some()
            }
            DataType::Int64 => field
                .type_as_int()
                .is_some_and(|ty| ty.bitWidth() == 64 && ty.is_signed()),
            _ => false,
        };
        if !matching_type
            || field.name() != Some(expected.name())
            || field.nullable() != expected.is_nullable()
            || field.dictionary().is_some()
            || field
                .children()
                .is_some_and(|children| !children.is_empty())
        {
            return Err(FrameError::InvalidSchema);
        }
    }
    Ok(())
}

pub fn encode_frame(
    control: &impl Message,
    rows: &Rows,
    options: &IpcWriteOptions,
) -> Result<FlightData, FrameError> {
    let (_, encoded) = IpcDataGenerator::default()
        .encode(
            rows.as_record_batch(),
            &mut DictionaryTracker::new(false),
            options,
            &mut CompressionContext::default(),
        )
        .map_err(|_| FrameError::Encode)?;
    let mut frame: FlightData = encoded.into();
    frame.app_metadata = Bytes::from(control.encode_to_vec());
    Ok(frame)
}

pub fn decode_frame<M: Message + Default>(frame: FlightData) -> Result<(M, Rows), FrameError> {
    if frame.flight_descriptor.is_some() {
        return Err(FrameError::InvalidBatch);
    }
    let message = root_as_message(&frame.data_header).map_err(|_| FrameError::InvalidBatch)?;
    let batch = message
        .header_as_record_batch()
        .ok_or(FrameError::InvalidBatch)?;
    if batch.compression().is_some()
        || usize::try_from(message.bodyLength()).ok() != Some(frame.data_body.len())
        || batch.nodes().is_none_or(|nodes| {
            nodes.len() != 3
                || nodes.iter().any(|node| {
                    node.length() != batch.length()
                        || !(0..=node.length()).contains(&node.null_count())
                })
        })
        || batch.buffers().is_none_or(|buffers| buffers.len() != 8)
    {
        return Err(FrameError::InvalidBatch);
    }
    let body = Buffer::from(frame.data_body);
    let batch = read_record_batch(
        &body,
        batch,
        Rows::schema(),
        &HashMap::new(),
        None,
        &message.version(),
    )
    .map_err(|_| FrameError::InvalidBatch)?;
    let control = M::decode(frame.app_metadata).map_err(|_| FrameError::InvalidMessage)?;
    Ok((control, Rows(batch)))
}

pub fn decode_control<M: Message + Default>(frame: FlightData) -> Result<M, FrameError> {
    let (control, rows) = decode_frame(frame)?;
    if !rows.is_empty() {
        return Err(FrameError::UnexpectedRows);
    }
    Ok(control)
}

pub fn encode_request_frames<M: Message>(
    verb: Verb,
    requests: impl IntoIterator<Item = (M, Rows)>,
    options: &IpcWriteOptions,
) -> Result<Vec<FlightData>, FrameError> {
    let mut frames = vec![schema_frame(Some(verb), options)];
    for (message, rows) in requests {
        frames.push(encode_frame(&message, &rows, options)?);
    }
    Ok(frames)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::data::v1 as data;

    #[test]
    fn every_verb_round_trips_its_command_descriptor_and_schema_frame() {
        let options = IpcWriteOptions::default();
        for &verb in Verb::ALL {
            let frame = schema_frame(Some(verb), &options);
            assert_eq!(Verb::from_frame(&frame).unwrap(), verb);
        }
        let legacy = FlightDescriptor::new_cmd(b"rtdb.adapter.v1.submit".to_vec());
        assert_eq!(Verb::from_descriptor(&legacy), None);
    }

    #[test]
    fn frame_codec_round_trips_messages_and_nullable_rows() {
        let options = IpcWriteOptions::default();
        let request = data::SubmitRequest {
            database_id: Bytes::from_static(&[7; 16]),
            retry_key: Bytes::from_static(&[9; 16]),
            within: Some(data::HistoryWindow {
                not_before_micros: Some(100),
                before_micros: Some(200),
            }),
            ..Default::default()
        };
        let rows = Rows::from_rows([
            Row { key: b"k0", value: Some(b""), counter: None },
            Row { key: b"k1", value: None, counter: Some(-42) },
            Row { key: b"k2", value: Some(b"val"), counter: Some(7) },
        ]);
        let frame = encode_frame(&request, &rows, &options).unwrap();
        let (decoded, decoded_rows) = decode_frame::<data::SubmitRequest>(frame).unwrap();
        assert_eq!(decoded, request);
        assert_eq!(decoded_rows.len(), 3);
        assert_eq!(decoded_rows.get(0), Some(Row { key: b"k0", value: Some(b""), counter: None }));
        assert_eq!(decoded_rows.get(1), Some(Row { key: b"k1", value: None, counter: Some(-42) }));
        assert_eq!(decoded_rows.get(2), Some(Row { key: b"k2", value: Some(b"val"), counter: Some(7) }));
        assert_eq!(decoded_rows.get(3), None);
    }

    #[test]
    fn decode_control_refuses_nonempty_rows_and_descriptor_on_batch() {
        let options = IpcWriteOptions::default();
        let rows = Rows::from_rows([Row { key: b"k", value: None, counter: None }]);
        let frame = encode_frame(&data::Empty {}, &rows, &options).unwrap();
        assert_eq!(decode_control::<data::Empty>(frame).unwrap_err(), FrameError::UnexpectedRows);

        let mut with_descriptor = encode_frame(&data::Empty {}, &Rows::empty(), &options).unwrap();
        with_descriptor.flight_descriptor = Some(Verb::Read.descriptor());
        assert_eq!(
            decode_frame::<data::Empty>(with_descriptor).unwrap_err(),
            FrameError::InvalidBatch
        );
    }

    #[test]
    fn rows_concat_preserves_order_and_nullability() {
        let a = Rows::from_rows([
            Row { key: b"a0", value: Some(b"v0"), counter: None },
        ]);
        let empty = Rows::empty();
        let b = Rows::from_rows([
            Row { key: b"b0", value: None, counter: Some(3) },
            Row { key: b"b1", value: None, counter: None },
        ]);
        let combined = Rows::concat([&a, &empty, &b]);
        assert_eq!(combined.len(), 3);
        assert_eq!(combined.get(0), Some(Row { key: b"a0", value: Some(b"v0"), counter: None }));
        assert_eq!(combined.get(1), Some(Row { key: b"b0", value: None, counter: Some(3) }));
        assert_eq!(combined.get(2), Some(Row { key: b"b1", value: None, counter: None }));
    }
}
