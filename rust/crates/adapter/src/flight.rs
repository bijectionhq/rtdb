use std::{
    collections::HashMap,
    future::Future,
    sync::{Arc, LazyLock},
};

use arrow_array::{Array, BinaryArray, Int64Array, RecordBatch};
use arrow_buffer::Buffer;
use arrow_flight::{FlightData, FlightDescriptor, SchemaAsIpc, flight_descriptor::DescriptorType};
use arrow_ipc::{
    Endianness, Type,
    reader::read_record_batch,
    root_as_message,
    writer::{CompressionContext, DictionaryTracker, IpcDataGenerator, IpcWriteOptions},
};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use async_stream::try_stream;
use bytes::Bytes;
use futures::{Stream, StreamExt, stream::BoxStream};
use prost::Message;
use rtdb_fold::changes::feed::Poll;
use rtdb_types::kernel::{Epoch, Incarnation};
use std::time::Duration;
use tonic::Status;

use crate::{
    ChangeWait, FeedHoldRequest,
    feed::{poll_changes, refusal},
    proto, validate,
};

static SCHEMA: LazyLock<SchemaRef> = LazyLock::new(|| {
    Arc::new(Schema::new(vec![
        Field::new("key", DataType::Binary, false),
        Field::new("value", DataType::Binary, true),
        Field::new("counter", DataType::Int64, true),
    ]))
});

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Verb {
    Submit,
    Read,
    Changes,
    Hold,
    Handoff,
}

impl Verb {
    /// Validate the command descriptor and its Arrow schema before backend admission.
    pub fn from_frame(frame: &FlightData) -> Result<Self, Status> {
        let verb = frame
            .flight_descriptor
            .as_ref()
            .and_then(Self::from_descriptor)
            .ok_or_else(|| Status::unimplemented("unknown adapter command"))?;
        check_schema(frame)?;
        Ok(verb)
    }

    pub fn from_descriptor(descriptor: &FlightDescriptor) -> Option<Self> {
        if descriptor.r#type != DescriptorType::Cmd as i32 || !descriptor.path.is_empty() {
            return None;
        }
        match descriptor.cmd.as_ref() {
            b"rtdb.adapter.v1.submit" => Some(Self::Submit),
            b"rtdb.adapter.v1.read" => Some(Self::Read),
            b"rtdb.adapter.v1.changes" => Some(Self::Changes),
            b"rtdb.adapter.v1.hold" => Some(Self::Hold),
            b"rtdb.adapter.v1.handoff" => Some(Self::Handoff),
            _ => None,
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Row<'a> {
    pub key: &'a [u8],
    pub value: Option<&'a [u8]>,
    pub counter: Option<i64>,
}

/// Arrow-buffer-backed rows. Access borrows the received byte columns.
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

    pub fn len(&self) -> usize {
        self.0.num_rows()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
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

    pub(crate) fn shared_bytes(&self, index: usize) -> Option<(Bytes, Option<Bytes>)> {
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

pub type Outcome<T> = Result<T, proto::refusal::Reason>;
pub type ReadStream = BoxStream<'static, Outcome<(proto::ReadPage, Rows)>>;
pub type ChangePoll = Poll<ChangeResponse>;

pub enum ChangeResponse {
    Page(proto::ChangePage, Rows),
    Restored {
        incarnation: Incarnation,
        cap: u64,
        at: u64,
    },
}

pub enum SubmitResult {
    Applied(proto::Applied),
    Validated(proto::Validated),
    RecordedRefusal {
        cut: proto::Cut,
        reason: proto::refusal::Reason,
    },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct WriterBinding {
    pub incarnation: Incarnation,
    pub epoch: Epoch,
}

/// Ordered Submit on one authenticated database route.
/// One resolver request evaluates the exact time, retry key, guards, branch and mutations.
/// Applied means durable and applied. Validated answers at the confirmed cut.
/// Unavailable leaves the outcome unknown.
#[async_trait::async_trait]
pub trait SubmitBackend: Send + Sync + 'static {
    /// Capture the writer for the authenticated submit exchange at admission.
    fn bind_writer(&self) -> Outcome<WriterBinding>;

    /// Confirm this binding at the ordered append. A superseded writer returns Fenced.
    async fn submit(
        &self,
        writer: WriterBinding,
        request: proto::SubmitRequest,
        rows: Rows,
    ) -> Outcome<SubmitResult>;
}

/// Kernel execution on one authenticated database route.
/// Read admits the requested ranges at one cut and carries that cut in every chunk.
/// Read and Changes enforce serving and erasure admission through row delivery.
/// Hold orders a durable feed root.
/// Handoff runs through the epoch-fenced writer port.
#[async_trait::async_trait]
pub trait Backend: SubmitBackend {
    async fn read(&self, request: proto::ReadRequest) -> Outcome<ReadStream>;
    /// Poll one authorized snapshot with the selected-feed kernel.
    /// When a restore interrupts coverage, page through its cap before returning the marker.
    async fn changes(
        &self,
        request: &proto::ChangesRequest,
        wait: ChangeWait,
    ) -> Outcome<ChangePoll>;
    /// Observe an applied position strictly above observed, including one reached before this call.
    async fn wait_for_changes(&self, request: &proto::ChangesRequest, observed: u64)
    -> Outcome<()>;
    /// Admit the requested journal, record the feed hold, and return its original applied cut.
    async fn hold(&self, request: FeedHoldRequest) -> Outcome<proto::Cut>;
    /// Return the ordered operation's authenticated predecessor epoch and committed handoff.
    /// Resolve an omitted epoch against that predecessor and claim its successor.
    async fn handoff(&self, request: proto::HandoffRequest) -> Outcome<(Epoch, proto::Handoff)>;
}

/// Serve one admitted Read exchange. The reader opens the authorized snapshot
/// and retains its delivery guard for the lifetime of the response stream.
pub fn read_exchange<F>(
    reader: impl FnOnce(proto::ReadRequest) -> F + Send + 'static,
    first: FlightData,
    requests: impl Stream<Item = Result<FlightData, Status>> + Send + 'static,
) -> Result<BoxStream<'static, Result<FlightData, Status>>, Status>
where
    F: Future<Output = Outcome<ReadStream>> + Send + 'static,
{
    if Verb::from_frame(&first)? != Verb::Read {
        return Err(Status::unimplemented("expected adapter Read command"));
    }
    Ok(read_frames(reader, requests))
}

/// Serve one admitted Submit exchange with its fixed writer binding.
pub fn submit_exchange(
    backend: impl SubmitBackend,
    first: FlightData,
    requests: impl Stream<Item = Result<FlightData, Status>> + Send + 'static,
) -> Result<BoxStream<'static, Result<FlightData, Status>>, Status> {
    if Verb::from_frame(&first)? != Verb::Submit {
        return Err(Status::unimplemented("expected adapter Submit command"));
    }
    Ok(submit_frames(backend, requests))
}

/// Serve an exchange after the Flight router has authenticated the call and
/// read its command frame. The response stream owns the backend binding.
pub fn exchange(
    backend: impl Backend,
    first: FlightData,
    requests: impl Stream<Item = Result<FlightData, Status>> + Send + 'static,
) -> Result<BoxStream<'static, Result<FlightData, Status>>, Status> {
    match Verb::from_frame(&first)? {
        Verb::Submit => Ok(submit_frames(backend, requests)),
        Verb::Read => Ok(try_stream! {
            let mut output = read_frames(|request| backend.read(request), requests);
            while let Some(frame) = output.next().await {
                yield frame?;
            }
        }
        .boxed()),
        verb => Ok(try_stream! {
            let options = IpcWriteOptions::default();
            let frame = one_request(Box::pin(requests)).await?;
            let response = unary(&backend, verb, frame, &options).await?;
            yield SchemaAsIpc::new(&SCHEMA, &options).into();
            yield response;
        }
        .boxed()),
    }
}

fn submit_frames(
    backend: impl SubmitBackend,
    requests: impl Stream<Item = Result<FlightData, Status>> + Send + 'static,
) -> BoxStream<'static, Result<FlightData, Status>> {
    let writer = backend.bind_writer();
    try_stream! {
        let options = IpcWriteOptions::default();
        let mut requests = Box::pin(requests);
        yield SchemaAsIpc::new(&SCHEMA, &options).into();
        while let Some(frame) = requests.next().await {
            let (request, rows) = decode_frame::<proto::SubmitRequest>(frame?)?;
            validate::submit(&request, &rows)?;
            use proto::{refusal::Reason, submit_reply::Outcome};
            let incarnation = request.incarnation.clone();
            let requested = request.requested_micros;
            let resolved = match &writer {
                Ok(writer) if incarnation.as_ref() == writer.incarnation.0.as_slice() =>
                    backend.submit(*writer, request, rows).await,
                Ok(_) => Err(Reason::IncarnationMismatch(proto::Empty {})),
                Err(reason) => Err(reason.clone()),
            };
            let outcome = match resolved {
                Ok(SubmitResult::Applied(applied)) => {
                    validate::applied(&applied, &incarnation, requested)?;
                    Outcome::Applied(applied)
                }
                Ok(SubmitResult::Validated(mut validated)) => {
                    validate::outcome_cut(validated.cut.as_ref(), &incarnation)?;
                    validated.requested_micros = requested;
                    Outcome::Validated(validated)
                }
                Ok(SubmitResult::RecordedRefusal { cut, reason }) => {
                    validate::recorded_refusal(&cut, &incarnation)?;
                    Outcome::Refusal(proto::Refusal {
                        recorded_cut: Some(cut),
                        ..refusal(reason)
                    })
                }
                Err(reason) => Outcome::Refusal(refusal(reason)),
            };
            let end_session = writer.is_err() || matches!(&outcome, Outcome::Refusal(proto::Refusal {
                reason: Some(Reason::Unavailable(_)
                    | Reason::Fenced(_)
                    | Reason::JournalRegressed(_)
                    | Reason::HistoryTruncated(_)
                    | Reason::IncarnationMismatch(_)
                    | Reason::Gone(_)
                    | Reason::NotHolder(_)), ..
            }));
            yield encode_frame(proto::SubmitReply { outcome: Some(outcome) }, Rows::empty(), &options)?;
            if end_session {
                break;
            }
        }
    }
    .boxed()
}

async fn one_request(
    mut requests: impl Stream<Item = Result<FlightData, Status>> + Unpin,
) -> Result<FlightData, Status> {
    let frame = requests
        .next()
        .await
        .ok_or_else(|| Status::invalid_argument("missing adapter request batch"))??;
    if requests.next().await.transpose()?.is_some() {
        return Err(Status::invalid_argument(
            "expected one adapter request batch",
        ));
    }
    Ok(frame)
}

fn read_frames<'a, F>(
    reader: impl FnOnce(proto::ReadRequest) -> F + Send + 'a,
    requests: impl Stream<Item = Result<FlightData, Status>> + Send + 'a,
) -> BoxStream<'a, Result<FlightData, Status>>
where
    F: Future<Output = Outcome<ReadStream>> + Send + 'a,
{
    try_stream! {
        let options = IpcWriteOptions::default();
        let request = decode_control(one_request(Box::pin(requests)).await?)?;
        validate::read(&request)?;
        yield SchemaAsIpc::new(&SCHEMA, &options).into();
        let mut responses = Box::pin(read(reader, request, &options));
        while let Some(response) = responses.next().await {
            yield response?;
        }
    }
    .boxed()
}

fn read<'a, F>(
    reader: impl FnOnce(proto::ReadRequest) -> F + Send + 'a,
    request: proto::ReadRequest,
    options: &'a IpcWriteOptions,
) -> impl Stream<Item = Result<FlightData, Status>> + Send + 'a
where
    F: Future<Output = Outcome<ReadStream>> + Send + 'a,
{
    use proto::read_reply::Outcome;

    try_stream! {
        let range_count = request.ranges.len();
        let keys_only = request.keys_only;
        let stream_all = request.stream_all;
        let expected_incarnation = request.incarnation.clone();
        let expected_at = request.at;
        let require_cut_evidence = request.require_cut_evidence;
        let require_row_origins = request.require_row_origins;
        let encode = |outcome, rows| encode_frame(proto::ReadReply { outcome: Some(outcome) }, rows, options);
        let mut responses = match reader(request).await {
            Ok(responses) => responses,
            Err(reason) => {
                validate::read_refusal(&reason, expected_incarnation.as_deref())?;
                yield encode(Outcome::Refusal(refusal(reason)), Rows::empty())?;
                return;
            }
        };
        let mut basis: Option<(proto::Cut, Option<proto::ReadCutEvidence>)> = None;
        loop {
            let response = responses.next().await
                .ok_or_else(|| Status::internal("adapter read ended before its terminal chunk"))?;
            let (page, rows) = match response {
                Ok(chunk) => chunk,
                Err(reason) => {
                    let incarnation = basis.as_ref()
                        .map(|(cut, _)| cut.incarnation.as_ref())
                        .or(expected_incarnation.as_deref());
                    validate::read_refusal(&reason, incarnation)?;
                    yield encode(Outcome::Refusal(refusal(reason)), Rows::empty())?;
                    break;
                }
            };
            validate::read_page(&page, &rows, range_count, keys_only)?;
            let cut = page.cut.as_ref()
                .ok_or_else(|| Status::internal("adapter read is missing its cut"))?;
            let evidence = page.evidence.as_ref();
            validate::read_provenance(cut, evidence, &page.origins, rows.len(), require_cut_evidence, require_row_origins)?;
            let admitted = basis.get_or_insert_with(|| (cut.clone(), evidence.cloned()));
            if expected_incarnation.as_ref().is_some_and(|incarnation| incarnation != &cut.incarnation)
                || expected_at.is_some_and(|position| position != cut.position)
                || &admitted.0 != cut
                || admitted.1.as_ref() != evidence
            {
                Err(Status::internal("adapter read changed its admitted cut or evidence"))?;
            }
            let complete = page.complete;
            if !stream_all && !complete {
                Err(Status::internal("bounded adapter read returned a partial chunk"))?;
            }
            yield encode(Outcome::Page(page), rows)?;
            if complete {
                break;
            }
        }
    }
}

async fn unary(
    backend: &impl Backend,
    verb: Verb,
    frame: FlightData,
    options: &IpcWriteOptions,
) -> Result<FlightData, Status> {
    match verb {
        Verb::Changes => {
            use proto::changes_reply::Outcome;
            let request: proto::ChangesRequest = decode_control(frame)?;
            validate::changes(&request)?;
            let wait =
                Duration::from_millis(u64::from(request.wait_millis)).min(Duration::from_secs(30));
            let (outcome, rows) = match poll_changes(
                wait,
                |wait| backend.changes(&request, wait),
                |observed| backend.wait_for_changes(&request, observed),
            )
            .await
            {
                Ok(ChangeResponse::Page(page, rows)) => {
                    validate::change_page(&page, &rows, &request)?;
                    (Outcome::Page(page), rows)
                }
                Ok(ChangeResponse::Restored {
                    incarnation,
                    cap,
                    at,
                }) => {
                    if request.incarnation.as_ref() != incarnation.0
                        || cap > request.after
                        || request.after >= at
                        || request.through.is_some_and(|through| at > through)
                    {
                        return Err(Status::internal("invalid adapter changes restore position"));
                    }
                    let restored = proto::Restored {
                        cap: Some(cap),
                        at: Some(at),
                    };
                    (Outcome::Restored(restored), Rows::empty())
                }
                Err(reason) => (Outcome::Refusal(refusal(reason)), Rows::empty()),
            };
            encode_frame(
                proto::ChangesReply {
                    outcome: Some(outcome),
                },
                rows,
                options,
            )
        }
        Verb::Hold => {
            use proto::hold_reply::Outcome;
            let request = FeedHoldRequest::try_from(decode_control::<proto::HoldRequest>(frame)?)?;
            let incarnation = request.incarnation;
            let after = request.after;
            let outcome = match backend.hold(request).await {
                Ok(cut) => {
                    validate::outcome_cut(Some(&cut), &incarnation.0)?;
                    if cut.position <= after.0 {
                        return Err(Status::internal("adapter hold did not follow its cursor"));
                    }
                    Outcome::Recorded(cut)
                }
                Err(reason) => Outcome::Refusal(refusal(reason)),
            };
            encode_frame(
                proto::HoldReply {
                    outcome: Some(outcome),
                },
                Rows::empty(),
                options,
            )
        }
        Verb::Handoff => {
            use proto::handoff_reply::Outcome;
            let request = decode_control(frame)?;
            validate::handoff(&request)?;
            let incarnation = request.incarnation.clone();
            let predecessor = request.from_epoch;
            let outcome = match backend.handoff(request).await {
                Ok((observed, handoff)) => {
                    validate::handoff_cut(handoff.cut.as_ref(), &incarnation)?;
                    if predecessor.is_some_and(|epoch| epoch != observed.0)
                        || observed.0.checked_add(1) != Some(handoff.epoch)
                    {
                        return Err(Status::internal(
                            "adapter handoff did not claim the next epoch",
                        ));
                    }
                    Outcome::HandedOff(handoff)
                }
                Err(reason) => Outcome::Refusal(refusal(reason)),
            };
            encode_frame(
                proto::HandoffReply {
                    outcome: Some(outcome),
                },
                Rows::empty(),
                options,
            )
        }
        Verb::Read | Verb::Submit => unreachable!("read and submit have streamed replies"),
    }
}

fn check_schema(frame: &FlightData) -> Result<(), Status> {
    let invalid = || Status::invalid_argument("expected adapter Arrow schema");
    if !frame.data_body.is_empty() || !frame.app_metadata.is_empty() {
        return Err(invalid());
    }
    let message = root_as_message(&frame.data_header).map_err(|_| invalid())?;
    let schema = message.header_as_schema().ok_or_else(invalid)?;
    let fields = schema.fields().ok_or_else(invalid)?;
    if message.bodyLength() != 0
        || schema.endianness() != Endianness::Little
        || fields.len() != SCHEMA.fields().len()
    {
        return Err(invalid());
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
            return Err(invalid());
        }
    }
    Ok(())
}

fn decode_frame<M: Message + Default>(frame: FlightData) -> Result<(M, Rows), Status> {
    let invalid =
        || Status::invalid_argument("expected an uncompressed adapter Arrow record batch");
    if frame.flight_descriptor.is_some() {
        return Err(invalid());
    }
    let message = root_as_message(&frame.data_header).map_err(|_| invalid())?;
    let batch = message.header_as_record_batch().ok_or_else(invalid)?;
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
        return Err(invalid());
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
    .map_err(|_| invalid())?;
    let control = M::decode(frame.app_metadata)
        .map_err(|_| Status::invalid_argument("invalid adapter message"))?;
    Ok((control, Rows(batch)))
}

fn decode_control<M: Message + Default>(frame: FlightData) -> Result<M, Status> {
    let (control, rows) = decode_frame(frame)?;
    if !rows.is_empty() {
        return Err(Status::invalid_argument("unexpected adapter request rows"));
    }
    Ok(control)
}

fn encode_frame(
    control: impl Message,
    rows: Rows,
    options: &IpcWriteOptions,
) -> Result<FlightData, Status> {
    let (_, encoded) = IpcDataGenerator::default()
        .encode(
            &rows.0,
            &mut DictionaryTracker::new(false),
            options,
            &mut CompressionContext::default(),
        )
        .map_err(|_| Status::internal("could not encode adapter Arrow record batch"))?;
    let mut frame: FlightData = encoded.into();
    frame.app_metadata = Bytes::from(control.encode_to_vec());
    Ok(frame)
}

#[cfg(test)]
mod tests;
