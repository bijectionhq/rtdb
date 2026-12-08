use std::{future::Future, sync::Arc};

use arrow_flight::FlightData;
use arrow_ipc::writer::IpcWriteOptions;
use async_stream::try_stream;
use bytes::Bytes;
use futures::{Stream, StreamExt, stream::BoxStream};
use prost::Message;
use rtdb_adapter_api::codec::{self, FrameError};
pub use rtdb_adapter_api::codec::{Row, Rows, Verb};
use rtdb_session::feeds::retained_changes::feed::{Poll, Wait};
use {rtdb_value::coord::WriterEpoch, rtdb_budget::kernel::{DatabaseId as KernelDatabaseId}};

use crate::protocol::DatabaseId;
use tonic::Status;

use crate::protocol::{
    FeedHoldRequest, RefusalEffect,
    proto,
    status::{
        internal_status, invalid_request_status, status_after_handoff, status_from_external, unsupported_status,
    },
    verbs::{self, WatchRequest, WatchSubscription},
};

pub fn verb_from_frame(frame: &FlightData) -> Result<Verb, Status> {
    Verb::from_frame(frame).map_err(frame_error_status)
}

fn frame_error_status(error: FrameError) -> Status {
    match error {
        FrameError::UnknownCommand => unsupported_status("adapter.command", error.to_string()),
        FrameError::Encode => internal_status(error.to_string(), RefusalEffect::NotApplied),
        FrameError::InvalidSchema
        | FrameError::InvalidBatch
        | FrameError::InvalidMessage
        | FrameError::UnexpectedRows => invalid_request_status(error.to_string()),
    }
}

pub type Outcome<T> = Result<T, proto::refusal::Reason>;
pub type ReadStream = BoxStream<'static, Outcome<proto::ReadPage>>;
pub type ChangePoll = Poll<RowChangeResponse>;

/// One poll of a typed change feed.
pub enum RowChangeResponse {
    Page(proto::RowChangePage),
    /// The marker of the restore whose record is at `at`, for a cursor in `[cap, at)`.
    Restored {
        cap: u64,
        at: u64,
        cap_time_micros: Option<i64>,
    },
}

/// What an erase's status is.
#[derive(Clone, Debug, PartialEq)]
pub enum EraseStatus {
    /// Masked at `erased`; the physical purge is aimed at `target_micros` and owed by `erase_by_micros`.
    Pending { erased: proto::Cut, target_micros: i64, erase_by_micros: i64 },
    Purged(proto::PurgeReceipt),
}

#[derive(Clone, Debug, PartialEq)]
pub enum PendingRowDuesResponse {
    Page(proto::PendingRowDuesPage),
    /// A continuation cursor predated an in-place restore recorded at `at` back to `cap`.
    Restored {
        cap: u64,
        at: u64,
        cap_time_micros: Option<i64>,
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

/// The writer an admitted submit exchange is bound to: its database, the log it appends to, and its epoch.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct WriterBinding {
    pub database: DatabaseId,
    pub db_log: KernelDatabaseId,
    pub epoch: WriterEpoch,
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
        wire_bytes: usize,
    ) -> Outcome<SubmitResult>;
}

/// The status of an erase a typed submit recorded, on one authenticated database route.
#[async_trait::async_trait]
pub trait EraseBackend: Send + Sync + 'static {
    /// Whether the erase the id names is purged, and its purge receipt. A malformed id is refused InvalidRequest, and one
    /// naming a position not yet applied NoDecision.
    async fn erase_status(&self, request: proto::EraseStatusRequest) -> Outcome<EraseStatus>;
}

/// Feed holds on one authenticated database route.
#[async_trait::async_trait]
pub trait HoldBackend: Send + Sync + 'static {
    /// Admit the requested log, record the feed hold, and return its applied cut, which follows the cursor.
    /// The hold expires once the folded keeper-witnessed lower bound reaches its `until`.
    async fn hold(&self, request: FeedHoldRequest) -> Outcome<proto::Cut>;

    /// Release the caller's hold in the admitted database. An absent hold succeeds.
    async fn unhold(&self, hold_id: u64) -> Outcome<()>;
}

/// The writer handoff on one authenticated database route, through the epoch-fenced writer port.
#[async_trait::async_trait]
pub trait HandoffBackend: Send + Sync + 'static {
    /// Return the ordered operation's authenticated predecessor epoch and committed handoff.
    /// Resolve an omitted epoch against that predecessor and claim its successor.
    async fn handoff(&self, request: proto::HandoffRequest) -> Outcome<(WriterEpoch, proto::Handoff)>;
}

/// The control plane's lifecycle actions. Each is idempotent under the request's retry key.
#[async_trait::async_trait]
pub trait LifecycleBackend: Send + Sync + 'static {
    /// Create a database, born parked under its name with its history window.
    async fn create(&self, request: proto::CreateRequest) -> Outcome<proto::Created>;
    async fn drop_database(&self, request: proto::DropRequest) -> Outcome<proto::Dropped>;
    async fn fork(&self, request: proto::ForkRequest) -> Outcome<proto::Forked>;
    async fn discard_fork(&self, request: proto::ForkRequest) -> Outcome<proto::ForkDiscarded>;
    async fn attach(&self, request: proto::AttachRequest) -> Outcome<proto::Created>;
    /// Restore the database in place, keeping its id.
    async fn restore(&self, request: proto::RestoreRequest) -> Outcome<proto::RestoreDone>;
    /// Seal the database terminally in favour of its successor (TERM-v1): one decision under the retry key, which an
    /// ordered or replayed identical request answers again.
    async fn seal_terminal(&self, request: proto::SealTerminalRequest) -> Outcome<proto::TerminalSealed>;
    /// Bind the database's external source, replacing the one it runs.
    async fn bind_source(&self, request: proto::BindSourceRequest) -> Outcome<proto::SourceBound>;
    /// Stop the database's external source.
    async fn unbind_source(&self, request: proto::UnbindSourceRequest) -> Outcome<proto::SourceUnbound>;
    /// Park the database and record that it admits no commit until a resume, keyed by its serving scope.
    async fn suspend(&self, request: proto::SuspendRequest) -> Outcome<proto::SuspensionReceipt>;
    /// The scope's suspension as recorded, waking nothing: `Ok(None)` when nothing suspends it.
    async fn read_suspension(&self, request: proto::ReadSuspensionRequest) -> Outcome<SuspensionRead>;
    /// Clear the scope's suspension and admit a new writer epoch at the current head.
    async fn resume(&self, request: proto::ResumeRequest) -> Outcome<proto::ResumptionReceipt>;
}

#[async_trait::async_trait]
impl LifecycleBackend for Box<dyn LifecycleBackend> {
    async fn create(&self, request: proto::CreateRequest) -> Outcome<proto::Created> { (**self).create(request).await }
    async fn drop_database(&self, request: proto::DropRequest) -> Outcome<proto::Dropped> { (**self).drop_database(request).await }
    async fn fork(&self, request: proto::ForkRequest) -> Outcome<proto::Forked> { (**self).fork(request).await }
    async fn discard_fork(&self, request: proto::ForkRequest) -> Outcome<proto::ForkDiscarded> { (**self).discard_fork(request).await }
    async fn attach(&self, request: proto::AttachRequest) -> Outcome<proto::Created> { (**self).attach(request).await }
    async fn restore(&self, request: proto::RestoreRequest) -> Outcome<proto::RestoreDone> { (**self).restore(request).await }
    async fn seal_terminal(&self, request: proto::SealTerminalRequest) -> Outcome<proto::TerminalSealed> {
        (**self).seal_terminal(request).await
    }
    async fn bind_source(&self, request: proto::BindSourceRequest) -> Outcome<proto::SourceBound> { (**self).bind_source(request).await }
    async fn unbind_source(&self, request: proto::UnbindSourceRequest) -> Outcome<proto::SourceUnbound> { (**self).unbind_source(request).await }
    async fn suspend(&self, request: proto::SuspendRequest) -> Outcome<proto::SuspensionReceipt> { (**self).suspend(request).await }
    async fn read_suspension(&self, request: proto::ReadSuspensionRequest) -> Outcome<SuspensionRead> {
        (**self).read_suspension(request).await
    }
    async fn resume(&self, request: proto::ResumeRequest) -> Outcome<proto::ResumptionReceipt> { (**self).resume(request).await }
}

#[derive(Clone, Debug, PartialEq)]
pub enum SuspensionRead {
    Running(proto::ServingScope),
    Suspended(proto::SuspensionReceipt),
}

pub type Subscription = BoxStream<'static, rtdb_value::error::Result<proto::SubscriptionEvent>>;
pub type PoolFeedSubscription = BoxStream<'static, Outcome<proto::PoolWatchPage>>;

/// The batched head read, served with no database route: each database is authorized and answered on its own, and none
/// is woken.
#[async_trait::async_trait]
pub trait HeadsBackend: Send + Sync + 'static {
    /// One evidence per query, in query order. A database the principal may not read is refused `Unauthorized` in its
    /// own entry; a refusal of the whole read is for the read itself, such as `Unavailable`.
    async fn heads(&self, queries: Vec<proto::HeadQuery>) -> Outcome<Vec<proto::HeadEvidence>>;
    async fn retained_footprint(&self, _queries: Vec<proto::HeadQuery>) -> Outcome<Vec<proto::RetainedFootprintEntry>> {
        Err(proto::refusal::Reason::Unavailable(proto::Empty {}))
    }
    async fn logical_census(&self, _queries: Vec<proto::LogicalCensusQuery>) -> Outcome<Vec<proto::LogicalCensusEntry>> {
        Err(proto::refusal::Reason::Unavailable(proto::Empty {}))
    }
    async fn serving_scope(&self, database_id: Bytes) -> Outcome<proto::ServingScope>;
    async fn subscribe(&self, _request: proto::SubscribeRequest, _memory: Arc<rtdb_budget::memory::MemoryBudget>) -> rtdb_value::error::Result<Subscription> {
        Err(rtdb_value::error::Anomaly::unsupported("rtdb.adapter/subscribe", "This listener has no subscription source"))
    }
    async fn pool_watch(&self, request: proto::PoolWatchRequest) -> Outcome<proto::PoolWatchPage>;
    async fn pool_head_replay(&self, request: proto::PoolHeadReplayRequest) -> Outcome<proto::PoolHeadReplayPage>;
    async fn subscribe_feed(
        &self, _selection: proto::PoolWatchRequest, _memory: Arc<rtdb_budget::memory::MemoryBudget>,
    ) -> Outcome<PoolFeedSubscription> {
        Err(proto::refusal::Reason::Unavailable(proto::Empty {}))
    }
    async fn feed_position(&self, request: proto::FeedPositionRequest) -> Outcome<proto::PoolWatchPosition>;
    async fn seals_after(&self, request: proto::SealsAfterRequest) -> Outcome<proto::SealsAfterPage>;
    async fn restore_chain(&self, _request: proto::RestoreChainRequest) -> Outcome<proto::RestoreChainPage> {
        Err(proto::refusal::Reason::Unavailable(proto::Empty {}))
    }
    async fn pending_row_dues(&self, _request: proto::PendingRowDuesRequest) -> Outcome<PendingRowDuesResponse> {
        Err(proto::refusal::Reason::Unavailable(proto::Empty {}))
    }
    async fn sealed_changes(&self, _request: proto::SealedChangesRequest) -> Outcome<RowChangeResponse> {
        Err(proto::refusal::Reason::Unavailable(proto::Empty {}))
    }
    async fn fork_filter_opening(&self, _request: proto::ForkFilterOpeningRequest) -> Outcome<proto::ForkFilterOpening> {
        Err(proto::refusal::Reason::Unavailable(proto::Empty {}))
    }
    async fn grant_roots(&self, _request: proto::GrantRootsRequest) -> Outcome<proto::GrantRootSet> {
        Err(proto::refusal::Reason::Unavailable(proto::Empty {}))
    }
}

#[async_trait::async_trait]
impl HeadsBackend for Box<dyn HeadsBackend> {
    async fn heads(&self, queries: Vec<proto::HeadQuery>) -> Outcome<Vec<proto::HeadEvidence>> { (**self).heads(queries).await }
    async fn retained_footprint(&self, queries: Vec<proto::HeadQuery>) -> Outcome<Vec<proto::RetainedFootprintEntry>> {
        (**self).retained_footprint(queries).await
    }
    async fn logical_census(&self, queries: Vec<proto::LogicalCensusQuery>) -> Outcome<Vec<proto::LogicalCensusEntry>> {
        (**self).logical_census(queries).await
    }
    async fn serving_scope(&self, database_id: Bytes) -> Outcome<proto::ServingScope> { (**self).serving_scope(database_id).await }
    async fn subscribe(&self, request: proto::SubscribeRequest, memory: Arc<rtdb_budget::memory::MemoryBudget>) -> rtdb_value::error::Result<Subscription> {
        (**self).subscribe(request, memory).await
    }
    async fn pool_watch(&self, request: proto::PoolWatchRequest) -> Outcome<proto::PoolWatchPage> { (**self).pool_watch(request).await }
    async fn pool_head_replay(&self, request: proto::PoolHeadReplayRequest) -> Outcome<proto::PoolHeadReplayPage> { (**self).pool_head_replay(request).await }
    async fn subscribe_feed(
        &self, selection: proto::PoolWatchRequest, memory: Arc<rtdb_budget::memory::MemoryBudget>,
    ) -> Outcome<PoolFeedSubscription> {
        (**self).subscribe_feed(selection, memory).await
    }
    async fn feed_position(&self, request: proto::FeedPositionRequest) -> Outcome<proto::PoolWatchPosition> { (**self).feed_position(request).await }
    async fn seals_after(&self, request: proto::SealsAfterRequest) -> Outcome<proto::SealsAfterPage> { (**self).seals_after(request).await }
    async fn restore_chain(&self, request: proto::RestoreChainRequest) -> Outcome<proto::RestoreChainPage> { (**self).restore_chain(request).await }
    async fn pending_row_dues(&self, request: proto::PendingRowDuesRequest) -> Outcome<PendingRowDuesResponse> {
        (**self).pending_row_dues(request).await
    }
    async fn sealed_changes(&self, request: proto::SealedChangesRequest) -> Outcome<RowChangeResponse> { (**self).sealed_changes(request).await }
    async fn fork_filter_opening(&self, request: proto::ForkFilterOpeningRequest) -> Outcome<proto::ForkFilterOpening> {
        (**self).fork_filter_opening(request).await
    }
    async fn grant_roots(&self, request: proto::GrantRootsRequest) -> Outcome<proto::GrantRootSet> { (**self).grant_roots(request).await }
}

/// Kernel execution on one authenticated database route.
/// Read admits the requested ranges at one cut and carries that cut in every chunk.
/// Read and Changes enforce serving and erasure admission through row delivery.
/// Hold orders a durable feed root.
/// Handoff runs through the epoch-fenced writer port.
#[async_trait::async_trait]
pub trait Backend: SubmitBackend + EraseBackend + HoldBackend + HandoffBackend + ChangesBackend {
    async fn read(&self, request: proto::ReadRequest) -> Outcome<ReadStream>;
}

/// The selected change feed on one authenticated database route.
#[async_trait::async_trait]
pub trait ChangesBackend: Send + Sync + 'static {
    fn monotonic(&self) -> &dyn rtdb_effects::Monotonic;

    /// Poll one authorized snapshot with the selected-feed kernel.
    /// A cursor before a restore's cap pages through the cap and no further; a cursor in `[cap, at)` returns its
    /// marker and never a page. `rtdb_fold_persisted::history::DbHead::feed_restore` decides which over the snapshot's fold.
    async fn changes(
        &self,
        request: &proto::ChangesRequest,
        wait: Wait,
    ) -> Outcome<ChangePoll>;
    /// Observe an applied position strictly above observed, including one reached before this call.
    async fn wait_for_changes(&self, request: &proto::ChangesRequest, observed: u64)
    -> Outcome<()>;
}

/// Serve one admitted Read exchange on the route bound to `bound`. The reader opens the authorized snapshot
/// and retains its delivery guard for the lifetime of the response stream.
pub fn read_exchange<F>(
    bound: DatabaseId,
    reader: impl FnOnce(proto::ReadRequest) -> F + Send + 'static,
    first: FlightData,
    requests: impl Stream<Item = Result<FlightData, Status>> + Send + 'static,
) -> Result<BoxStream<'static, Result<FlightData, Status>>, Status>
where
    F: Future<Output = Outcome<ReadStream>> + Send + 'static,
{
    if verb_from_frame(&first)? != Verb::Read {
        return Err(unsupported_status("adapter.command", "expected adapter Read command"));
    }
    Ok(read_frames(bound, reader, requests))
}

/// Serve one admitted Submit exchange with its fixed writer binding.
pub fn submit_exchange(
    backend: impl SubmitBackend,
    first: FlightData,
    requests: impl Stream<Item = Result<FlightData, Status>> + Send + 'static,
) -> Result<BoxStream<'static, Result<FlightData, Status>>, Status> {
    if verb_from_frame(&first)? != Verb::Submit {
        return Err(unsupported_status("adapter.command", "expected adapter Submit command"));
    }
    Ok(submit_frames(backend, requests))
}

/// Serve one admitted EraseStatus exchange on the route bound to `bound`.
pub fn erase_status_exchange(
    bound: DatabaseId,
    backend: impl EraseBackend,
    first: FlightData,
    requests: impl Stream<Item = Result<FlightData, Status>> + Send + 'static,
) -> Result<BoxStream<'static, Result<FlightData, Status>>, Status> {
    if verb_from_frame(&first)? != Verb::EraseStatus {
        return Err(unsupported_status("adapter.command", "expected adapter EraseStatus command"));
    }
    Ok(unary_frames(requests, move |frame, options| async move {
        erase_status(bound, &backend, frame, &options).await
    }))
}

/// Serve one admitted Hold or Unhold exchange on the route bound to `bound`.
pub fn hold_exchange(
    bound: DatabaseId,
    backend: impl HoldBackend,
    first: FlightData,
    requests: impl Stream<Item = Result<FlightData, Status>> + Send + 'static,
) -> Result<BoxStream<'static, Result<FlightData, Status>>, Status> {
    match verb_from_frame(&first)? {
        Verb::Hold => Ok(unary_frames(requests, move |frame, options| async move {
            hold(bound, &backend, frame, &options).await
        })),
        Verb::Unhold => Ok(unary_frames(requests, move |frame, options| async move {
            unhold(bound, &backend, frame, &options).await
        })),
        _ => Err(unsupported_status("adapter.command", "expected adapter Hold or Unhold command")),
    }
}

/// Serve one admitted Handoff exchange on the route bound to `bound`.
pub fn handoff_exchange(
    bound: DatabaseId,
    backend: impl HandoffBackend,
    first: FlightData,
    requests: impl Stream<Item = Result<FlightData, Status>> + Send + 'static,
) -> Result<BoxStream<'static, Result<FlightData, Status>>, Status> {
    if verb_from_frame(&first)? != Verb::Handoff {
        return Err(unsupported_status("adapter.command", "expected adapter Handoff command"));
    }
    Ok(unary_frames(requests, move |frame, options| async move {
        handoff(bound, &backend, frame, &options).await
    }))
}

/// Serve one admitted Changes exchange on the route bound to `bound`.
pub fn changes_exchange(
    bound: DatabaseId,
    backend: impl ChangesBackend,
    first: FlightData,
    requests: impl Stream<Item = Result<FlightData, Status>> + Send + 'static,
) -> Result<BoxStream<'static, Result<FlightData, Status>>, Status> {
    if verb_from_frame(&first)? != Verb::Changes {
        return Err(unsupported_status("adapter.command", "expected adapter Changes command"));
    }
    Ok(unary_frames(requests, move |frame, options| async move {
        changes(bound, &backend, frame, &options).await
    }))
}

/// Serve one lifecycle exchange on the control plane, which resolves the named database itself.
pub fn lifecycle_exchange(
    backend: impl LifecycleBackend,
    first: FlightData,
    requests: impl Stream<Item = Result<FlightData, Status>> + Send + 'static,
) -> Result<BoxStream<'static, Result<FlightData, Status>>, Status> {
    let verb = verb_from_frame(&first)?;
    if !verb.is_lifecycle() {
        return Err(unsupported_status("adapter.command", "expected an adapter lifecycle command"));
    }
    Ok(unary_frames(requests, move |frame, options| async move {
        lifecycle(&backend, verb, frame, &options).await
    }))
}

/// Serve one heads exchange, which names its databases itself and binds no route.
pub fn heads_exchange(
    backend: impl HeadsBackend,
    first: FlightData,
    requests: impl Stream<Item = Result<FlightData, Status>> + Send + 'static,
) -> Result<BoxStream<'static, Result<FlightData, Status>>, Status> {
    let verb = verb_from_frame(&first)?;
    if !matches!(verb, Verb::Heads | Verb::RetainedFootprint | Verb::LogicalCensus | Verb::PoolWatch | Verb::PoolHeadReplay | Verb::FeedPosition | Verb::SealsAfter | Verb::RestoreChain | Verb::SealedChanges | Verb::PendingRowDues | Verb::ForkFilterOpening
        | Verb::GrantRoots | Verb::Capabilities | Verb::ServingScope | Verb::ConfirmScopes)
    {
        return Err(unsupported_status("adapter.command", "expected an adapter directory read"));
    }
    Ok(unary_frames(requests, move |frame, options| async move {
        directory(&backend, verb, frame, &options).await
    }))
}

/// Serve an exchange after the Flight router has authenticated the call, bound it to the database `bound`, and
/// read its command frame. The response stream owns the backend binding. Lifecycle commands belong to
/// `lifecycle_exchange`.
pub fn exchange(
    bound: DatabaseId,
    backend: impl Backend,
    first: FlightData,
    requests: impl Stream<Item = Result<FlightData, Status>> + Send + 'static,
) -> Result<BoxStream<'static, Result<FlightData, Status>>, Status> {
    match verb_from_frame(&first)? {
        Verb::Submit => Ok(submit_frames(backend, requests)),
        Verb::Read => Ok(try_stream! {
            let mut output = read_frames(bound, |request| backend.read(request), requests);
            while let Some(frame) = output.next().await {
                yield frame?;
            }
        }
        .boxed()),
        verb if verb.is_lifecycle() => Err(unsupported_status(
            "adapter.lifecycle",
            "adapter lifecycle commands are served by the control plane",
        )),
        Verb::Heads | Verb::RetainedFootprint | Verb::LogicalCensus | Verb::PoolWatch | Verb::PoolHeadReplay | Verb::FeedPosition | Verb::SealsAfter | Verb::RestoreChain | Verb::SealedChanges | Verb::PendingRowDues | Verb::ForkFilterOpening | Verb::GrantRoots | Verb::Capabilities | Verb::ServingScope | Verb::ConfirmScopes | Verb::WatchSession => Err(unsupported_status(
            "adapter.directory",
            "adapter directory reads are served without a database route",
        )),
        verb => Ok(unary_frames(requests, move |frame, options| async move {
            unary(bound, &backend, verb, frame, &options).await
        })),
    }
}

/// Serve one watch session: the command frame names the verb, each later frame carries one command.
pub fn watch_session_exchange<F, Admit>(
    first: FlightData,
    requests: impl Stream<Item = Result<FlightData, Status>> + Send + 'static,
    memory: Arc<rtdb_budget::memory::MemoryBudget>,
    subscribe: Admit,
) -> Result<BoxStream<'static, Result<FlightData, Status>>, Status>
where
    F: Future<Output = Outcome<WatchSubscription>> + Send,
    Admit: FnMut(WatchRequest, Arc<rtdb_budget::memory::MemoryBudget>) -> F + Send + 'static,
{
    if verb_from_frame(&first)? != Verb::WatchSession {
        return Err(invalid_request_status("Expected the watch_session command"));
    }
    let commands = requests.map(|frame| {
        let frame = frame.map_err(|error| status_from_external(error, RefusalEffect::NotApplied))?;
        let frame_bytes = frame.encoded_len();
        if frame_bytes > verbs::MAX_WATCH_COMMAND_BYTES {
            return Err(verbs::watch_command_too_large());
        }
        Ok((decode_control::<proto::WatchSessionRequest>(frame)?, frame_bytes))
    });
    let mut replies = verbs::watch_session(commands, memory, subscribe);
    Ok(try_stream! {
        let options = IpcWriteOptions::default();
        yield codec::schema_frame(None, &options);
        while let Some(reply) = replies.next().await {
            yield encode_frame(reply?, Rows::empty(), &options)?;
        }
    }.boxed())
}

/// One request in, the reply schema and one reply out.
fn unary_frames<F>(
    requests: impl Stream<Item = Result<FlightData, Status>> + Send + 'static,
    reply: impl FnOnce(FlightData, IpcWriteOptions) -> F + Send + 'static,
) -> BoxStream<'static, Result<FlightData, Status>>
where
    F: Future<Output = Result<FlightData, Status>> + Send + 'static,
{
    try_stream! {
        let options = IpcWriteOptions::default();
        let frame = one_request(Box::pin(requests)).await?;
        let response = reply(frame, options.clone()).await?;
        yield codec::schema_frame(None, &options);
        yield response;
    }
    .boxed()
}

fn submit_frames(
    backend: impl SubmitBackend,
    requests: impl Stream<Item = Result<FlightData, Status>> + Send + 'static,
) -> BoxStream<'static, Result<FlightData, Status>> {
    let mut session = verbs::SubmitSession::new(backend);
    try_stream! {
        let options = IpcWriteOptions::default();
        let mut requests = Box::pin(requests);
        yield codec::schema_frame(None, &options);
        while let Some(frame) = requests.next().await {
            let frame = frame.map_err(|error| status_from_external(error, RefusalEffect::NotApplied))?;
            let wire_bytes = frame.encoded_len();
            let request = decode_control::<proto::SubmitRequest>(frame)?;
            let submitted = session.submit(request, wire_bytes).await?;
            let encoded = encode_frame(submitted.reply, Rows::empty(), &options);
            yield encoded_after(Verb::Submit, submitted.handed_off, encoded)?;
            if submitted.end_session {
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
        .ok_or_else(|| invalid_request_status("missing adapter request batch"))?
        .map_err(|error| status_from_external(error, RefusalEffect::NotApplied))?;
    if requests
        .next()
        .await
        .transpose()
        .map_err(|error| status_from_external(error, RefusalEffect::NotApplied))?
        .is_some()
    {
        return Err(invalid_request_status(
            "expected one adapter request batch",
        ));
    }
    Ok(frame)
}

fn read_frames<'a, F>(
    bound: DatabaseId,
    reader: impl FnOnce(proto::ReadRequest) -> F + Send + 'a,
    requests: impl Stream<Item = Result<FlightData, Status>> + Send + 'a,
) -> BoxStream<'a, Result<FlightData, Status>>
where
    F: Future<Output = Outcome<ReadStream>> + Send + 'a,
{
    try_stream! {
        let options = IpcWriteOptions::default();
        let request = decode_control(one_request(Box::pin(requests)).await?)?;
        let mut replies = Box::pin(verbs::read(bound, reader, request)?);
        yield codec::schema_frame(None, &options);
        while let Some(reply) = replies.next().await {
            yield encode_frame(reply?, Rows::empty(), &options)?;
        }
    }
    .boxed()
}

/// An encoded reply; a verb that handed its request to a mutating backend reports an encoding failure as one that
/// may have applied.
fn encoded_after(verb: Verb, handed_off: bool, encoded: Result<FlightData, Status>) -> Result<FlightData, Status> {
    if handed_off { encoded.map_err(|error| status_after_handoff(verb, error)) } else { encoded }
}

async fn unary(
    bound: DatabaseId,
    backend: &impl Backend,
    verb: Verb,
    frame: FlightData,
    options: &IpcWriteOptions,
) -> Result<FlightData, Status> {
    match verb {
        Verb::Changes => changes(bound, backend, frame, options).await,
        Verb::Hold => hold(bound, backend, frame, options).await,
        Verb::Unhold => unhold(bound, backend, frame, options).await,
        Verb::Handoff => handoff(bound, backend, frame, options).await,
        Verb::EraseStatus => erase_status(bound, backend, frame, options).await,
        Verb::Read | Verb::Submit => unreachable!("read and submit have streamed replies"),
        Verb::Heads | Verb::RetainedFootprint | Verb::LogicalCensus | Verb::PoolWatch | Verb::PoolHeadReplay | Verb::FeedPosition | Verb::SealsAfter | Verb::RestoreChain | Verb::SealedChanges | Verb::PendingRowDues | Verb::ForkFilterOpening | Verb::GrantRoots
        | Verb::Capabilities | Verb::ServingScope | Verb::ConfirmScopes | Verb::WatchSession => {
            unreachable!("directory exchanges are served by heads_exchange")
        }
        Verb::Create | Verb::Drop | Verb::Fork | Verb::DiscardFork | Verb::Attach | Verb::Restore | Verb::SealTerminal | Verb::BindSource | Verb::UnbindSource
        | Verb::Suspend | Verb::ReadSuspension | Verb::Resume => {
            unreachable!("lifecycle commands are served by lifecycle_exchange")
        }
    }
}

async fn changes(
    bound: DatabaseId,
    backend: &impl ChangesBackend,
    frame: FlightData,
    options: &IpcWriteOptions,
) -> Result<FlightData, Status> {
    encode_frame(verbs::changes(bound, backend, decode_control(frame)?).await?, Rows::empty(), options)
}

async fn handoff(
    bound: DatabaseId,
    backend: &impl HandoffBackend,
    frame: FlightData,
    options: &IpcWriteOptions,
) -> Result<FlightData, Status> {
    let answered = verbs::handoff(bound, backend, decode_control(frame)?).await?;
    encoded_after(Verb::Handoff, answered.handed_off, encode_frame(answered.reply, Rows::empty(), options))
}

async fn hold(
    bound: DatabaseId,
    backend: &impl HoldBackend,
    frame: FlightData,
    options: &IpcWriteOptions,
) -> Result<FlightData, Status> {
    let answered = verbs::hold(bound, backend, decode_control(frame)?).await?;
    encoded_after(Verb::Hold, answered.handed_off, encode_frame(answered.reply, Rows::empty(), options))
}

async fn unhold(
    bound: DatabaseId,
    backend: &impl HoldBackend,
    frame: FlightData,
    options: &IpcWriteOptions,
) -> Result<FlightData, Status> {
    let answered = verbs::unhold(bound, backend, decode_control(frame)?).await?;
    encoded_after(Verb::Unhold, answered.handed_off, encode_frame(answered.reply, Rows::empty(), options))
}

async fn erase_status(
    bound: DatabaseId,
    backend: &impl EraseBackend,
    frame: FlightData,
    options: &IpcWriteOptions,
) -> Result<FlightData, Status> {
    encode_frame(verbs::erase_status(bound, backend, decode_control(frame)?).await?, Rows::empty(), options)
}

async fn directory(
    backend: &impl HeadsBackend,
    verb: Verb,
    frame: FlightData,
    options: &IpcWriteOptions,
) -> Result<FlightData, Status> {
    let rows = Rows::empty;
    match verb {
        Verb::ServingScope => encode_frame(verbs::serving_scope(backend, decode_control(frame)?).await?, rows(), options),
        Verb::RetainedFootprint => encode_frame(verbs::retained_footprint(backend, decode_control(frame)?).await?, rows(), options),
        Verb::LogicalCensus => encode_frame(verbs::logical_census(backend, decode_control(frame)?).await?, rows(), options),
        Verb::ConfirmScopes => encode_frame(verbs::confirm_scopes(backend, decode_control(frame)?).await?, rows(), options),
        Verb::SealsAfter => encode_frame(verbs::seals_after(backend, decode_control(frame)?).await?, rows(), options),
        Verb::RestoreChain => encode_frame(verbs::restore_chain(backend, decode_control(frame)?).await?, rows(), options),
        Verb::SealedChanges => encode_frame(verbs::sealed_changes(backend, decode_control(frame)?).await?, rows(), options),
        Verb::PendingRowDues => encode_frame(verbs::pending_row_dues(backend, decode_control(frame)?).await?, rows(), options),
        Verb::ForkFilterOpening => encode_frame(verbs::fork_filter_opening(backend, decode_control(frame)?).await?, rows(), options),
        Verb::GrantRoots => encode_frame(verbs::grant_roots(backend, decode_control(frame)?).await?, rows(), options),
        Verb::Capabilities => {
            let _: proto::Empty = decode_control(frame)?;
            encode_frame(verbs::capabilities(), rows(), options)
        }
        Verb::FeedPosition => encode_frame(verbs::feed_position(backend, decode_control(frame)?).await?, rows(), options),
        Verb::PoolWatch => encode_frame(verbs::pool_watch(backend, decode_control(frame)?).await?, rows(), options),
        Verb::PoolHeadReplay => encode_frame(verbs::pool_head_replay(backend, decode_control(frame)?).await?, rows(), options),
        _ => encode_frame(verbs::heads(backend, decode_control(frame)?).await?, rows(), options),
    }
}

async fn lifecycle(
    backend: &impl LifecycleBackend,
    verb: Verb,
    frame: FlightData,
    options: &IpcWriteOptions,
) -> Result<FlightData, Status> {
    let post = |error| status_after_handoff(verb, error);
    let rows = Rows::empty;
    match verb {
        Verb::Create => encode_frame(verbs::create(backend, decode_control(frame)?).await?, rows(), options).map_err(post),
        Verb::Drop => encode_frame(verbs::drop_database(backend, decode_control(frame)?).await?, rows(), options).map_err(post),
        Verb::Fork => encode_frame(verbs::fork(backend, decode_control(frame)?).await?, rows(), options).map_err(post),
        Verb::DiscardFork => encode_frame(verbs::discard_fork(backend, decode_control(frame)?).await?, rows(), options).map_err(post),
        Verb::Attach => encode_frame(verbs::attach(backend, decode_control(frame)?).await?, rows(), options).map_err(post),
        Verb::Restore => encode_frame(verbs::restore(backend, decode_control(frame)?).await?, rows(), options).map_err(post),
        Verb::SealTerminal => encode_frame(verbs::seal_terminal(backend, decode_control(frame)?).await?, rows(), options).map_err(post),
        Verb::BindSource => encode_frame(verbs::bind_source(backend, decode_control(frame)?).await?, rows(), options).map_err(post),
        Verb::UnbindSource => encode_frame(verbs::unbind_source(backend, decode_control(frame)?).await?, rows(), options).map_err(post),
        Verb::Suspend => encode_frame(verbs::suspend(backend, decode_control(frame)?).await?, rows(), options).map_err(post),
        Verb::ReadSuspension => encode_frame(verbs::read_suspension(backend, decode_control(frame)?).await?, rows(), options),
        Verb::Resume => encode_frame(verbs::resume(backend, decode_control(frame)?).await?, rows(), options).map_err(post),
        _ => unreachable!("lifecycle_exchange admits only lifecycle commands"),
    }
}

fn decode_frame<M: Message + Default>(frame: FlightData) -> Result<(M, Rows), Status> {
    codec::decode_frame(frame).map_err(frame_error_status)
}

fn decode_control<M: Message + Default>(frame: FlightData) -> Result<M, Status> {
    codec::decode_control(frame).map_err(frame_error_status)
}

pub fn read_refusal_frame(database: DatabaseId, reason: proto::refusal::Reason) -> Result<FlightData, Status> {
    encode_frame(verbs::read_refusal(database, reason), Rows::empty(), &IpcWriteOptions::default())
}

fn encode_frame(
    control: impl Message,
    rows: Rows,
    options: &IpcWriteOptions,
) -> Result<FlightData, Status> {
    codec::encode_frame(&control, &rows, options).map_err(frame_error_status)
}

#[cfg(test)]
mod tests;
