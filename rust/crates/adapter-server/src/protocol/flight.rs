use std::{
    future::Future,
    sync::Arc,
};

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
use std::time::Duration;
use tonic::Status;

use crate::protocol::{
    APPEND_ENVELOPE, FeedHoldRequest, RefusalEffect,
    feed::poll_changes,
    proto::{self, watch_session_reply::Outcome as WatchReply},
    status::{
        internal_status, invalid_request_status, limit_exceeded_status, status_after_handoff,
        status_from_external, status_from_refusal, unsupported_status,
    },
    validate,
};

pub(crate) fn verb_from_frame(frame: &FlightData) -> Result<Verb, Status> {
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
pub type ReadStream = BoxStream<'static, Outcome<(proto::ReadPage, Rows)>>;
pub type ChangePoll = Poll<ChangeResponse>;

pub enum ChangeResponse {
    Page(proto::ChangePage, Rows),
    /// The marker of the restore whose record is at `at`, for a cursor in `[cap, at)`.
    /// `cap_time_micros` is the system time of the batch at `cap`.
    Restored {
        cap: u64,
        at: u64,
        cap_time_micros: Option<i64>,
    },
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
        rows: Rows,
    ) -> Outcome<SubmitResult>;
}

/// Erase on one authenticated database route: one thin call into the database's single erase entry point.
#[async_trait::async_trait]
pub trait EraseBackend: Send + Sync + 'static {
    /// Record a validated erase whose database id the transport has admitted.
    /// An identical retry under the same retry key returns the original cut and `erase_by`.
    async fn erase(&self, request: proto::EraseRequest) -> Outcome<proto::EraseRecorded>;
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
    async fn sealed_changes(&self, _request: proto::SealedChangesRequest) -> Outcome<ChangeResponse> {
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
    async fn sealed_changes(&self, request: proto::SealedChangesRequest) -> Outcome<ChangeResponse> { (**self).sealed_changes(request).await }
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
    fn clock(&self) -> &dyn rtdb_budget::runtime::HostClock;

    /// Poll one authorized snapshot with the selected-feed kernel.
    /// A cursor before a restore's cap pages through the cap and no further; a cursor in `[cap, at)` returns its
    /// marker and never a page. `rtdb_fold_persisted::meta::FoldMetaView::feed_restore` decides which over the snapshot's fold.
    async fn changes(
        &self,
        request: &proto::ChangesRequest,
        wait: Wait,
    ) -> Outcome<ChangePoll>;
    /// Observe an applied position strictly above observed, including one reached before this call.
    async fn wait_for_changes(&self, request: &proto::ChangesRequest, observed: u64)
    -> Outcome<()>;
}

/// Stateless multi-database change feed wait over resident entry databases.
#[async_trait::async_trait]
pub trait ChangesManyBackend: Send + Sync + 'static {
    fn clock(&self) -> &dyn rtdb_budget::runtime::HostClock;

    /// Poll one entry through J's exact-cut read port with masking before filtering.
    /// Non-resident entries return `Err(Reason::NotResident(_))` without waking anything.
    async fn poll_entry(
        &self,
        entry: &proto::ChangesManyEntry,
        limit: u32,
        wait: Wait,
    ) -> Outcome<ChangePoll>;

    /// Observe an applied position strictly above `observed` on a resident entry database.
    async fn wait_entry(
        &self,
        entry: &proto::ChangesManyEntry,
        observed: u64,
    ) -> Outcome<()>;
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

/// Serve one admitted Erase exchange on the route bound to `bound`.
pub fn erase_exchange(
    bound: DatabaseId,
    backend: impl EraseBackend,
    first: FlightData,
    requests: impl Stream<Item = Result<FlightData, Status>> + Send + 'static,
) -> Result<BoxStream<'static, Result<FlightData, Status>>, Status> {
    if verb_from_frame(&first)? != Verb::Erase {
        return Err(unsupported_status("adapter.command", "expected adapter Erase command"));
    }
    Ok(unary_frames(requests, move |frame, options| async move {
        erase(bound, &backend, frame, &options).await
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

/// Serve one stateless multi-database `rtdb.data.v1.changes_many` exchange.
pub fn changes_many_exchange(
    backend: impl ChangesManyBackend,
    first: FlightData,
    requests: impl Stream<Item = Result<FlightData, Status>> + Send + 'static,
) -> Result<BoxStream<'static, Result<FlightData, Status>>, Status> {
    if verb_from_frame(&first)? != Verb::ChangesMany {
        return Err(unsupported_status("adapter.command", "expected adapter ChangesMany command"));
    }
    Ok(unary_frames(requests, move |frame, options| async move {
        changes_many(&backend, frame, &options).await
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
        match verb {
            Verb::ServingScope => serving_scope(&backend, frame, &options).await,
            Verb::RetainedFootprint => retained_footprint(&backend, frame, &options).await,
            Verb::LogicalCensus => logical_census(&backend, frame, &options).await,
            Verb::ConfirmScopes => confirm_scopes(&backend, frame, &options).await,
            Verb::SealsAfter => seals_after(&backend, frame, &options).await,
            Verb::RestoreChain => restore_chain(&backend, frame, &options).await,
            Verb::SealedChanges => sealed_changes(&backend, frame, &options).await,
            Verb::PendingRowDues => pending_row_dues(&backend, frame, &options).await,
            Verb::ForkFilterOpening => fork_filter_opening(&backend, frame, &options).await,
            Verb::GrantRoots => grant_roots(&backend, frame, &options).await,
            Verb::Capabilities => capabilities(frame, &options),
            Verb::FeedPosition => feed_position(&backend, frame, &options).await,
            Verb::PoolWatch => pool_watch(&backend, frame, &options).await,
            Verb::PoolHeadReplay => pool_head_replay(&backend, frame, &options).await,
            _ => heads(&backend, frame, &options).await,
        }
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
        Verb::ChangesMany | Verb::Heads | Verb::RetainedFootprint | Verb::LogicalCensus | Verb::PoolWatch | Verb::PoolHeadReplay | Verb::FeedPosition | Verb::SealsAfter | Verb::RestoreChain | Verb::SealedChanges | Verb::PendingRowDues | Verb::ForkFilterOpening | Verb::GrantRoots | Verb::Capabilities | Verb::ServingScope | Verb::ConfirmScopes | Verb::WatchSession => Err(unsupported_status(
            "adapter.directory",
            "adapter directory reads are served without a database route",
        )),
        verb => Ok(unary_frames(requests, move |frame, options| async move {
            unary(bound, &backend, verb, frame, &options).await
        })),
    }
}

const WATCH_SESSION_BYTES: usize = 64 * 1024 * 1024;
const WATCH_FRAME_BYTES: usize = 80 * 1024;

pub(crate) enum WatchRequest {
    Database(proto::SubscribeRequest),
    PoolFeed { selection: proto::PoolWatchRequest, capability_chain: Bytes },
}

impl WatchRequest {
    pub(crate) fn capability_chain(&self) -> &[u8] {
        match self {
            Self::Database(request) => &request.capability_chain,
            Self::PoolFeed { capability_chain, .. } => capability_chain,
        }
    }
}

pub(crate) enum WatchSubscription {
    Database { database_id: Bytes, events: Subscription },
    PoolFeed(PoolFeedSubscription),
}

impl WatchSubscription {
    fn replies(self) -> BoxStream<'static, Result<WatchReply, Status>> {
        match self {
            Self::Database { database_id, events } => events.map(move |event| match event {
                Ok(event) if event.database_id == database_id && event.event.is_some() => Ok(WatchReply::Event(event)),
                Ok(_) => Err(internal_status("The subscription returned an invalid event", RefusalEffect::NotApplied)),
                Err(error) => Ok(WatchReply::Refusal(proto::Refusal::for_verb(Verb::WatchSession, watch_subscription_refusal(&error), true))),
            }).boxed(),
            Self::PoolFeed(events) => events.map(|page| Ok(WatchReply::PoolFeed(pool_watch_reply(page)))).boxed(),
        }
    }
}

struct WatchRegistration {
    id: u64,
    events: futures::future::Abortable<BoxStream<'static, Result<WatchReply, Status>>>,
    _memory: Arc<rtdb_budget::memory::MemoryReservation>,
}

impl WatchRegistration {
    async fn next(mut self) -> (Self, Option<Result<WatchReply, Status>>) {
        let event = self.events.next().await;
        (self, event)
    }
}

pub(crate) fn watch_memory(node: &Arc<rtdb_budget::memory::MemoryBudget>) -> Arc<rtdb_budget::memory::MemoryBudget> {
    node.scope_with_limit(WATCH_SESSION_BYTES)
}

pub(crate) fn watch_bytes_refusal() -> proto::refusal::Reason {
    proto::refusal::Reason::Overloaded(proto::refusal::Overloaded {
        dimension: proto::refusal::OverloadDimension::WatchSessionBytes as i32,
    })
}

pub(crate) fn watch_session_exchange<F, Admit>(
    first: FlightData,
    requests: impl Stream<Item = Result<FlightData, Status>> + Send + 'static,
    memory: Arc<rtdb_budget::memory::MemoryBudget>,
    mut subscribe: Admit,
) -> Result<BoxStream<'static, Result<FlightData, Status>>, Status>
where
    F: Future<Output = Outcome<WatchSubscription>> + Send,
    Admit: FnMut(WatchRequest, Arc<rtdb_budget::memory::MemoryBudget>) -> F + Send + 'static,
{
    use futures::{future::AbortHandle, stream::FuturesUnordered};
    use proto::watch_session_request::Command;

    if verb_from_frame(&first)? != Verb::WatchSession {
        return Err(invalid_request_status("Expected the watch_session command"));
    }
    enum WatchStep<F, E> { Frame(F), Event(E) }
    Ok(try_stream! {
        let _session = memory.try_reserve(4096).ok_or_else(|| {
            status_from_refusal(
                proto::Refusal::new(watch_bytes_refusal(), RefusalEffect::NotApplied),
                "Watch-session memory limit reached",
            )
        })?;
        let options = IpcWriteOptions::default();
        let mut requests = Box::pin(requests);
        let mut high = 0;
        let mut subscriptions = HashMap::<u64, AbortHandle>::new();
        let mut events = FuturesUnordered::new();
        yield codec::schema_frame(None, &options);
        loop {
            // The branches run after the select, where `try_stream!` sees their `?`.
            let step = tokio::select! {
                frame = requests.next() => WatchStep::Frame(frame),
                next = events.next(), if !events.is_empty() => WatchStep::Event(next),
            };
            let (id, reply) = match step {
                WatchStep::Frame(frame) => {
                    let Some(frame) = frame.transpose().map_err(|error| status_from_external(error, RefusalEffect::NotApplied))? else { break };
                    let frame_bytes = frame.encoded_len();
                    if frame_bytes > WATCH_SESSION_BYTES / 4 {
                        Err(limit_exceeded_status(
                            proto::refusal::LimitKind::WatchFrameBytes,
                            Some((WATCH_SESSION_BYTES / 4) as u64),
                            "Watch-session command exceeds its byte limit",
                        ))?;
                    }
                    let request: proto::WatchSessionRequest = decode_control(frame)?;
                    let id = request.subscription_id;
                    if !matches!(request.command, Some(Command::PoolFeed(_))) && frame_bytes > WATCH_FRAME_BYTES {
                        Err(limit_exceeded_status(
                            proto::refusal::LimitKind::WatchFrameBytes,
                            Some(WATCH_FRAME_BYTES as u64),
                            "Watch-session command exceeds its byte limit",
                        ))?;
                    }
                    let request = match request.command {
                        Some(Command::Subscribe(request)) if id > high => {
                            if request.database_id.len() != 16
                                || request.from.as_ref().is_none_or(|cut| cut.database_id != request.database_id)
                                || request.resume_cursor.len() > 64 << 10
                            {
                                Err(invalid_request_status("Subscribe requires a starting cut for its database and a bounded cursor"))?;
                            }
                            Some(WatchRequest::Database(request))
                        }
                        Some(Command::PoolFeed(request)) if id > high => {
                            let selection = request.selection
                                .filter(|selection| selection.position.is_some())
                                .ok_or_else(|| invalid_request_status("Pool feed requires a selection with a starting position"))?;
                            validate::pool_watch(&selection)?;
                            Some(WatchRequest::PoolFeed { selection, capability_chain: request.capability_chain })
                        }
                        Some(Command::Unsubscribe(_)) if id != 0 && id <= high => {
                            if let Some(abort) = subscriptions.remove(&id) { abort.abort(); }
                            None
                        }
                        _ => Err(invalid_request_status("Invalid watch-session subscription ID or command"))?,
                    };
                    let reply = if let Some(request) = request {
                        high = id;
                        if request.capability_chain().len() > rtdb_auth::MAX_CAPABILITY_CHAIN_HEADER_BYTES {
                            Err(limit_exceeded_status(
                                proto::refusal::LimitKind::CapabilityChainBytes,
                                Some(rtdb_auth::MAX_CAPABILITY_CHAIN_HEADER_BYTES as u64),
                                "Watch-session credentials exceed their byte limit",
                            ))?;
                        }
                        match memory.try_reserve(4096 + 4 * frame_bytes) {
                            Some(reservation) => match subscribe(request, Arc::clone(&memory)).await {
                                Ok(subscription) => {
                                    let (abort, registration) = AbortHandle::new_pair();
                                    subscriptions.insert(id, abort);
                                    let registration = WatchRegistration {
                                        id, events: futures::future::Abortable::new(subscription.replies(), registration), _memory: reservation,
                                    };
                                    events.push(registration.next());
                                    WatchReply::Subscribed(proto::Empty {})
                                }
                                Err(reason) => WatchReply::Refusal(proto::Refusal::for_verb(Verb::WatchSession, reason, true)),
                            },
                            None => WatchReply::Refusal(proto::Refusal::for_verb(Verb::WatchSession, watch_bytes_refusal(), false)),
                        }
                    } else {
                        WatchReply::Unsubscribed(proto::Empty {})
                    };
                    (id, reply)
                }
                WatchStep::Event(next) => {
                    let Some((registration, next)) = next else { continue };
                    let id = registration.id;
                    if !subscriptions.contains_key(&id) { continue; }
                    match next {
                        Some(reply) => {
                            let reply = reply?;
                            if matches!(reply, WatchReply::Refusal(_) | WatchReply::PoolFeed(proto::PoolWatchReply {
                                outcome: Some(proto::pool_watch_reply::Outcome::Refusal(_)),
                            })) {
                                subscriptions.remove(&id);
                            } else {
                                events.push(registration.next());
                            }
                            (id, reply)
                        }
                        None => {
                            subscriptions.remove(&id);
                            continue;
                        }
                    }
                }
            };
            yield encode_frame(proto::WatchSessionReply { subscription_id: id, outcome: Some(reply) }, Rows::empty(), &options)?;
        }
    }.boxed())
}

pub(crate) fn watch_subscription_refusal(error: &rtdb_value::error::Anomaly) -> proto::refusal::Reason {
    use proto::{Empty, refusal::Reason};
    match error.category {
        _ if error.is(rtdb_value::error::AnomalyKind::ResourceExhausted) => watch_bytes_refusal(),
        rtdb_value::error::AnomalyCategory::Forbidden => Reason::Forbidden(Empty {}),
        rtdb_value::error::AnomalyCategory::Incorrect => Reason::InvalidRequest(Empty {}),
        _ => super::anomaly_refusal(error).unwrap_or(Reason::Unavailable(Empty {})),
    }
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
    let writer = backend.bind_writer();
    try_stream! {
        let options = IpcWriteOptions::default();
        let mut requests = Box::pin(requests);
        let mut carried_genesis: Option<Bytes> = None;
        yield codec::schema_frame(None, &options);
        while let Some(frame) = requests.next().await {
            let frame = frame.map_err(|error| status_from_external(error, RefusalEffect::NotApplied))?;
            let wire_bytes = frame.encoded_len();
            let (request, rows) = decode_frame::<proto::SubmitRequest>(frame)?;
            let over_envelope = match validate::submit(&request, &rows, wire_bytes) {
                Ok(()) => false,
                Err(validate::SubmitError::EnvelopeExceeded) => true,
                Err(validate::SubmitError::Malformed(status)) => Err(status)?,
            };
            use proto::{refusal::Reason, submit_reply::Outcome};
            let database = request.database_id.clone();
            let seal_kind = request.seal_evidence();
            let mut after_handoff = false;
            let resolved = match &writer {
                Ok(writer) => match writer.database.admit(&database) {
                    Ok(()) if over_envelope => Err(Reason::AppendEnvelopeExceeded(proto::Empty {})),
                    Ok(()) => {
                        after_handoff = true;
                        backend.submit(*writer, request, rows).await
                    }
                    Err(rebound) => Err(rebound),
                },
                Err(reason) => Err(reason.clone()),
            };
            let post = |error| status_after_handoff(Verb::Submit, error);
            let outcome = (|| -> Result<Outcome, Status> {
                Ok(match resolved {
                    Ok(SubmitResult::Applied(mut applied)) => {
                        validate::applied(&applied, &database)?;
                        validate::seal_kind(applied.sealed.as_ref(), seal_kind)?;
                        if let Some(sealed) = applied.sealed.as_mut().filter(|sealed| sealed.kind() == proto::SealKind::Covering) {
                            match carried_genesis.as_ref() == Some(&sealed.segment_id) {
                                true => sealed.genesis = Bytes::new(),
                                false => carried_genesis = Some(sealed.segment_id.clone()),
                            }
                        }
                        Outcome::Applied(applied)
                    }
                    Ok(SubmitResult::Validated(validated)) => {
                        validate::outcome_cut(validated.cut.as_ref(), &database)?;
                        Outcome::Validated(validated)
                    }
                    Ok(SubmitResult::RecordedRefusal { cut, reason }) => {
                        validate::recorded_refusal(&cut, &database)?;
                        Outcome::Refusal(proto::Refusal::recorded(cut, reason))
                    }
                    Err(reason) => Outcome::Refusal(proto::Refusal::for_verb(Verb::Submit, reason, after_handoff)),
                })
            })()
            .map_err(post)?;
            let end_session = writer.is_err() || matches!(&outcome, Outcome::Refusal(proto::Refusal {
                reason: Some(Reason::Unavailable(_)
                    | Reason::Fenced(_)
                    | Reason::WriterEpochStale(_)
                    | Reason::LogRegressed(_)
                    | Reason::HistoryTruncated(_)
                    | Reason::Gone(_)
                    | Reason::NotWriter(_)
                    | Reason::Redirect(_)), ..
            }));
            let encoded = encode_frame(proto::SubmitReply { database_id: database, outcome: Some(outcome) }, Rows::empty(), &options);
            yield if after_handoff { encoded.map_err(post)? } else { encoded? };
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
        validate::read(&request)?;
        yield codec::schema_frame(None, &options);
        let mut responses = Box::pin(read(bound, reader, request, &options));
        while let Some(response) = responses.next().await {
            yield response?;
        }
    }
    .boxed()
}

fn read<'a, F>(
    bound: DatabaseId,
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
        let expected_database = request.database_id.clone();
        let expected_at = request.at;
        let seal_kind = super::read_seal_kind(&request);
        let require_cut_evidence = seal_kind.is_some();
        let require_row_origins = request.require_row_origins;
        let preparation_estimate = request.preparation_estimate;
        let database_id = expected_database.clone().unwrap_or_else(|| bound.to_wire());
        let encode = |outcome, rows| encode_frame(proto::ReadReply {
            database_id: database_id.clone(), outcome: Some(outcome),
        }, rows, options);
        let admitted = match expected_database.as_deref() {
            Some(database) => bound.admit(database),
            None => Ok(()),
        };
        let started = match admitted {
            Ok(()) => reader(request).await,
            Err(rebound) => Err(rebound),
        };
        let mut responses = match started {
            Ok(responses) => responses,
            Err(reason) => {
                validate::read_refusal(&reason, Some(bound.0.as_slice()))?;
                yield encode(Outcome::Refusal(proto::Refusal::for_verb(Verb::Read, reason, true)), Rows::empty())?;
                return;
            }
        };
        let mut basis: Option<(proto::Cut, Option<proto::ReadCutEvidence>, u32, bytes::Bytes)> = None;
        let mut preparation: Option<proto::PhysicalReadEstimate> = None;
        loop {
            let response = responses.next().await
                .ok_or_else(|| internal_status("adapter read ended before its terminal chunk", RefusalEffect::NotApplied))?;
            let (page, rows) = match response {
                Ok(chunk) => chunk,
                Err(reason) => {
                    validate::read_refusal(&reason, Some(bound.0.as_slice()))?;
                    yield encode(Outcome::Refusal(proto::Refusal::for_verb(Verb::Read, reason, true)), Rows::empty())?;
                    break;
                }
            };
            validate::read_page(&page, &rows, range_count, keys_only)?;
            let cut = page.cut.as_ref()
                .ok_or_else(|| internal_status("adapter read is missing its cut", RefusalEffect::NotApplied))?;
            let evidence = page.evidence.as_ref();
            validate::read_provenance(cut, evidence, &page.origins, rows.len(), require_cut_evidence, require_row_origins)?;
            if let Some(seal_kind) = seal_kind.filter(|_| cut.position > 0) {
                validate::seal_kind(evidence.and_then(|evidence| evidence.sealed.as_ref()), seal_kind)?;
            }
            validate::read_preparation(page.preparation.as_ref(), preparation.as_ref(), preparation_estimate)?;
            if preparation.is_none() {
                preparation = page.preparation.clone();
            }
            let admitted = basis.get_or_insert_with(|| {
                (cut.clone(), evidence.cloned(), page.register_version, page.register_digest.clone())
            });
            if cut.database_id.as_ref() != bound.0
                || expected_at.is_some_and(|position| position != cut.position)
                || &admitted.0 != cut
                || admitted.1.as_ref() != evidence
                || admitted.2 != page.register_version
                || admitted.3 != page.register_digest
            {
                Err(internal_status("adapter read changed its admitted cut or evidence", RefusalEffect::NotApplied))?;
            }
            let complete = page.complete;
            if !stream_all && !complete {
                Err(internal_status("bounded adapter read returned a partial chunk", RefusalEffect::NotApplied))?;
            }
            yield encode(Outcome::Page(page), rows)?;
            if complete {
                break;
            }
        }
    }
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
        Verb::Erase => erase(bound, backend, frame, options).await,
        Verb::Read | Verb::Submit => unreachable!("read and submit have streamed replies"),
        Verb::ChangesMany => unreachable!("changes_many is served by changes_many_exchange"),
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
    use proto::changes_reply::Outcome;
    let request: proto::ChangesRequest = decode_control(frame)?;
    validate::changes(&request)?;
    let wait =
        Duration::from_millis(u64::from(request.wait_millis)).min(Duration::from_secs(30));
    let polled = match bound.admit(&request.database_id) {
        Ok(()) => {
            poll_changes(
                wait,
                backend.clock(),
                |wait| backend.changes(&request, wait),
                |observed| backend.wait_for_changes(&request, observed),
            )
            .await
        }
        Err(rebound) => Err(rebound),
    };
    let (outcome, rows) = match polled {
        Ok(ChangeResponse::Page(page, rows)) => {
            validate::change_page(&page, &rows, &request)?;
            (Outcome::Page(page), rows)
        }
        Ok(ChangeResponse::Restored {
            cap,
            at,
            cap_time_micros,
        }) => {
            // A cursor in [cap, at) receives the marker whatever its requested through.
            if cap > request.after || request.after >= at {
                return Err(internal_status("invalid adapter changes restore position", RefusalEffect::NotApplied));
            }
            let restored = proto::ChangesRestored {
                cap: Some(cap),
                at: Some(at),
                cap_time_micros,
            };
            (Outcome::Restored(restored), Rows::empty())
        }
        Err(reason) => (Outcome::Refusal(proto::Refusal::for_verb(Verb::Changes, reason, true)), Rows::empty()),
    };
    encode_frame(
        proto::ChangesReply {
            database_id: request.database_id,
            outcome: Some(outcome),
        },
        rows,
        options,
    )
}

const MAX_CHANGES_MANY_WAIT: Duration = Duration::from_secs(60);
const CHANGES_MANY_POLL_CONCURRENCY: usize = 32;

fn changes_many_wait(clock: &dyn rtdb_budget::runtime::HostClock, wait_until_micros: Option<i64>) -> Duration {
    let Some(until_micros) = wait_until_micros else {
        return Duration::ZERO;
    };
    let Ok(until_micros) = u64::try_from(until_micros) else {
        return Duration::ZERO;
    };
    let now_micros = clock
        .wall_now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0u64, |elapsed| u64::try_from(elapsed.as_micros()).unwrap_or(u64::MAX));
    Duration::from_micros(until_micros.saturating_sub(now_micros)).min(MAX_CHANGES_MANY_WAIT)
}

fn undone_refusal(database_id: &Bytes, cap: u64, at: u64, cap_time_micros: Option<i64>) -> proto::refusal::Reason {
    let time_micros = (cap != 0).then_some(cap_time_micros).flatten();
    proto::refusal::Reason::Undone(proto::refusal::Undone {
        restored_marker: Some(proto::Cut {
            database_id: database_id.clone(),
            position: at,
            time_micros,
        }),
        cap: Some(proto::Cut {
            database_id: database_id.clone(),
            position: cap,
            time_micros,
        }),
    })
}

fn shift_change_page_rows(page: &mut proto::ChangePage, offset: u32) -> Result<(), Status> {
    use proto::touch::Target;
    if offset == 0 {
        return Ok(());
    }
    for group in &mut page.groups {
        for touch in &mut group.touches {
            let key = match touch.target.as_mut() {
                Some(Target::Put(key) | Target::Delete(key) | Target::Counter(key) | Target::Key(key)) => key,
                Some(Target::Erase(_)) | None => continue,
            };
            key.row = key.row.checked_add(offset).ok_or_else(|| {
                internal_status("adapter changes_many row offset overflow", RefusalEffect::NotApplied)
            })?;
        }
    }
    Ok(())
}

async fn wait_for_entry<B: ChangesManyBackend>(
    backend: &B,
    index: usize,
    entry: &proto::ChangesManyEntry,
    observed: u64,
) -> (usize, u64, Outcome<()>) {
    let result = backend.wait_entry(entry, observed).await;
    (index, observed, result)
}

async fn changes_many<B: ChangesManyBackend>(
    backend: &B,
    frame: FlightData,
    options: &IpcWriteOptions,
) -> Result<FlightData, Status> {
    use std::collections::BTreeMap;
    use futures::stream::{self, FuturesUnordered};
    use proto::changes_many_entry_reply::Outcome as EntryOutcome;

    enum ReadyEntry {
        Page(proto::ChangePage, Rows),
        Refusal(proto::refusal::Reason),
    }

    let request: proto::ChangesManyRequest = decode_control(frame)?;
    validate::changes_many(&request)?;
    if request.entries.is_empty() {
        return encode_frame(
            proto::ChangesManyReply { entries: Vec::new() },
            Rows::empty(),
            options,
        );
    }

    let wait = changes_many_wait(backend.clock(), request.wait_until_micros);
    let deadline = tokio::time::Instant::from_std(backend.clock().runtime_now()) + wait;
    let initial_wait = if wait.is_zero() { Wait::Immediate } else { Wait::BeforeDeadline };

    let initial = stream::iter(request.entries.iter().enumerate())
        .map(|(index, entry)| async move {
            (index, backend.poll_entry(entry, request.limit, initial_wait).await)
        })
        .buffered(CHANGES_MANY_POLL_CONCURRENCY)
        .collect::<Vec<_>>()
        .await;

    let mut ready = BTreeMap::<usize, ReadyEntry>::new();
    let mut idle = Vec::<(usize, u64)>::new();
    for (index, polled) in initial {
        let entry = &request.entries[index];
        match polled {
            Ok(Poll::Ready(ChangeResponse::Page(page, rows))) => {
                validate::changes_many_page(&page, &rows, entry, request.limit)?;
                if !page.groups.is_empty() {
                    ready.insert(index, ReadyEntry::Page(page, rows));
                } else if initial_wait == Wait::BeforeDeadline {
                    idle.push((index, page.seen));
                }
            }
            Ok(Poll::Ready(ChangeResponse::Restored { cap, at, cap_time_micros })) => {
                if cap > entry.after || entry.after >= at {
                    return Err(internal_status("invalid adapter changes restore position", RefusalEffect::NotApplied));
                }
                ready.insert(index, ReadyEntry::Refusal(undone_refusal(&entry.database_id, cap, at, cap_time_micros)));
            }
            Ok(Poll::Pending { observed }) => {
                idle.push((index, observed));
            }
            Err(reason) => {
                validate::read_refusal(&reason, Some(&entry.database_id))?;
                ready.insert(index, ReadyEntry::Refusal(reason));
            }
        }
    }

    if ready.is_empty() && !idle.is_empty() && !wait.is_zero() {
        let mut waiters = FuturesUnordered::new();
        for (index, observed) in idle {
            waiters.push(wait_for_entry(backend, index, &request.entries[index], observed));
        }
        let sleep = tokio::time::sleep_until(deadline);
        tokio::pin!(sleep);
        while !waiters.is_empty() {
            tokio::select! {
                biased;
                _ = &mut sleep => break,
                woke = waiters.next() => {
                    let Some((index, prev_observed, waited)) = woke else { break };
                    let entry = &request.entries[index];
                    match waited {
                        Ok(()) => {
                            let now = tokio::time::Instant::from_std(backend.clock().runtime_now());
                            let wait_state = if now >= deadline { Wait::Expired } else { Wait::BeforeDeadline };
                            match backend.poll_entry(entry, request.limit, wait_state).await {
                                Ok(Poll::Ready(ChangeResponse::Page(page, rows))) => {
                                    validate::changes_many_page(&page, &rows, entry, request.limit)?;
                                    if !page.groups.is_empty() {
                                        ready.insert(index, ReadyEntry::Page(page, rows));
                                        break;
                                    }
                                    if wait_state == Wait::BeforeDeadline {
                                        let next_observed = page.seen;
                                        if next_observed <= prev_observed {
                                            tokio::task::yield_now().await;
                                        }
                                        waiters.push(wait_for_entry(backend, index, entry, next_observed));
                                    }
                                }
                                Ok(Poll::Ready(ChangeResponse::Restored { cap, at, cap_time_micros })) => {
                                    if cap > entry.after || entry.after >= at {
                                        return Err(internal_status("invalid adapter changes restore position", RefusalEffect::NotApplied));
                                    }
                                    ready.insert(index, ReadyEntry::Refusal(undone_refusal(&entry.database_id, cap, at, cap_time_micros)));
                                    break;
                                }
                                Ok(Poll::Pending { observed }) => {
                                    if wait_state == Wait::BeforeDeadline {
                                        if observed <= prev_observed {
                                            tokio::task::yield_now().await;
                                        }
                                        waiters.push(wait_for_entry(backend, index, entry, observed));
                                    }
                                }
                                Err(reason) => {
                                    validate::read_refusal(&reason, Some(&entry.database_id))?;
                                    ready.insert(index, ReadyEntry::Refusal(reason));
                                    break;
                                }
                            }
                        }
                        Err(reason) => {
                            validate::read_refusal(&reason, Some(&entry.database_id))?;
                            ready.insert(index, ReadyEntry::Refusal(reason));
                            break;
                        }
                    }
                }
            }
        }
    }

    let mut entries = Vec::with_capacity(ready.len());
    let mut row_batches = Vec::new();
    let mut total_rows = 0usize;
    for (index, outcome) in ready {
        let entry_index = u32::try_from(index).map_err(|_| {
            internal_status("adapter changes_many entry index overflow", RefusalEffect::NotApplied)
        })?;
        let database_id = request.entries[index].database_id.clone();
        match outcome {
            ReadyEntry::Page(mut page, rows) => {
                let row_offset = u32::try_from(total_rows).map_err(|_| {
                    internal_status("adapter changes_many row offset overflow", RefusalEffect::NotApplied)
                })?;
                let row_count = u32::try_from(rows.len()).map_err(|_| {
                    internal_status("adapter changes_many row count overflow", RefusalEffect::NotApplied)
                })?;
                shift_change_page_rows(&mut page, row_offset)?;
                total_rows = total_rows.checked_add(rows.len()).ok_or_else(|| {
                    internal_status("adapter changes_many row count overflow", RefusalEffect::NotApplied)
                })?;
                if !rows.is_empty() {
                    row_batches.push(rows);
                }
                entries.push(proto::ChangesManyEntryReply {
                    entry_index,
                    database_id,
                    outcome: Some(EntryOutcome::Page(page)),
                    row_offset,
                    row_count,
                });
            }
            ReadyEntry::Refusal(reason) => {
                entries.push(proto::ChangesManyEntryReply {
                    entry_index,
                    database_id,
                    outcome: Some(EntryOutcome::Refusal(proto::Refusal::for_verb(
                        Verb::ChangesMany,
                        reason,
                        true,
                    ))),
                    row_offset: 0,
                    row_count: 0,
                });
            }
        }
    }
    let combined_rows = if row_batches.is_empty() {
        Rows::empty()
    } else {
        Rows::concat(&row_batches)
    };
    encode_frame(proto::ChangesManyReply { entries }, combined_rows, options)
}

async fn handoff(
    bound: DatabaseId,
    backend: &impl HandoffBackend,
    frame: FlightData,
    options: &IpcWriteOptions,
) -> Result<FlightData, Status> {
    use proto::handoff_reply::Outcome;
    let request: proto::HandoffRequest = decode_control(frame)?;
    validate::handoff(&request)?;
    let database_id = request.database_id.clone();
    let predecessor = request.from_epoch;
    let mut after_handoff = false;
    let handed_off = match bound.admit(&request.database_id) {
        Ok(()) => {
            after_handoff = true;
            backend.handoff(request).await
        }
        Err(rebound) => Err(rebound),
    };
    let post = |error| status_after_handoff(Verb::Handoff, error);
    let outcome = match handed_off {
        Ok((observed, handoff)) => {
            validate::handoff_cut(handoff.cut.as_ref(), &bound.0).map_err(post)?;
            if predecessor.is_some_and(|epoch| epoch != observed.0)
                || observed.0.checked_add(1) != Some(handoff.epoch)
            {
                return Err(internal_status(
                    "adapter handoff did not claim the next epoch",
                    RefusalEffect::MayHaveApplied,
                ));
            }
            Outcome::HandedOff(handoff)
        }
        Err(reason) => Outcome::Refusal(proto::Refusal::for_verb(Verb::Handoff, reason, after_handoff)),
    };
    let encoded = encode_frame(
        proto::HandoffReply {
            database_id,
            outcome: Some(outcome),
        },
        Rows::empty(),
        options,
    );
    if after_handoff { encoded.map_err(post) } else { encoded }
}

async fn hold(
    bound: DatabaseId,
    backend: &impl HoldBackend,
    frame: FlightData,
    options: &IpcWriteOptions,
) -> Result<FlightData, Status> {
    use proto::hold_reply::Outcome;
    let request = decode_control::<proto::HoldRequest>(frame)?;
    let database_id = request.database_id.clone();
    let admitted = match request.until_micros {
        None => Err(proto::refusal::Reason::OutOfWindow(
            proto::refusal::OutOfWindow {
                latest_until_micros: None,
            },
        )),
        Some(_) => bound.admit(&request.database_id),
    };
    let mut after_handoff = false;
    let post = |error| status_after_handoff(Verb::Hold, error);
    let outcome = match admitted {
        Ok(()) => {
            let request = FeedHoldRequest::try_from(request)?;
            let after = request.after;
            after_handoff = true;
            match backend.hold(request).await {
                Ok(cut) => {
                    validate::outcome_cut(Some(&cut), &bound.0).map_err(post)?;
                    if cut.position <= after.0 {
                        return Err(internal_status(
                            "adapter hold did not follow its cursor",
                            RefusalEffect::MayHaveApplied,
                        ));
                    }
                    Outcome::Recorded(cut)
                }
                Err(reason) => Outcome::Refusal(proto::Refusal::for_verb(Verb::Hold, reason, true)),
            }
        }
        Err(reason) => Outcome::Refusal(proto::Refusal::for_verb(Verb::Hold, reason, false)),
    };
    let encoded = encode_frame(
        proto::HoldReply {
            database_id,
            outcome: Some(outcome),
        },
        Rows::empty(),
        options,
    );
    if after_handoff { encoded.map_err(post) } else { encoded }
}

async fn unhold(
    bound: DatabaseId,
    backend: &impl HoldBackend,
    frame: FlightData,
    options: &IpcWriteOptions,
) -> Result<FlightData, Status> {
    use proto::unhold_reply::Outcome;
    let request: proto::UnholdRequest = decode_control(frame)?;
    let mut after_handoff = false;
    let outcome = match bound.admit(&request.database_id) {
        Ok(()) => {
            after_handoff = true;
            backend.unhold(request.hold_id).await
        }
        Err(reason) => Err(reason),
    };
    let outcome = match outcome {
        Ok(()) => Outcome::Released(proto::Empty {}),
        Err(reason) => Outcome::Refusal(proto::Refusal::for_verb(Verb::Unhold, reason, after_handoff)),
    };
    let encoded = encode_frame(
        proto::UnholdReply { database_id: request.database_id, outcome: Some(outcome) },
        Rows::empty(),
        options,
    );
    if after_handoff { encoded.map_err(|error| status_after_handoff(Verb::Unhold, error)) } else { encoded }
}

async fn erase(
    bound: DatabaseId,
    backend: &impl EraseBackend,
    frame: FlightData,
    options: &IpcWriteOptions,
) -> Result<FlightData, Status> {
    use proto::erase_reply::Outcome;
    let request: proto::EraseRequest = decode_control(frame)?;
    validate::erase(&request)?;
    let database_id = request.database_id.clone();
    let admitted = validate::erase_predicate(&request).and_then(|()| bound.admit(&request.database_id));
    let mut after_handoff = false;
    let post = |error| status_after_handoff(Verb::Erase, error);
    let outcome = match admitted {
        Ok(()) => {
            after_handoff = true;
            match backend.erase(request).await {
                Ok(recorded) => {
                    validate::erase_recorded(&recorded, &bound.0).map_err(post)?;
                    Outcome::Recorded(recorded)
                }
                Err(reason) => Outcome::Refusal(proto::Refusal::for_verb(Verb::Erase, reason, true)),
            }
        }
        Err(reason) => Outcome::Refusal(proto::Refusal::for_verb(Verb::Erase, reason, false)),
    };
    let encoded = encode_frame(
        proto::EraseReply {
            database_id,
            outcome: Some(outcome),
        },
        Rows::empty(),
        options,
    );
    if after_handoff { encoded.map_err(post) } else { encoded }
}

async fn heads(
    backend: &impl HeadsBackend,
    frame: FlightData,
    options: &IpcWriteOptions,
) -> Result<FlightData, Status> {
    use proto::heads_reply::Outcome;
    let request: proto::HeadsRequest = decode_control(frame)?;
    validate::heads(&request)?;
    let outcome = match backend.heads(request.databases.clone()).await {
        Ok(heads) => {
            validate::head_evidence(&request, &heads)?;
            Outcome::Read(proto::HeadsRead { heads })
        }
        Err(reason) => Outcome::Refusal(proto::Refusal::for_verb(Verb::Heads, reason, true)),
    };
    encode_frame(
        proto::HeadsReply {
            outcome: Some(outcome),
        },
        Rows::empty(),
        options,
    )
}

async fn retained_footprint(
    backend: &impl HeadsBackend, frame: FlightData, options: &IpcWriteOptions,
) -> Result<FlightData, Status> {
    use proto::retained_footprint_reply::Outcome;
    let request: proto::RetainedFootprintRequest = decode_control(frame)?;
    validate::footprint_request(&request)?;
    let outcome = match backend.retained_footprint(request.databases.clone()).await {
        Ok(databases) => {
            validate::footprint_reply(&request, &databases)?;
            Outcome::Read(proto::RetainedFootprints { databases })
        }
        Err(reason) => Outcome::Refusal(proto::Refusal::for_verb(Verb::RetainedFootprint, reason, true)),
    };
    encode_frame(proto::RetainedFootprintReply { outcome: Some(outcome) }, Rows::empty(), options)
}

async fn logical_census(
    backend: &impl HeadsBackend, frame: FlightData, options: &IpcWriteOptions,
) -> Result<FlightData, Status> {
    use proto::logical_census_reply::Outcome;
    let request: proto::LogicalCensusRequest = decode_control(frame)?;
    validate::logical_census_request(&request)?;
    let outcome = match backend.logical_census(request.databases.clone()).await {
        Ok(databases) => {
            validate::logical_census_batch_reply(&request, &databases)?;
            Outcome::Read(proto::LogicalCensuses { databases })
        }
        Err(reason) => Outcome::Refusal(proto::Refusal::for_verb(Verb::LogicalCensus, reason, true)),
    };
    encode_frame(proto::LogicalCensusReply { outcome: Some(outcome) }, Rows::empty(), options)
}

async fn serving_scope(
    backend: &impl HeadsBackend,
    frame: FlightData,
    options: &IpcWriteOptions,
) -> Result<FlightData, Status> {
    use proto::serving_scope_reply::Outcome;
    let request: proto::ServingScopeRequest = decode_control(frame)?;
    validate::serving_scope_request(&request)?;
    let database_id = request.database_id.clone();
    let outcome = match backend.serving_scope(request.database_id.clone()).await {
        Ok(scope) => {
            validate::serving_scope_reply(Some(&scope), &request.database_id)?;
            Outcome::Scope(scope)
        }
        Err(reason) => Outcome::Refusal(proto::Refusal::for_verb(Verb::ServingScope, reason, true)),
    };
    encode_frame(proto::ServingScopeReply { database_id, outcome: Some(outcome) }, Rows::empty(), options)
}

async fn confirm_scopes(
    backend: &impl HeadsBackend, frame: FlightData, options: &IpcWriteOptions,
) -> Result<FlightData, Status> {
    use proto::serving_scope_reply::Outcome;

    let request: proto::ConfirmScopesRequest = decode_control(frame)?;
    if request.database_ids.len() > 1024 {
        return Err(limit_exceeded_status(
            proto::refusal::LimitKind::BatchSize,
            Some(1024),
            "Confirm scopes requires 1 to 1024 distinct database ids",
        ));
    }
    if request.database_ids.is_empty()
        || request.database_ids.iter().any(|id| id.len() != 16)
        || request.database_ids.iter().collect::<std::collections::HashSet<_>>().len() != request.database_ids.len()
    {
        return Err(invalid_request_status("Confirm scopes requires 1 to 1024 distinct database ids"));
    }
    let scopes = futures::stream::iter(request.database_ids)
        .map(|database_id| async move {
            let outcome = match backend.serving_scope(database_id.clone()).await {
                Ok(scope) => {
                    validate::serving_scope_reply(Some(&scope), &database_id)?;
                    Outcome::Scope(scope)
                }
                Err(reason) => Outcome::Refusal(proto::Refusal::for_verb(Verb::ConfirmScopes, reason, true)),
            };
            Ok(proto::ServingScopeReply { database_id, outcome: Some(outcome) })
        })
        .buffered(32)
        .collect::<Vec<Result<_, Status>>>()
        .await
        .into_iter().collect::<Result<_, _>>()?;
    encode_frame(proto::ConfirmScopesReply { scopes }, Rows::empty(), options)
}

async fn seals_after(
    backend: &impl HeadsBackend, frame: FlightData, options: &IpcWriteOptions,
) -> Result<FlightData, Status> {
    use proto::seals_after_reply::Outcome;
    let request: proto::SealsAfterRequest = decode_control(frame)?;
    validate::seals_after(&request)?;
    let outcome = match backend.seals_after(request).await {
        Ok(page) => Outcome::Page(page),
        Err(reason) => Outcome::Refusal(proto::Refusal::for_verb(Verb::SealsAfter, reason, true)),
    };
    encode_frame(proto::SealsAfterReply { outcome: Some(outcome) }, Rows::empty(), options)
}

async fn restore_chain(
    backend: &impl HeadsBackend, frame: FlightData, options: &IpcWriteOptions,
) -> Result<FlightData, Status> {
    use proto::restore_chain_reply::Outcome;
    let request: proto::RestoreChainRequest = decode_control(frame)?;
    validate::restore_chain_request(&request)?;
    let outcome = match backend.restore_chain(request.clone()).await {
        Ok(page) => {
            validate::restore_chain_reply(&request, &page)?;
            Outcome::Page(page)
        }
        Err(reason) => Outcome::Refusal(proto::Refusal::for_verb(Verb::RestoreChain, reason, true)),
    };
    encode_frame(proto::RestoreChainReply { outcome: Some(outcome) }, Rows::empty(), options)
}

async fn pending_row_dues(
    backend: &impl HeadsBackend, frame: FlightData, options: &IpcWriteOptions,
) -> Result<FlightData, Status> {
    use proto::pending_row_dues_reply::Outcome;
    let request: proto::PendingRowDuesRequest = decode_control(frame)?;
    validate::pending_row_dues(&request)?;
    let database_id = request.database_id.clone();
    let outcome = match backend.pending_row_dues(request).await {
        Ok(PendingRowDuesResponse::Page(page)) => Outcome::Page(page),
        Ok(PendingRowDuesResponse::Restored { cap, at, cap_time_micros }) => {
            Outcome::Restored(proto::ChangesRestored { cap: Some(cap), at: Some(at), cap_time_micros })
        }
        Err(reason) => Outcome::Refusal(proto::Refusal::for_verb(Verb::PendingRowDues, reason, true)),
    };
    encode_frame(proto::PendingRowDuesReply { database_id, outcome: Some(outcome) }, Rows::empty(), options)
}

async fn sealed_changes(
    backend: &impl HeadsBackend, frame: FlightData, options: &IpcWriteOptions,
) -> Result<FlightData, Status> {
    use proto::sealed_changes_reply::Outcome;
    let request: proto::SealedChangesRequest = decode_control(frame)?;
    validate::sealed_changes(&request)?;
    let database_id = request.database_id.clone();
    let (outcome, rows) = match backend.sealed_changes(request.clone()).await {
        Ok(ChangeResponse::Page(page, rows)) => {
            validate::sealed_change_page(&page, &rows, &request)?;
            (Outcome::Page(page), rows)
        }
        Ok(ChangeResponse::Restored { cap, at, cap_time_micros }) => {
            if cap > request.after || request.after >= at {
                return Err(internal_status("invalid adapter changes restore position", RefusalEffect::NotApplied));
            }
            (Outcome::Restored(proto::ChangesRestored { cap: Some(cap), at: Some(at), cap_time_micros }), Rows::empty())
        }
        Err(reason) => (Outcome::Refusal(proto::Refusal::for_verb(Verb::SealedChanges, reason, true)), Rows::empty()),
    };
    encode_frame(proto::SealedChangesReply { database_id, outcome: Some(outcome) }, rows, options)
}

async fn fork_filter_opening(
    backend: &impl HeadsBackend, frame: FlightData, options: &IpcWriteOptions,
) -> Result<FlightData, Status> {
    use proto::fork_filter_opening_reply::Outcome;
    let request: proto::ForkFilterOpeningRequest = decode_control(frame)?;
    validate::database(&request.child_database_id)?;
    let outcome = match backend.fork_filter_opening(request).await {
        Ok(opening) => Outcome::Opening(opening),
        Err(reason) => Outcome::Refusal(proto::Refusal::for_verb(Verb::ForkFilterOpening, reason, true)),
    };
    encode_frame(proto::ForkFilterOpeningReply { outcome: Some(outcome) }, Rows::empty(), options)
}

async fn feed_position(
    backend: &impl HeadsBackend, frame: FlightData, options: &IpcWriteOptions,
) -> Result<FlightData, Status> {
    use proto::feed_position_reply::Outcome;
    let request: proto::FeedPositionRequest = decode_control(frame)?;
    validate::feed_position(&request)?;
    let outcome = match backend.feed_position(request).await {
        Ok(position) => Outcome::Position(position),
        Err(reason) => Outcome::Refusal(proto::Refusal::for_verb(Verb::FeedPosition, reason, true)),
    };
    encode_frame(proto::FeedPositionReply { outcome: Some(outcome) }, Rows::empty(), options)
}

async fn grant_roots(
    backend: &impl HeadsBackend, frame: FlightData, options: &IpcWriteOptions,
) -> Result<FlightData, Status> {
    use proto::grant_roots_reply::Outcome;
    let request: proto::GrantRootsRequest = decode_control(frame)?;
    if !validate::feed_component(&request.pool) {
        return Err(invalid_request_status("grant_roots requires a pool name"));
    }
    let outcome = match backend.grant_roots(request).await {
        Ok(roots) => Outcome::Roots(roots),
        Err(reason) => Outcome::Refusal(proto::Refusal::for_verb(Verb::GrantRoots, reason, true)),
    };
    encode_frame(proto::GrantRootsReply { outcome: Some(outcome) }, Rows::empty(), options)
}

fn capabilities(frame: FlightData, options: &IpcWriteOptions) -> Result<FlightData, Status> {
    let _: proto::Empty = decode_control(frame)?;
    let reply = proto::Capabilities {
        append_envelope: Some(APPEND_ENVELOPE),
        max_row_deadlines: rtdb_log::deadline::row::MAX_ROW_DEADLINES as u32,
    };
    encode_frame(reply, Rows::empty(), options)
}

async fn pool_watch(
    backend: &impl HeadsBackend,
    frame: FlightData,
    options: &IpcWriteOptions,
) -> Result<FlightData, Status> {
    let request: proto::PoolWatchRequest = decode_control(frame)?;
    validate::pool_watch(&request)?;
    encode_frame(pool_watch_reply(backend.pool_watch(request).await), Rows::empty(), options)
}

async fn pool_head_replay(
    backend: &impl HeadsBackend, frame: FlightData, options: &IpcWriteOptions,
) -> Result<FlightData, Status> {
    use proto::pool_head_replay_reply::Outcome;
    let request: proto::PoolHeadReplayRequest = decode_control(frame)?;
    validate::pool_head_replay(&request)?;
    let outcome = match backend.pool_head_replay(request).await {
        Ok(page) => Outcome::Page(page),
        Err(reason) => Outcome::Refusal(proto::Refusal::for_verb(Verb::PoolHeadReplay, reason, true)),
    };
    encode_frame(proto::PoolHeadReplayReply { outcome: Some(outcome) }, Rows::empty(), options)
}

fn pool_watch_reply(result: Outcome<proto::PoolWatchPage>) -> proto::PoolWatchReply {
    use proto::pool_watch_reply::Outcome;
    let outcome = match result {
        Ok(page) => Outcome::Page(page),
        Err(reason) => Outcome::Refusal(proto::Refusal::for_verb(Verb::PoolWatch, reason, true)),
    };
    proto::PoolWatchReply { outcome: Some(outcome) }
}

async fn lifecycle(
    backend: &impl LifecycleBackend,
    verb: Verb,
    frame: FlightData,
    options: &IpcWriteOptions,
) -> Result<FlightData, Status> {
    let post = |error| status_after_handoff(verb, error);
    let post_effect = if verb.is_mutating() { RefusalEffect::MayHaveApplied } else { RefusalEffect::NotApplied };
    match verb {
        Verb::Create => {
            use proto::create_reply::Outcome;
            let request: proto::CreateRequest = decode_control(frame)?;
            validate::create(&request)?;
            let database = request.database_id.clone();
            let outcome = match backend.create(request.clone()).await {
                Ok(created) => {
                    validate::created(&created, &request).map_err(post)?;
                    Outcome::Created(created)
                }
                Err(reason) => Outcome::Refusal(proto::Refusal::for_verb(verb, reason, true)),
            };
            encode_frame(
                proto::CreateReply {
                    database_id: database,
                    outcome: Some(outcome),
                },
                Rows::empty(),
                options,
            )
            .map_err(post)
        }
        Verb::Drop => {
            use proto::drop_reply::Outcome;
            let request: proto::DropRequest = decode_control(frame)?;
            validate::drop_database(&request)?;
            let database = request.scope.as_ref().expect("validated scope").database_id.clone();
            let outcome = match backend.drop_database(request).await {
                Ok(dropped) => {
                    if dropped.database_id != database {
                        return Err(internal_status("adapter drop ended another database", post_effect));
                    }
                    Outcome::Dropped(dropped)
                }
                Err(reason) => Outcome::Refusal(proto::Refusal::for_verb(verb, reason, true)),
            };
            encode_frame(
                proto::DropReply {
                    database_id: database,
                    outcome: Some(outcome),
                },
                Rows::empty(),
                options,
            )
            .map_err(post)
        }
        Verb::Fork => {
            use proto::fork_reply::Outcome;
            let request: proto::ForkRequest = decode_control(frame)?;
            validate::fork(&request)?;
            let outcome = match backend.fork(request.clone()).await {
                Ok(forked) => {
                    validate::forked(&forked, &request).map_err(post)?;
                    Outcome::Forked(forked)
                }
                Err(reason) => Outcome::Refusal(proto::Refusal::for_verb(verb, reason, true)),
            };
            encode_frame(
                proto::ForkReply {
                    database_id: request.child_database_id,
                    outcome: Some(outcome),
                },
                Rows::empty(),
                options,
            )
            .map_err(post)
        }
        Verb::DiscardFork => {
            use proto::fork_discard_reply::Outcome;
            let request: proto::ForkRequest = decode_control(frame)?;
            validate::fork(&request)?;
            if request.mode != proto::LifecycleMode::Order as i32 {
                return Err(invalid_request_status("DiscardFork takes the original fork order"));
            }
            let child = request.child_database_id.clone();
            let outcome = match backend.discard_fork(request).await {
                Ok(discarded) if discarded.database_id == child => Outcome::Discarded(discarded),
                Ok(_) => return Err(internal_status("adapter discarded another child", post_effect)),
                Err(reason) => Outcome::Refusal(proto::Refusal::for_verb(verb, reason, true)),
            };
            encode_frame(proto::ForkDiscardReply { database_id: child, outcome: Some(outcome) }, Rows::empty(), options)
                .map_err(post)
        }
        Verb::Attach => {
            use proto::attach_reply::Outcome;
            let request: proto::AttachRequest = decode_control(frame)?;
            validate::attach(&request)?;
            let child = request.child_database_id.clone();
            let outcome = match backend.attach(request.clone()).await {
                Ok(attached) => {
                    validate::attached(&attached, &request).map_err(post)?;
                    Outcome::Attached(attached)
                }
                Err(reason) => Outcome::Refusal(proto::Refusal::for_verb(verb, reason, true)),
            };
            encode_frame(proto::AttachReply { database_id: child, outcome: Some(outcome) }, Rows::empty(), options)
                .map_err(post)
        }
        Verb::Restore => {
            use proto::restore_reply::Outcome;
            let request: proto::RestoreRequest = decode_control(frame)?;
            validate::restore(&request)?;
            let keeps = request.keep_undone.is_some();
            let scope = request.scope.clone().expect("validated scope");
            let to = request.to.clone().expect("validated cut");
            let outcome = match backend.restore(request).await {
                Ok(done) => {
                    validate::restore_done(&done, &scope, &to, keeps).map_err(post)?;
                    Outcome::Restored(done)
                }
                Err(reason) => Outcome::Refusal(proto::Refusal::for_verb(verb, reason, true)),
            };
            encode_frame(
                proto::RestoreReply {
                    database_id: scope.database_id,
                    outcome: Some(outcome),
                },
                Rows::empty(),
                options,
            )
            .map_err(post)
        }
        Verb::SealTerminal => {
            use proto::seal_terminal_reply::Outcome;
            let request: proto::SealTerminalRequest = decode_control(frame)?;
            validate::seal_terminal(&request)?;
            let asked = request.clone();
            let outcome = match backend.seal_terminal(request).await {
                Ok(sealed) => {
                    validate::terminal_sealed(&sealed, &asked).map_err(post)?;
                    Outcome::Sealed(sealed)
                }
                Err(reason) => Outcome::Refusal(proto::Refusal::for_verb(verb, reason, true)),
            };
            encode_frame(
                proto::SealTerminalReply {
                    database_id: asked.database_id,
                    outcome: Some(outcome),
                },
                Rows::empty(),
                options,
            )
            .map_err(post)
        }
        Verb::BindSource => {
            use proto::bind_source_reply::Outcome;
            let request: proto::BindSourceRequest = decode_control(frame)?;
            validate::bind_source(&request)?;
            let database = request.database_id.clone();
            let outcome = match backend.bind_source(request).await {
                Ok(bound) => {
                    if bound.database_id != database {
                        return Err(internal_status("adapter bind_source bound another database", post_effect));
                    }
                    Outcome::Bound(bound)
                }
                Err(reason) => Outcome::Refusal(proto::Refusal::for_verb(verb, reason, true)),
            };
            encode_frame(
                proto::BindSourceReply {
                    database_id: database,
                    outcome: Some(outcome),
                },
                Rows::empty(),
                options,
            )
            .map_err(post)
        }
        Verb::UnbindSource => {
            use proto::unbind_source_reply::Outcome;
            let request: proto::UnbindSourceRequest = decode_control(frame)?;
            validate::unbind_source(&request)?;
            let database = request.database_id.clone();
            let outcome = match backend.unbind_source(request).await {
                Ok(unbound) => {
                    if unbound.database_id != database {
                        return Err(internal_status("adapter unbind_source unbound another database", post_effect));
                    }
                    Outcome::Unbound(unbound)
                }
                Err(reason) => Outcome::Refusal(proto::Refusal::for_verb(verb, reason, true)),
            };
            encode_frame(
                proto::UnbindSourceReply {
                    database_id: database,
                    outcome: Some(outcome),
                },
                Rows::empty(),
                options,
            )
            .map_err(post)
        }
        Verb::Suspend => {
            use proto::suspend_reply::Result as Answer;
            let request: proto::SuspendRequest = decode_control(frame)?;
            validate::suspend(&request)?;
            let asked = request.clone();
            let database_id = asked.scope.as_ref().expect("validated scope").database_id.clone();
            let result = match backend.suspend(request).await {
                Ok(receipt) => {
                    validate::suspension_receipt(&receipt, asked.scope.as_ref(), Some(asked.retry_key.as_ref())).map_err(post)?;
                    Answer::Suspended(receipt)
                }
                Err(reason) => Answer::Refusal(proto::Refusal::for_verb(verb, reason, true)),
            };
            encode_frame(proto::SuspendReply { database_id, result: Some(result) }, Rows::empty(), options)
                .map_err(post)
        }
        Verb::ReadSuspension => {
            use proto::read_suspension_reply::State;
            let request: proto::ReadSuspensionRequest = decode_control(frame)?;
            validate::read_suspension(&request)?;
            let scope = request.scope.clone();
            let database_id = scope.as_ref().expect("validated scope").database_id.clone();
            let state = match backend.read_suspension(request).await {
                Ok(SuspensionRead::Suspended(receipt)) => {
                    validate::suspension_receipt(&receipt, scope.as_ref(), None)?;
                    State::Suspended(receipt)
                }
                Ok(SuspensionRead::Running(running)) => {
                    validate::matching_scope(Some(&running), scope.as_ref())?;
                    State::Running(running)
                }
                Err(reason) => State::Refusal(proto::Refusal::for_verb(verb, reason, true)),
            };
            encode_frame(proto::ReadSuspensionReply { database_id, state: Some(state) }, Rows::empty(), options)
        }
        Verb::Resume => {
            use proto::resume_reply::Result as Answer;
            let request: proto::ResumeRequest = decode_control(frame)?;
            validate::resume(&request)?;
            let asked = request.clone();
            let database_id = asked.scope.as_ref().expect("validated scope").database_id.clone();
            let result = match backend.resume(request).await {
                Ok(receipt) => {
                    validate::resumption_receipt(&receipt, &asked).map_err(post)?;
                    Answer::Resumed(receipt)
                }
                Err(reason) => Answer::Refusal(proto::Refusal::for_verb(verb, reason, true)),
            };
            encode_frame(proto::ResumeReply { database_id, result: Some(result) }, Rows::empty(), options)
                .map_err(post)
        }
        _ => unreachable!("lifecycle_exchange admits only lifecycle commands"),
    }
}

fn decode_frame<M: Message + Default>(frame: FlightData) -> Result<(M, Rows), Status> {
    codec::decode_frame(frame).map_err(frame_error_status)
}

fn decode_control<M: Message + Default>(frame: FlightData) -> Result<M, Status> {
    codec::decode_control(frame).map_err(frame_error_status)
}

pub(crate) fn read_refusal_frame(database: DatabaseId, reason: proto::refusal::Reason) -> Result<FlightData, Status> {
    let outcome = proto::read_reply::Outcome::Refusal(proto::Refusal::for_verb(Verb::Read, reason, true));
    encode_frame(proto::ReadReply { database_id: database.to_wire(), outcome: Some(outcome) }, Rows::empty(), &IpcWriteOptions::default())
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
