//! Any `Directory` over TCP, for multi-process local cells and tests.
//!
//! The protocol is newline-delimited JSON: each request carries an id, each response names the request it answers, and responses come back in completion order.
//! An `Anomaly` crosses the wire whole, so a server-side Conflict is a Conflict at the client.
//! A subscription to the server's change feed has a connection of its own, chosen by its first line: every current deployment record, then each change as it applies, until the connection closes.
//! A connection that opened with a request carries only requests and their replies, so a subscriber that stops reading never holds up replies.

use std::collections::HashMap;
use std::num::NonZeroU64;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use parking_lot::Mutex;
use rtdb_types::{Anomaly, AnomalyCategory, Result};
use serde::{Deserialize, Serialize};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader, BufWriter};
use tokio::net::{TcpListener, TcpStream};
use tokio::net::tcp::OwnedWriteHalf;
use tokio::sync::{Semaphore, broadcast, mpsc, oneshot};
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;

use crate::{Cas, ChangeFeed, DeploymentRecord, Directory, ReplaceOutcome, MemberId, MemberRecord, StorageNamespaces, Version, WriterAssignment, WriterHandoffPin};

/// A longer line closes the connection rather than growing the buffer without bound.
const MAX_LINE: u64 = 64 << 20;

/// How a server serves its connections.
#[derive(Clone, Copy, Debug)]
pub struct ServeOptions {
    /// The most requests one connection has dispatched and not yet replied to; its reader waits for one to finish.
    /// Each dispatched request queues exactly one reply before it finishes, so this also bounds the replies a connection queues for its writer.
    pub connection_requests: usize,
}

impl ServeOptions {
    pub const DEFAULT_CONNECTION_REQUESTS: usize = 1024;
}

impl Default for ServeOptions {
    fn default() -> Self { Self { connection_requests: Self::DEFAULT_CONNECTION_REQUESTS } }
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
enum Op {
    CapacityState,
    CapacityWorkerIsDraining { member: MemberId },
    ShardedCapacitySignal,
    CommittedPlacement { deployment: String, incarnation: u64 },
    WarmPlacements { member: MemberId, after: Option<String> },
    WarmCandidates { deployment: String, incarnation: u64 },
    ChangeCapacity { change: crate::CapacityChange },
    CapacityAdmission { deployment: String, incarnation: u64, member: MemberId },
    ClaimWithCapacity { record: DeploymentRecord, expected: Version, revision: u64 },
    ReceiverClock { domain: uuid::Uuid },
    PublishReceiverClock { domain: uuid::Uuid, publisher: uuid::Uuid, observation: rtdb_types::Timestamp },
    CreateDeployment { record: DeploymentRecord },
    DeploymentOccupancy,
    AdmitDeployment { record: DeploymentRecord, limit: u64 },
    AdmitFleetDeployment { record: DeploymentRecord, limit: u64, attempt: NonZeroU64 },
    AdmitArchiveAlias { record: DeploymentRecord, limit: u64, attempt: NonZeroU64 },
    FleetCreationClosed { name: String, attempt: NonZeroU64 },
    Deployment { id: String },
    DeploymentByName { name: String },
    Deployments,
    TakeApplicationCheckpointProbes { namespaces: StorageNamespaces, now: i64 },
    CompleteApplicationCheckpointProbe { id: String, expected: Version, claim: uuid::Uuid, activation_revision: u64 },
    TakeApplicationRetirements { namespaces: StorageNamespaces, now: i64 },
    DeploymentsHeldBy { member: MemberId },
    ReplaceDeployment { record: DeploymentRecord, expected: Version },
    ClaimOwnedDeployment { record: DeploymentRecord, expected: Version, writer: WriterAssignment },
    ClearWriterHandoffPin { deployment: String, expected: Version, pin: WriterHandoffPin },
    RepinWriterHandoff { deployment: String, expected: Version, previous: WriterHandoffPin, replacement: WriterHandoffPin },
    AdmitReplacement { record: DeploymentRecord, expected: Version, limit: u64 },
    RegisterMember { record: MemberRecord },
    Member { id: MemberId },
    Members,
    ReplaceMember { record: MemberRecord, expected: Version },
}

impl Op {
    /// A read may be resent after a lost connection; a write may already have applied.
    fn is_read(&self) -> bool {
        matches!(self, Self::CapacityState | Self::CapacityWorkerIsDraining { .. } | Self::ShardedCapacitySignal | Self::CommittedPlacement { .. } | Self::WarmPlacements { .. } | Self::WarmCandidates { .. } | Self::CapacityAdmission { .. } | Self::ReceiverClock { .. } | Self::Deployment { .. } | Self::DeploymentByName { .. } | Self::DeploymentOccupancy | Self::FleetCreationClosed { .. } | Self::Deployments | Self::DeploymentsHeldBy { .. } | Self::Member { .. } | Self::Members)
    }
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
enum Reply {
    CapacityState(crate::PlacementCapacityState),
    CapacityWorkerIsDraining(bool),
    ShardedCapacitySignal(Option<[u64; crate::CAPACITY_SIGNAL_SHARDS]>),
    CommittedPlacement(Option<crate::CommittedPlacement>),
    WarmPlacements(crate::WarmPlacementPage),
    WarmCandidates(Vec<MemberId>),
    CapacityChanged(bool),
    CapacityAdmission(Option<crate::PlacementAdmission>),
    ReceiverClock(Option<crate::ReceiverClockSample>),
    ReceiverClockPublished,
    Deployment(DeploymentRecord),
    OptionalDeployment(Option<DeploymentRecord>),
    Deployments(Vec<DeploymentRecord>),
    ApplicationCheckpointProbes(Vec<crate::ApplicationCheckpointProbe>),
    ApplicationCheckpointCompleted(bool),
    DeploymentOccupancy(u64),
    FleetCreationClosed(bool),
    DeploymentReplace(ReplaceOutcome<DeploymentRecord>),
    Member(MemberRecord),
    OptionalMember(Option<MemberRecord>),
    Members(Vec<MemberRecord>),
    MemberCas(Cas<MemberRecord>),
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Request { id: u64, op: Op }

#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Feed { Deployments }

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Subscribe { id: u64, subscribe: Feed }

#[derive(Deserialize)]
#[serde(untagged)]
enum Incoming { Request(Request), Subscribe(Subscribe) }

/// One message of a subscription; an error ends it, and the subscriber resubscribes to start again from a fresh snapshot.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Changed { id: u64, result: std::result::Result<DeploymentRecord, Anomaly> }

/// A request as sent: the op is borrowed, so a resend needs no clone.
#[derive(Serialize)]
struct Outgoing<'a> { id: u64, op: &'a Op }

#[derive(Deserialize)]
struct RequestId { id: u64 }

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Response { id: u64, result: std::result::Result<Reply, Anomaly> }

async fn dispatch(directory: &dyn Directory, op: Op) -> Result<Reply> {
    Ok(match op {
        Op::WarmPlacements { member, after } => Reply::WarmPlacements(directory.warm_placements(&member, after.as_deref()).await?),
        Op::WarmCandidates { deployment, incarnation } => Reply::WarmCandidates(directory.warm_candidates(&deployment, incarnation).await?),
        Op::CapacityState => Reply::CapacityState(directory.capacity_state().await?),
        Op::ShardedCapacitySignal => Reply::ShardedCapacitySignal(directory.sharded_capacity_signal().await?),
        Op::CapacityWorkerIsDraining { member } => {
            Reply::CapacityWorkerIsDraining(directory.capacity_worker_is_draining(&member).await?)
        }
        Op::CommittedPlacement { deployment, incarnation } => {
            Reply::CommittedPlacement(directory.committed_placement(&deployment, incarnation).await?)
        }
        Op::ChangeCapacity { change } => Reply::CapacityChanged(directory.change_capacity(change).await?),
        Op::CapacityAdmission { deployment, incarnation, member } => {
            Reply::CapacityAdmission(directory.capacity_admission(&deployment, incarnation, &member).await?)
        }
        Op::ClaimWithCapacity { record, expected, revision } => {
            Reply::DeploymentReplace(directory.claim_with_capacity(record, expected, revision).await)
        }
        Op::ReceiverClock { domain } => Reply::ReceiverClock(directory.receiver_clock(domain).await?),
        Op::PublishReceiverClock { domain, publisher, observation } => {
            directory.publish_receiver_clock(domain, publisher, observation).await?;
            Reply::ReceiverClockPublished
        }
        Op::CreateDeployment { record } => Reply::Deployment(directory.create_deployment(record).await?),
        Op::DeploymentOccupancy => Reply::DeploymentOccupancy(directory.deployment_occupancy().await?),
        Op::AdmitDeployment { record, limit } => Reply::Deployment(directory.admit_deployment(record, limit).await?),
        Op::AdmitFleetDeployment { record, limit, attempt } => Reply::Deployment(directory.admit_fleet_deployment(record, limit, attempt).await?),
        Op::AdmitArchiveAlias { record, limit, attempt } => Reply::Deployment(directory.admit_archive_alias(record, limit, attempt).await?),
        Op::FleetCreationClosed { name, attempt } => Reply::FleetCreationClosed(directory.fleet_creation_closed(&name, attempt).await?),
        Op::Deployment { id } => Reply::OptionalDeployment(directory.deployment(&id).await?),
        Op::DeploymentByName { name } => Reply::OptionalDeployment(directory.deployment_by_name(&name).await?),
        Op::Deployments => Reply::Deployments(directory.deployments().await?),
        Op::TakeApplicationCheckpointProbes { namespaces, now } => {
            Reply::ApplicationCheckpointProbes(directory.take_application_checkpoint_probes(namespaces, now).await?)
        }
        Op::CompleteApplicationCheckpointProbe { id, expected, claim, activation_revision } => {
            Reply::ApplicationCheckpointCompleted(directory.complete_application_checkpoint_probe(&id, expected, claim, activation_revision).await?)
        }
        Op::TakeApplicationRetirements { namespaces, now } => {
            Reply::Deployments(directory.take_application_retirements(namespaces, now).await?)
        }
        Op::DeploymentsHeldBy { member } => Reply::Deployments(directory.deployments_held_by(&member).await?),
        Op::ReplaceDeployment { record, expected } => Reply::DeploymentReplace(directory.replace_deployment(record, expected).await),
        Op::ClaimOwnedDeployment { record, expected, writer } => Reply::DeploymentReplace(directory.claim_owned_deployment(record, expected, &writer).await),
        Op::ClearWriterHandoffPin { deployment, expected, pin } => Reply::DeploymentReplace(directory.clear_writer_handoff_pin(&deployment, expected, &pin).await),
        Op::RepinWriterHandoff { deployment, expected, previous, replacement } => Reply::DeploymentReplace(directory.repin_writer_handoff(&deployment, expected, &previous, &replacement).await),
        Op::AdmitReplacement { record, expected, limit } => Reply::DeploymentReplace(directory.admit_replacement(record, expected, limit).await),
        Op::RegisterMember { record } => Reply::Member(directory.register_member(record).await?),
        Op::Member { id } => Reply::OptionalMember(directory.member(&id).await?),
        Op::Members => Reply::Members(directory.members().await?),
        Op::ReplaceMember { record, expected } => Reply::MemberCas(directory.replace_member(record, expected).await?),
    })
}

/// Reads one line of at most `MAX_LINE` bytes into `line`; `false` at end of stream or on an over-long line.
async fn read_line<R: tokio::io::AsyncBufRead + Unpin>(reader: &mut R, line: &mut String) -> std::io::Result<bool> {
    line.clear();
    let read = reader.take(MAX_LINE).read_line(line).await?;
    Ok(read > 0 && line.ends_with('\n'))
}

/// Serves `directory` on `listener` until `cancellation` fires, then waits for the requests already being answered.
/// Requests on one connection are answered concurrently.
pub async fn serve(listener: TcpListener, directory: Arc<dyn Directory>, cancellation: CancellationToken) -> Result<()> {
    serve_with(listener, directory, ServeOptions::default(), cancellation).await
}

pub async fn serve_with(listener: TcpListener, directory: Arc<dyn Directory>, options: ServeOptions, cancellation: CancellationToken) -> Result<()> {
    if options.connection_requests == 0 || options.connection_requests > Semaphore::MAX_PERMITS {
        return Err(Anomaly::incorrect("rtdb.directory/connection-requests", "A directory connection must admit at least one request"));
    }
    let tracker = TaskTracker::new();
    loop {
        tokio::select! {
            _ = cancellation.cancelled() => break,
            accepted = listener.accept() => match accepted {
                Ok((stream, _)) => { tracker.spawn(serve_connection(stream, directory.clone(), options, cancellation.clone(), tracker.clone())); }
                // Typically descriptor exhaustion, which clears as connections close.
                Err(_) => tokio::time::sleep(Duration::from_millis(50)).await,
            },
        }
    }
    tracker.close();
    tracker.wait().await;
    Ok(())
}

/// The first line decides what the connection carries: a subscription is served on it alone, anything else makes it a request connection.
async fn serve_connection(stream: TcpStream, directory: Arc<dyn Directory>, options: ServeOptions, cancellation: CancellationToken, tracker: TaskTracker) {
    let _ = stream.set_nodelay(true);
    let (read_half, write_half) = stream.into_split();
    let mut reader = BufReader::new(read_half);
    let mut line = String::new();
    let more = tokio::select! {
        _ = cancellation.cancelled() => return,
        more = read_line(&mut reader, &mut line) => more,
    };
    if !matches!(more, Ok(true)) { return; }
    if let Ok(Incoming::Subscribe(Subscribe { id, subscribe: Feed::Deployments })) = serde_json::from_str::<Incoming>(&line) {
        // A subscriber sends nothing after subscribing, so its end of stream, or any line, ends the subscription.
        tokio::select! {
            _ = forward_changes(directory, id, BufWriter::new(write_half), cancellation) => {}
            _ = read_line(&mut reader, &mut line) => {}
        }
        return;
    }
    serve_requests(reader, line, write_half, directory, options, cancellation, tracker).await;
}

/// Answers requests concurrently, `first` being the line already read.
async fn serve_requests(
    mut reader: BufReader<tokio::net::tcp::OwnedReadHalf>, first: String, write_half: OwnedWriteHalf,
    directory: Arc<dyn Directory>, options: ServeOptions, cancellation: CancellationToken, tracker: TaskTracker,
) {
    let (responses, mut outgoing) = mpsc::channel::<String>(options.connection_requests);
    let requests = Arc::new(Semaphore::new(options.connection_requests));
    let writer_cancellation = cancellation.clone();
    tracker.spawn(async move {
        let mut writer = BufWriter::new(write_half);
        loop {
            let line = tokio::select! {
                _ = writer_cancellation.cancelled() => return,
                line = outgoing.recv() => match line { Some(line) => line, None => return },
            };
            if writer.write_all(line.as_bytes()).await.is_err() { return; }
            if outgoing.is_empty() && writer.flush().await.is_err() { return; }
        }
    });

    let mut line = first;
    loop {
        let refusal = match serde_json::from_str::<Incoming>(&line) {
            Ok(Incoming::Request(request)) => {
                let admitted = tokio::select! {
                    _ = cancellation.cancelled() => return,
                    admitted = Arc::clone(&requests).acquire_owned() => admitted,
                };
                let Ok(admitted) = admitted else { return };
                let (directory, responses) = (directory.clone(), responses.clone());
                tracker.spawn(async move {
                    let _admitted = admitted;
                    let result = dispatch(directory.as_ref(), request.op).await;
                    let _ = responses.send(encode(&Response { id: request.id, result })).await;
                });
                None
            }
            Ok(Incoming::Subscribe(Subscribe { id, .. })) => Some((id, Anomaly::incorrect("rtdb.directory/subscription-on-request-connection",
                "A subscription must be the first line of a connection of its own"))),
            Err(error) => {
                let Ok(RequestId { id }) = serde_json::from_str(&line) else { return };
                Some((id, Anomaly::incorrect("rtdb.directory/malformed-request", format!("Malformed directory request: {error}"))))
            }
        };
        if let Some((id, refusal)) = refusal {
            let refused = tokio::select! {
                _ = cancellation.cancelled() => return,
                sent = responses.send(encode(&Response { id, result: Err(refusal) })) => sent,
            };
            if refused.is_err() { return; }
        }
        let more = tokio::select! {
            _ = cancellation.cancelled() => return,
            more = read_line(&mut reader, &mut line) => more,
        };
        if !matches!(more, Ok(true)) { return; }
    }
}

/// Writes every current deployment record, then each change, until the connection closes or the feed lags.
/// Subscribing before the snapshot means no change between the two is lost; one that arrives older than the snapshot is dropped by the subscriber's `ChangeFeed`.
/// A subscriber that reads more slowly than changes apply holds the writes, so the feed lags and the subscription ends with `changes-lost`.
async fn forward_changes(directory: Arc<dyn Directory>, id: u64, mut writer: BufWriter<OwnedWriteHalf>, closed: CancellationToken) {
    let mut send = async |result: Result<DeploymentRecord>, flush: bool| {
        let line = encode(&Changed { id, result });
        let written = async { writer.write_all(line.as_bytes()).await?; if flush { writer.flush().await?; } std::io::Result::Ok(()) };
        tokio::select! {
            _ = closed.cancelled() => false,
            written = written => written.is_ok(),
        }
    };
    let Some(mut changes) = directory.deployment_changes() else {
        send(Err(Anomaly::unsupported("rtdb.directory/no-change-feed", "This directory has no change feed")), true).await;
        return;
    };
    match directory.deployments().await {
        Ok(records) => {
            let last = records.len();
            for (index, record) in records.into_iter().enumerate() {
                if !send(Ok(record), index + 1 == last).await { return; }
            }
        }
        Err(error) => { send(Err(error), true).await; return; }
    }
    loop {
        let change = tokio::select! {
            _ = closed.cancelled() => return,
            change = changes.recv() => change,
        };
        let sent = match change {
            Ok(record) => send(Ok(record), true).await,
            Err(broadcast::error::RecvError::Lagged(missed)) => {
                send(Err(Anomaly::new(AnomalyCategory::Busy, "rtdb.directory/changes-lost", format!("The subscriber fell {missed} changes behind"))), true).await;
                return;
            }
            Err(broadcast::error::RecvError::Closed) => { send(Err(unavailable("rtdb.directory/feed-closed", "The directory's change feed ended")), true).await; return; }
        };
        if !sent { return; }
    }
}

fn encode<T: Serialize>(value: &T) -> String {
    let mut line = serde_json::to_string(value).expect("directory messages serialize");
    line.push('\n');
    line
}

fn unavailable(code: &str, message: impl Into<String>) -> Anomaly { Anomaly::new(AnomalyCategory::Unavailable, code, message) }

fn lost(write: bool) -> Anomaly {
    let message = if write { "The directory connection was lost; the write may or may not have applied" } else { "The directory connection was lost" };
    unavailable("rtdb.directory/connection-lost", message)
}

/// One connection to a directory server.
struct Connection {
    outgoing: mpsc::Sender<String>,
    /// Requests awaiting their response; drained, under the same lock, when `closed` fires.
    pending: Mutex<HashMap<u64, oneshot::Sender<Result<Reply>>>>,
    closed: CancellationToken,
}

impl Connection {
    async fn open(address: &str, closed: CancellationToken) -> Result<Arc<Self>> {
        let stream = TcpStream::connect(address).await
            .map_err(|error| unavailable("rtdb.directory/connect", format!("Cannot reach the directory at {address}: {error}")).with_context("address", address.into()))?;
        let _ = stream.set_nodelay(true);
        let (read_half, write_half) = stream.into_split();
        let (outgoing, mut lines) = mpsc::channel::<String>(ServeOptions::DEFAULT_CONNECTION_REQUESTS);
        let connection = Arc::new(Self { outgoing, pending: Mutex::new(HashMap::new()), closed });

        let writer_closed = connection.closed.clone();
        tokio::spawn(async move {
            let mut writer = BufWriter::new(write_half);
            loop {
                let line = tokio::select! {
                    _ = writer_closed.cancelled() => return,
                    line = lines.recv() => match line { Some(line) => line, None => return },
                };
                let written = async { writer.write_all(line.as_bytes()).await?; if lines.is_empty() { writer.flush().await?; } std::io::Result::Ok(()) }.await;
                if written.is_err() { writer_closed.cancel(); return; }
            }
        });

        let reader_connection = connection.clone();
        tokio::spawn(async move {
            let connection = reader_connection;
            let mut reader = BufReader::new(read_half);
            let mut line = String::new();
            loop {
                let more = tokio::select! {
                    _ = connection.closed.cancelled() => break,
                    more = read_line(&mut reader, &mut line) => more,
                };
                if !matches!(more, Ok(true)) { break; }
                let Ok(response) = serde_json::from_str::<Response>(&line) else { break };
                if let Some(waiter) = connection.pending.lock().remove(&response.id) { let _ = waiter.send(response.result); }
            }
            connection.close();
        });
        Ok(connection)
    }

    fn close(&self) {
        let drained = {
            let mut pending = self.pending.lock();
            self.closed.cancel();
            std::mem::take(&mut *pending)
        };
        // Dropping each sender tells its waiter the connection is gone.
        drop(drained);
    }
}

/// Removes a request's waiter if the request is abandoned, as on a timeout.
struct Waiting<'a> { connection: &'a Connection, id: u64 }

impl Drop for Waiting<'_> {
    fn drop(&mut self) { self.connection.pending.lock().remove(&self.id); }
}

enum CallOutcome {
    Answered(Result<Reply>),
    Refused(Anomaly),
    Unknown(Anomaly),
}

enum Attempt {
    Answered(Result<Reply>),
    /// The request never left this process, so it may be resent whatever it is.
    NotSent,
    /// The connection closed after the request was handed to it.
    Lost,
}

/// A `Directory` served by `serve` in another process.
/// One connection is shared by every caller and requests on it are pipelined; a lost connection is replaced on the next request.
pub struct RemoteDirectory {
    address: String,
    request_timeout: Duration,
    next_id: AtomicU64,
    connection: tokio::sync::Mutex<Option<Arc<Connection>>>,
    /// Parent of every connection's `closed`, so dropping the client closes its connection and ends its subscription.
    shutdown: CancellationToken,
    /// The server's feed, relayed by a subscription started on the first `deployment_changes`.
    changes: Arc<ChangeFeed>,
    subscribed: Mutex<bool>,
}

impl RemoteDirectory {
    pub const DEFAULT_REQUEST_TIMEOUT: Duration = Duration::from_secs(5);

    pub async fn connect(address: &str) -> Result<Arc<Self>> { Self::connect_with_timeout(address, Self::DEFAULT_REQUEST_TIMEOUT).await }

    /// Connects now, so an unreachable address fails here; `request_timeout` bounds each call, including any reconnect it makes.
    pub async fn connect_with_timeout(address: &str, request_timeout: Duration) -> Result<Arc<Self>> {
        let directory = Self { address: address.to_owned(), request_timeout, next_id: AtomicU64::new(1), connection: tokio::sync::Mutex::new(None),
            shutdown: CancellationToken::new(), changes: Arc::new(ChangeFeed::new()), subscribed: Mutex::new(false) };
        tokio::time::timeout(request_timeout, directory.connection()).await.map_err(|_| directory.timed_out(false))??;
        Ok(Arc::new(directory))
    }

    async fn connection(&self) -> Result<Arc<Connection>> {
        let mut current = self.connection.lock().await;
        if let Some(connection) = current.as_ref().filter(|connection| !connection.closed.is_cancelled()) { return Ok(connection.clone()); }
        let connection = Connection::open(&self.address, self.shutdown.child_token()).await?;
        *current = Some(connection.clone());
        Ok(connection)
    }

    fn timed_out(&self, write: bool) -> Anomaly {
        let message = if write { "The directory did not answer in time; the write may or may not have applied" } else { "The directory did not answer in time" };
        unavailable("rtdb.directory/timeout", message).with_context("address", self.address.clone().into())
    }

    async fn attempt(&self, connection: &Connection, op: &Op, sent: &mut bool) -> Attempt {
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let (sender, receiver) = oneshot::channel();
        {
            let mut pending = connection.pending.lock();
            if connection.closed.is_cancelled() { return Attempt::NotSent; }
            pending.insert(id, sender);
        }
        let waiting = Waiting { connection, id };
        let queued = tokio::select! {
            _ = connection.closed.cancelled() => return Attempt::NotSent,
            queued = connection.outgoing.send(encode(&Outgoing { id, op })) => queued,
        };
        if queued.is_err() { return Attempt::NotSent; }
        *sent = true;
        let answer = receiver.await;
        drop(waiting);
        match answer { Ok(result) => Attempt::Answered(result), Err(_) => Attempt::Lost }
    }

    async fn write_deployment(&self, op: Op) -> ReplaceOutcome<DeploymentRecord> {
        match self.call_tracked(op).await {
            CallOutcome::Answered(Ok(Reply::DeploymentReplace(outcome))) => outcome,
            CallOutcome::Answered(Ok(other)) => ReplaceOutcome::Unknown(protocol(other)),
            CallOutcome::Answered(Err(error)) | CallOutcome::Refused(error) => ReplaceOutcome::Refused(error),
            CallOutcome::Unknown(error) => ReplaceOutcome::Unknown(error),
        }
    }

    async fn call_tracked(&self, op: Op) -> CallOutcome {
        let write = !op.is_read();
        let mut sent = false;
        let exchange = async {
            let mut resent = false;
            loop {
                let connection = match self.connection().await {
                    Ok(connection) => connection,
                    Err(error) => return CallOutcome::Refused(error),
                };
                match self.attempt(&connection, &op, &mut sent).await {
                    Attempt::Answered(result) => return CallOutcome::Answered(result),
                    Attempt::NotSent => continue,
                    Attempt::Lost if !write && !resent => {
                        sent = false;
                        resent = true;
                    }
                    Attempt::Lost => return CallOutcome::Unknown(lost(write)),
                }
            }
        };
        match tokio::time::timeout(self.request_timeout, exchange).await {
            Ok(outcome) => outcome,
            Err(_) if sent => CallOutcome::Unknown(self.timed_out(write)),
            Err(_) => CallOutcome::Refused(self.timed_out(false)),
        }
    }

    async fn call(&self, op: Op) -> Result<Reply> {
        match self.call_tracked(op).await {
            CallOutcome::Answered(result) => result,
            CallOutcome::Refused(error) | CallOutcome::Unknown(error) => Err(error),
        }
    }
}

const RESUBSCRIBE_MIN: Duration = Duration::from_millis(50);
const RESUBSCRIBE_MAX: Duration = Duration::from_secs(2);

/// Relays the server's feed into `changes`, resubscribing with backoff whenever the subscription ends, until `shutdown`.
/// Each subscription opens with a snapshot, so whatever changed while it was down reaches `changes` as the latest version.
async fn relay_changes(address: String, request_timeout: Duration, changes: Arc<ChangeFeed>, shutdown: CancellationToken) {
    let mut backoff = RESUBSCRIBE_MIN;
    loop {
        let received = tokio::select! {
            _ = shutdown.cancelled() => return,
            received = follow_changes(&address, request_timeout, &changes) => received,
        };
        if received { backoff = RESUBSCRIBE_MIN; }
        tokio::select! {
            _ = shutdown.cancelled() => return,
            _ = tokio::time::sleep(backoff) => {}
        }
        backoff = (backoff * 2).min(RESUBSCRIBE_MAX);
    }
}

/// Follows one subscription until it ends; whether it delivered anything.
async fn follow_changes(address: &str, request_timeout: Duration, changes: &ChangeFeed) -> bool {
    let Ok(Ok(stream)) = tokio::time::timeout(request_timeout, TcpStream::connect(address)).await else { return false };
    let _ = stream.set_nodelay(true);
    let (read_half, mut write_half) = stream.into_split();
    if write_half.write_all(encode(&Subscribe { id: 0, subscribe: Feed::Deployments }).as_bytes()).await.is_err() { return false; }
    let mut reader = BufReader::new(read_half);
    let mut line = String::new();
    let mut received = false;
    while let Ok(true) = read_line(&mut reader, &mut line).await {
        match serde_json::from_str::<Changed>(&line) {
            Ok(Changed { result: Ok(record), .. }) => { received = true; changes.publish(record); }
            _ => break,
        }
    }
    received
}

impl Drop for RemoteDirectory {
    fn drop(&mut self) { self.shutdown.cancel(); }
}

fn protocol(reply: Reply) -> Anomaly {
    Anomaly::fault("rtdb.directory/protocol", format!("The directory answered with an unexpected reply: {reply:?}"))
}

#[async_trait]
impl Directory for RemoteDirectory {
    async fn warm_placements(&self, member: &MemberId, after: Option<&str>) -> Result<crate::WarmPlacementPage> {
        match self.call(Op::WarmPlacements { member: member.clone(), after: after.map(str::to_owned) }).await? {
            Reply::WarmPlacements(page) => Ok(page),
            other => Err(protocol(other)),
        }
    }

    async fn capacity_worker_is_draining(&self, member: &MemberId) -> Result<bool> {
        match self.call(Op::CapacityWorkerIsDraining { member: member.clone() }).await {
            Ok(Reply::CapacityWorkerIsDraining(draining)) => Ok(draining),
            Ok(other) => Err(protocol(other)),
            Err(error) if error.code == "rtdb.directory/malformed-request" => {
                Ok(self.capacity_state().await?.draining.contains(member))
            }
            Err(error) => Err(error),
        }
    }

    async fn sharded_capacity_signal(&self) -> Result<Option<[u64; crate::CAPACITY_SIGNAL_SHARDS]>> {
        match self.call(Op::ShardedCapacitySignal).await {
            Ok(Reply::ShardedCapacitySignal(signal)) => Ok(signal),
            Ok(other) => Err(protocol(other)),
            Err(error) if error.code == "rtdb.directory/malformed-request" => Ok(None),
            Err(error) => Err(error),
        }
    }

    async fn capacity_state(&self) -> Result<crate::PlacementCapacityState> {
        match self.call(Op::CapacityState).await? { Reply::CapacityState(state) => Ok(state), other => Err(protocol(other)) }
    }

    async fn committed_placement(&self, deployment: &str, incarnation: u64) -> Result<Option<crate::CommittedPlacement>> {
        match self.call(Op::CommittedPlacement { deployment: deployment.into(), incarnation }).await? {
            Reply::CommittedPlacement(placement) => Ok(placement),
            other => Err(protocol(other)),
        }
    }

    async fn warm_candidates(&self, deployment: &str, incarnation: u64) -> Result<Vec<MemberId>> {
        match self.call(Op::WarmCandidates { deployment: deployment.to_owned(), incarnation }).await {
            Ok(Reply::WarmCandidates(members)) => Ok(members),
            Ok(other) => Err(protocol(other)),
            Err(error) if error.code == "rtdb.directory/malformed-request" => {
                Ok(self.capacity_state().await?.warm_candidates(deployment, incarnation))
            }
            Err(error) => Err(error),
        }
    }

    async fn change_capacity(&self, change: crate::CapacityChange) -> Result<bool> {
        match self.call(Op::ChangeCapacity { change }).await? { Reply::CapacityChanged(changed) => Ok(changed), other => Err(protocol(other)) }
    }

    async fn capacity_admission(&self, deployment: &str, incarnation: u64, member: &MemberId) -> Result<Option<crate::PlacementAdmission>> {
        match self.call(Op::CapacityAdmission { deployment: deployment.into(), incarnation, member: member.clone() }).await? {
            Reply::CapacityAdmission(admission) => Ok(admission),
            other => Err(protocol(other)),
        }
    }

    async fn claim_with_capacity(&self, record: DeploymentRecord, expected: Version, revision: u64) -> ReplaceOutcome<DeploymentRecord> {
        self.write_deployment(Op::ClaimWithCapacity { record, expected, revision }).await
    }

    async fn receiver_clock(&self, domain: uuid::Uuid) -> Result<Option<crate::ReceiverClockSample>> {
        match self.call(Op::ReceiverClock { domain }).await? {
            Reply::ReceiverClock(sample) => Ok(sample),
            other => Err(protocol(other)),
        }
    }

    async fn publish_receiver_clock(&self, domain: uuid::Uuid, publisher: uuid::Uuid, observation: rtdb_types::Timestamp) -> Result<()> {
        match self.call(Op::PublishReceiverClock { domain, publisher, observation }).await? {
            Reply::ReceiverClockPublished => Ok(()),
            other => Err(protocol(other)),
        }
    }

    async fn deployment_occupancy(&self) -> Result<u64> {
        match self.call(Op::DeploymentOccupancy).await? { Reply::DeploymentOccupancy(count) => Ok(count), other => Err(protocol(other)) }
    }
    async fn admit_deployment(&self, record: DeploymentRecord, limit: u64) -> Result<DeploymentRecord> {
        match self.call(Op::AdmitDeployment { record, limit }).await? { Reply::Deployment(record) => Ok(record), other => Err(protocol(other)) }
    }
    async fn admit_fleet_deployment(&self, record: DeploymentRecord, limit: u64, attempt: NonZeroU64) -> Result<DeploymentRecord> {
        match self.call(Op::AdmitFleetDeployment { record, limit, attempt }).await? { Reply::Deployment(record) => Ok(record), other => Err(protocol(other)) }
    }
    async fn admit_archive_alias(&self, record: DeploymentRecord, limit: u64, attempt: NonZeroU64) -> Result<DeploymentRecord> {
        match self.call(Op::AdmitArchiveAlias { record, limit, attempt }).await? { Reply::Deployment(record) => Ok(record), other => Err(protocol(other)) }
    }
    async fn fleet_creation_closed(&self, name: &str, attempt: NonZeroU64) -> Result<bool> {
        match self.call(Op::FleetCreationClosed { name: name.to_owned(), attempt }).await? { Reply::FleetCreationClosed(closed) => Ok(closed), other => Err(protocol(other)) }
    }
    async fn create_deployment(&self, record: DeploymentRecord) -> Result<DeploymentRecord> {
        match self.call(Op::CreateDeployment { record }).await? { Reply::Deployment(record) => Ok(record), other => Err(protocol(other)) }
    }
    async fn deployment(&self, id: &str) -> Result<Option<DeploymentRecord>> {
        match self.call(Op::Deployment { id: id.to_owned() }).await? { Reply::OptionalDeployment(record) => Ok(record), other => Err(protocol(other)) }
    }
    async fn deployment_by_name(&self, name: &str) -> Result<Option<DeploymentRecord>> {
        match self.call(Op::DeploymentByName { name: name.to_owned() }).await? { Reply::OptionalDeployment(record) => Ok(record), other => Err(protocol(other)) }
    }
    async fn deployments(&self) -> Result<Vec<DeploymentRecord>> {
        match self.call(Op::Deployments).await? { Reply::Deployments(records) => Ok(records), other => Err(protocol(other)) }
    }
    async fn take_application_checkpoint_probes(&self, namespaces: StorageNamespaces, now: i64) -> Result<Vec<crate::ApplicationCheckpointProbe>> {
        match self.call(Op::TakeApplicationCheckpointProbes { namespaces, now }).await? {
            Reply::ApplicationCheckpointProbes(probes) => Ok(probes),
            other => Err(protocol(other)),
        }
    }
    async fn complete_application_checkpoint_probe(&self, id: &str, expected: Version, claim: uuid::Uuid, activation_revision: u64) -> Result<bool> {
        match self.call(Op::CompleteApplicationCheckpointProbe { id: id.to_owned(), expected, claim, activation_revision }).await? {
            Reply::ApplicationCheckpointCompleted(completed) => Ok(completed),
            other => Err(protocol(other)),
        }
    }
    async fn take_application_retirements(&self, namespaces: StorageNamespaces, now: i64) -> Result<Vec<DeploymentRecord>> {
        match self.call(Op::TakeApplicationRetirements { namespaces, now }).await? {
            Reply::Deployments(records) => Ok(records),
            other => Err(protocol(other)),
        }
    }
    async fn deployments_held_by(&self, member: &MemberId) -> Result<Vec<DeploymentRecord>> {
        match self.call(Op::DeploymentsHeldBy { member: member.clone() }).await? { Reply::Deployments(records) => Ok(records), other => Err(protocol(other)) }
    }
    async fn replace_deployment(&self, record: DeploymentRecord, expected: Version) -> ReplaceOutcome<DeploymentRecord> {
        self.write_deployment(Op::ReplaceDeployment { record, expected }).await
    }
    async fn claim_owned_deployment(&self, record: DeploymentRecord, expected: Version, writer: &WriterAssignment) -> ReplaceOutcome<DeploymentRecord> {
        self.write_deployment(Op::ClaimOwnedDeployment { record, expected, writer: writer.clone() }).await
    }
    async fn clear_writer_handoff_pin(&self, deployment: &str, expected: Version, pin: &WriterHandoffPin) -> ReplaceOutcome<DeploymentRecord> {
        self.write_deployment(Op::ClearWriterHandoffPin { deployment: deployment.to_owned(), expected, pin: pin.clone() }).await
    }
    async fn repin_writer_handoff(&self, deployment: &str, expected: Version, previous: &WriterHandoffPin, replacement: &WriterHandoffPin) -> ReplaceOutcome<DeploymentRecord> {
        self.write_deployment(Op::RepinWriterHandoff {
            deployment: deployment.to_owned(), expected, previous: previous.clone(), replacement: replacement.clone(),
        }).await
    }
    async fn admit_replacement(&self, record: DeploymentRecord, expected: Version, limit: u64) -> ReplaceOutcome<DeploymentRecord> {
        self.write_deployment(Op::AdmitReplacement { record, expected, limit }).await
    }
    async fn register_member(&self, record: MemberRecord) -> Result<MemberRecord> {
        match self.call(Op::RegisterMember { record }).await? { Reply::Member(record) => Ok(record), other => Err(protocol(other)) }
    }
    async fn member(&self, id: &MemberId) -> Result<Option<MemberRecord>> {
        match self.call(Op::Member { id: id.clone() }).await? { Reply::OptionalMember(record) => Ok(record), other => Err(protocol(other)) }
    }
    async fn members(&self) -> Result<Vec<MemberRecord>> {
        match self.call(Op::Members).await? { Reply::Members(records) => Ok(records), other => Err(protocol(other)) }
    }
    async fn replace_member(&self, record: MemberRecord, expected: Version) -> Result<Cas<MemberRecord>> {
        match self.call(Op::ReplaceMember { record, expected }).await? { Reply::MemberCas(cas) => Ok(cas), other => Err(protocol(other)) }
    }
    /// Outside a Tokio runtime there is nothing to relay the server's feed on, so there is no feed.
    fn change_feed(&self) -> Option<&ChangeFeed> {
        let mut subscribed = self.subscribed.lock();
        if !*subscribed {
            let runtime = tokio::runtime::Handle::try_current().ok()?;
            runtime.spawn(relay_changes(self.address.clone(), self.request_timeout, self.changes.clone(), self.shutdown.clone()));
            *subscribed = true;
        }
        Some(&self.changes)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{contract, MemoryDirectory};

    #[test]
    fn directory_refuses_retired_fork_requests() {
        let child = DeploymentRecord::new("child", "acme", 0);
        let requests = [
            serde_json::json!({"stage_fork": {"child": child, "preparation": {"token": uuid::Uuid::new_v4(), "generation": 0}}}),
            serde_json::json!({"create_fork": {"child": child, "expected_parent": 1}}),
        ];
        for request in requests {
            assert!(serde_json::from_value::<Op>(request).is_err());
        }
    }

    #[test]
    fn directory_rejects_fields_outside_the_envelope_and_operation() {
        assert!(matches!(serde_json::from_str::<Incoming>(r#"{"id":1,"op":"deployments"}"#),
            Ok(Incoming::Request(Request { op: Op::Deployments, .. }))));
        assert!(matches!(serde_json::from_str::<Incoming>(r#"{"id":1,"subscribe":"deployments"}"#),
            Ok(Incoming::Subscribe(Subscribe { subscribe: Feed::Deployments, .. }))));
        for request in [
            r#"{"id":1,"op":"deployments","extra":false}"#,
            r#"{"id":1,"subscribe":"deployments","extra":false}"#,
            r#"{"id":1,"op":"deployments","subscribe":"deployments"}"#,
            r#"{"id":1,"op":{"deployment":{"id":"shop","extra":false}}}"#,
        ] {
            assert!(serde_json::from_str::<Incoming>(request).is_err(), "{request}");
        }
    }

    #[test]
    fn deployment_records_reject_retired_fork_stage_metadata() {
        let mut record = serde_json::to_value(DeploymentRecord::new("child", "acme", 0)).unwrap();
        record["fork_stage"] = serde_json::json!({
            "source_lineage": "parent",
            "preparation": {"token": uuid::Uuid::new_v4(), "generation": 0},
        });
        assert!(serde_json::from_value::<DeploymentRecord>(record).is_err());
    }

    struct Served { address: String, cancellation: CancellationToken, server: tokio::task::JoinHandle<Result<()>> }

    impl Served {
        async fn stop(self) {
            self.cancellation.cancel();
            self.server.await.expect("server task").expect("server");
        }
    }

    async fn serve_on(listener: TcpListener, directory: Arc<dyn Directory>) -> Served {
        let address = listener.local_addr().unwrap().to_string();
        let cancellation = CancellationToken::new();
        let server = tokio::spawn(serve(listener, directory, cancellation.clone()));
        Served { address, cancellation, server }
    }

    async fn served(directory: Arc<dyn Directory>) -> Served { serve_on(TcpListener::bind("127.0.0.1:0").await.unwrap(), directory).await }

    #[tokio::test]
    async fn a_served_memory_directory_meets_the_contract() {
        let served = served(MemoryDirectory::new()).await;
        let remote = RemoteDirectory::connect(&served.address).await.unwrap();
        contract::run(remote.as_ref()).await;
        drop(remote);
        served.stop().await;
    }

    #[tokio::test]
    async fn atomic_owned_writer_claim_over_the_network() {
        let served = served(MemoryDirectory::new()).await;
        let remote = RemoteDirectory::connect(&served.address).await.unwrap();
        contract::atomic_owned_writer_claim(remote.as_ref()).await;
        drop(remote);
        served.stop().await;
    }

    #[tokio::test]
    async fn installed_writer_handoff_pin_over_the_network() {
        let served = served(MemoryDirectory::new()).await;
        let remote = RemoteDirectory::connect(&served.address).await.unwrap();
        contract::installed_writer_handoff_pin(remote.as_ref()).await;
        drop(remote);
        served.stop().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrent_claims_over_the_network_have_one_winner_per_epoch() {
        let served = served(MemoryDirectory::new()).await;
        let mut clients: Vec<Arc<dyn Directory>> = Vec::new();
        for _ in 0..4 { clients.push(RemoteDirectory::connect(&served.address).await.unwrap()); }
        contract::concurrent_claims(&clients, 16, 25).await;
        drop(clients);
        served.stop().await;
    }

    #[tokio::test]
    async fn a_server_side_conflict_stays_a_conflict() {
        let served = served(MemoryDirectory::new()).await;
        let remote = RemoteDirectory::connect(&served.address).await.unwrap();
        remote.create_deployment(DeploymentRecord::new("shop", "acme", 0)).await.unwrap();
        let refused = remote.create_deployment(DeploymentRecord::new("shop", "acme", 0)).await.unwrap_err();
        assert_eq!(refused, crate::exists("Deployment name", "shop"));
        drop(remote);
        served.stop().await;
    }

    #[tokio::test]
    async fn a_client_reconnects_after_the_server_restarts() {
        let directory = MemoryDirectory::new();
        let served = served(directory.clone()).await;
        let address = served.address.clone();
        let remote = RemoteDirectory::connect(&address).await.unwrap();
        let created = remote.create_deployment(DeploymentRecord::new("shop", "acme", 0)).await.unwrap();
        served.stop().await;

        assert!(remote.deployment(&created.id).await.is_err(), "nothing answers while the server is down");
        let socket = tokio::net::TcpSocket::new_v4().unwrap();
        socket.set_reuseaddr(true).unwrap();
        socket.bind(address.parse().unwrap()).unwrap();
        let restarted = serve_on(socket.listen(64).unwrap(), directory).await;
        assert_eq!(remote.deployment(&created.id).await.unwrap(), Some(created));
        drop(remote);
        restarted.stop().await;
    }

    #[tokio::test]
    async fn a_silent_server_times_out_as_unavailable() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap().to_string();
        let silent = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            tokio::time::sleep(Duration::from_secs(60)).await;
            drop(stream);
        });
        let remote = RemoteDirectory::connect_with_timeout(&address, Duration::from_millis(100)).await.unwrap();
        let refused = remote.deployment("absent").await.unwrap_err();
        assert_eq!((refused.category, refused.code.as_str()), (AnomalyCategory::Unavailable, "rtdb.directory/timeout"));
        silent.abort();
    }

    /// Waits until `receiver` has seen every one of `records`, which shows the subscription is established.
    async fn await_versions(receiver: &mut broadcast::Receiver<DeploymentRecord>, records: &[DeploymentRecord]) {
        let mut awaited = records.iter().map(|record| (record.id.clone(), record.version)).collect::<HashMap<_, _>>();
        tokio::time::timeout(Duration::from_secs(10), async {
            while !awaited.is_empty() {
                let seen = receiver.recv().await.expect("the feed runs");
                if awaited.get(&seen.id).is_some_and(|version| seen.version >= *version) { awaited.remove(&seen.id); }
            }
        }).await.expect("the records arrive");
    }

    async fn await_version(receiver: &mut broadcast::Receiver<DeploymentRecord>, record: &DeploymentRecord) {
        await_versions(receiver, std::slice::from_ref(record)).await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn the_network_feed_delivers_every_change_in_version_order() {
        use std::collections::BTreeMap;
        let directory = MemoryDirectory::new();
        let served = served(directory.clone()).await;
        let remote = RemoteDirectory::connect(&served.address).await.unwrap();
        let mut records = Vec::new();
        for index in 0..4 { records.push(remote.create_deployment(DeploymentRecord::new(format!("shop-{index}"), "acme", 0)).await.unwrap()); }
        let mut receiver = remote.deployment_changes().expect("the remote directory relays the server's feed");
        await_versions(&mut receiver, &records).await;

        let seen = records.iter().map(|record| (record.id.clone(), record.version)).collect::<BTreeMap<_, _>>();
        let last = crate::feed::tests::replace_concurrently(remote.clone(), records, 50).await;
        crate::feed::tests::expect_every_change(&mut receiver, seen, &last).await;
        drop(remote);
        served.stop().await;
    }

    #[tokio::test]
    async fn the_network_feed_resubscribes_and_catches_up_after_the_server_restarts() {
        let directory = MemoryDirectory::new();
        let served = served(directory.clone()).await;
        let address = served.address.clone();
        let remote = RemoteDirectory::connect(&address).await.unwrap();
        let created = remote.create_deployment(DeploymentRecord::new("shop", "acme", 0)).await.unwrap();
        let mut receiver = remote.deployment_changes().unwrap();
        await_version(&mut receiver, &created).await;
        served.stop().await;

        let mut changed = created.clone();
        changed.epoch = 7;
        let changed = directory.replace_deployment(changed, created.version).await.applied().unwrap();
        let socket = tokio::net::TcpSocket::new_v4().unwrap();
        socket.set_reuseaddr(true).unwrap();
        socket.bind(address.parse().unwrap()).unwrap();
        let restarted = serve_on(socket.listen(64).unwrap(), directory).await;
        let seen = tokio::time::timeout(Duration::from_secs(10), receiver.recv()).await.expect("the change made while down arrives").unwrap();
        assert_eq!(seen, changed);
        drop(remote);
        restarted.stop().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_subscriber_that_stops_reading_loses_the_feed_instead_of_the_server_buffering_it() {
        let directory = MemoryDirectory::new();
        let served = served(directory.clone()).await;
        let mut record = directory.create_deployment(DeploymentRecord::new("x".repeat(4096), "acme", 0)).await.unwrap();
        let mut subscriber = TcpStream::connect(&served.address).await.unwrap();
        subscriber.write_all(b"{\"id\":1,\"subscribe\":\"deployments\"}\n").await.unwrap();
        let mut lines = BufReader::new(subscriber).lines();
        let snapshot = tokio::time::timeout(Duration::from_secs(10), lines.next_line()).await.unwrap().unwrap().unwrap();
        assert!(snapshot.contains(&record.id), "the subscription opens with the snapshot");

        for epoch in 1..=10_000 {
            let mut changed = record.clone();
            changed.epoch = epoch;
            record = directory.replace_deployment(changed, record.version).await.applied().unwrap();
        }
        let lost = tokio::time::timeout(Duration::from_secs(60), async {
            while let Some(line) = lines.next_line().await.unwrap() {
                if line.contains("rtdb.directory/changes-lost") { return true; }
            }
            false
        }).await.unwrap();
        assert!(lost, "a subscriber more than the socket and the feed behind is told it lost changes");
        served.stop().await;
    }

    #[tokio::test]
    async fn a_request_connection_refuses_a_subscription_and_keeps_answering_requests() {
        let directory = MemoryDirectory::new();
        let served = served(directory.clone()).await;
        let created = directory.create_deployment(DeploymentRecord::new("shop", "acme", 0)).await.unwrap();
        let mut client = TcpStream::connect(&served.address).await.unwrap();
        client.write_all(b"{\"id\":1,\"op\":\"deployments\"}\n{\"id\":2,\"subscribe\":\"deployments\"}\n{\"id\":3,\"op\":\"deployments\"}\n").await.unwrap();
        let mut lines = BufReader::new(client).lines();
        let mut replies = HashMap::new();
        tokio::time::timeout(Duration::from_secs(10), async {
            while replies.len() < 3 {
                let line = lines.next_line().await.unwrap().expect("the connection stays open");
                let response: Response = serde_json::from_str(&line).expect("only replies arrive on a request connection");
                replies.insert(response.id, response.result);
            }
        }).await.unwrap();
        let refused = replies.remove(&2).unwrap().unwrap_err();
        assert_eq!(refused.code, "rtdb.directory/subscription-on-request-connection");
        for id in [1, 3] {
            assert!(matches!(replies.remove(&id), Some(Ok(Reply::Deployments(records))) if records == [created.clone()]));
        }
        served.stop().await;
    }

    #[tokio::test]
    async fn a_server_refuses_a_connection_window_of_no_requests() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let refused = serve_with(listener, MemoryDirectory::new(), ServeOptions { connection_requests: 0 }, CancellationToken::new()).await.unwrap_err();
        assert_eq!(refused.category, AnomalyCategory::Incorrect);
    }

    #[tokio::test]
    async fn a_watch_over_the_network_sees_a_change_within_milliseconds() {
        let served = served(MemoryDirectory::new()).await;
        let remote = RemoteDirectory::connect(&served.address).await.unwrap();
        let created = remote.create_deployment(DeploymentRecord::new("shop", "acme", 0)).await.unwrap();
        let mut probe = remote.deployment_changes().unwrap();
        await_version(&mut probe, &created).await;
        let mut watched = crate::watch_deployment(remote.clone(), created.id.clone(), Duration::from_secs(60));
        tokio::time::timeout(Duration::from_secs(5), watched.changed()).await.unwrap().unwrap();

        let mut changed = created.clone();
        changed.epoch = 1;
        let changed = remote.replace_deployment(changed, created.version).await.applied().unwrap();
        tokio::time::timeout(Duration::from_millis(500), watched.changed()).await.expect("the change arrives long before the next poll").unwrap();
        assert_eq!(watched.borrow().as_ref().unwrap().version, changed.version);
        drop(watched);
        drop(remote);
        served.stop().await;
    }

    #[tokio::test]
    async fn replace_deployment_distinguishes_refused_from_unknown_over_the_network() {
        let directory = MemoryDirectory::new();
        let served = served(directory.clone()).await;
        let remote = RemoteDirectory::connect(&served.address).await.unwrap();
        let created = remote.create_deployment(DeploymentRecord::new("shop", "acme", 0)).await.unwrap();

        let mut renamed = created.clone();
        renamed.name = "renamed".into();
        let refused = remote.replace_deployment(renamed, created.version).await.refused().expect("rename is definitely refused");
        assert_eq!(refused.code, "rtdb.directory/rename");

        // An unreachable server refuses before sending (first clear the closed connection with a read).
        served.stop().await;
        assert!(remote.deployment(&created.id).await.is_err());
        let mut next = created.clone();
        next.epoch = 1;
        let unreachable = remote.replace_deployment(next.clone(), created.version).await.refused().expect("unreached server never received the write");
        assert_eq!(unreachable.code, "rtdb.directory/connect");
        drop(remote);

        // A server that reads the request and drops the connection leaves the outcome unknown.
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap().to_string();
        let dropper = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut reader = BufReader::new(stream);
            let mut line = String::new();
            let _ = reader.read_line(&mut line).await;
        });
        let remote = RemoteDirectory::connect_with_timeout(&address, Duration::from_secs(5)).await.unwrap();
        let dropped = remote.replace_deployment(next.clone(), created.version).await.unknown().expect("dropped connection after send is unknown");
        assert_eq!(dropped.code, "rtdb.directory/connection-lost");
        dropper.await.unwrap();
        drop(remote);

        // A silent server that accepts the request leaves the replace outcome unknown on timeout.
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap().to_string();
        let silent = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            tokio::time::sleep(Duration::from_secs(60)).await;
            drop(stream);
        });
        let remote = RemoteDirectory::connect_with_timeout(&address, Duration::from_millis(100)).await.unwrap();
        let timed_out = remote.replace_deployment(next, created.version).await.unknown().expect("sent write with no reply is unknown");
        assert_eq!(timed_out.code, "rtdb.directory/timeout");
        silent.abort();
    }
}
