//! The control protocol between the cell and a node's agent uses newline-delimited JSON and can hand off to Pgwire or an Arrow IPC body.
//! In a cell with a secret, every request carries a grant signed with it, and a node refuses one that does not.

use std::future::Future;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use rtdb_columnar::{MemoryBudget, MemoryReservation};
use rtdb_query::FragmentBytes;
use rtdb_types::{Anomaly, AnomalyCategory, Result};
use serde::{Deserialize, Serialize};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Semaphore, watch};
use tokio_util::sync::CancellationToken;

pub(crate) const NODE_UNDER_PRESSURE: &str = "rtdb.multi/node-under-pressure";
pub(crate) const NOT_CLAIMABLE: &str = "rtdb.multi/not-claimable";
pub(crate) const CLAIM_CONTENDED: &str = "rtdb.multi/claim-contended";
pub(crate) const ACTIVATION_RATE_LIMITED: &str = "rtdb.multi/activation-rate-limited";

pub(crate) const WRITER_PGWIRE_UNREACHABLE: &str = "rtdb.multi/writer-pgwire-unreachable";
pub(crate) const WRITER_CONTROL_UNREACHABLE: &str = "rtdb.multi/writer-control-unreachable";
const CONTROL_IO: &str = "rtdb.multi/control-io";
const CONTROL_TIMEOUT: &str = "rtdb.multi/control-timeout";

pub(crate) fn unreachable_control(code: &str) -> bool { matches!(code, CONTROL_IO | CONTROL_TIMEOUT) }

pub(crate) fn retryable_activation(code: &str) -> bool { matches!(code, NODE_UNDER_PRESSURE | CLAIM_CONTENDED | ACTIVATION_RATE_LIMITED | WRITER_PGWIRE_UNREACHABLE | WRITER_CONTROL_UNREACHABLE) }

pub(crate) async fn retry_activation<T, F: Future<Output = Result<T>>>(window: Duration, mut attempt: impl FnMut() -> F) -> Result<T> {
    let latest_start = tokio::time::Instant::now() + window;
    loop {
        let result = attempt().await;
        let Err(error) = &result else { return result; };
        if !retryable_activation(&error.code) { return result; }
        let delay = if matches!(error.code.as_ref(), ACTIVATION_RATE_LIMITED | WRITER_PGWIRE_UNREACHABLE | WRITER_CONTROL_UNREACHABLE) { Duration::from_millis(100) } else { Duration::from_millis(25) };
        let retry_at = tokio::time::Instant::now() + delay;
        if retry_at >= latest_start { return result; }
        tokio::time::sleep_until(retry_at).await;
        if tokio::time::Instant::now() >= latest_start { return result; }
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", tag = "op")]
pub enum Request {
    /// Become the deployment's holder, or name who is.
    Activate { name: String },
    ActivateOrdered { name: String, activation: OrderedActivation },
    ActivateForMove { name: String, ticket: MoveTicket },
    WriterHandoff { name: String, command: WriterHandoffCommand },
    /// Flush, release the placement, and stop running the deployment.
    Park { name: String },
    ParkForMove { name: String, epoch: u64, ticket: MoveTicket },
    /// Answers Done while the agent is serving: the controller's liveness probe.
    Ping,
    OpenPgwire,
    FlightEndpoint,
    HoldingLoads { #[serde(default)] measure_query_cpu: bool },
    ReadLoads,
    /// A client is using the deployment through a gateway.
    Touch { name: String },
    /// Serve the deployment's reads from a log-fed replica on this node.
    Subscribe { name: String },
    /// Serve a deployment using a read index before capturing an implicit basis.
    SubscribeFresh { name: String },
    SubscribeOrderedFresh {
        name: String,
        placement: ordered_logkeeper::ordered::Placement,
        enrollment: ordered_logkeeper::ordered::Enrollment,
        epoch: u64,
    },
    /// Serve the deployment's reads as of its checkpoint, from object storage alone.
    Snapshot { name: String },
    /// Flush the deployment this node holds and wait for the block's adoption, keeping the holding.
    Flush { name: String },
    MaintainApplication { name: String, parked: Option<ParkedApplication> },
    FenceClassicMigration { name: String, stage: Box<rtdb_directory::CheckpointStage> },
    StageSqlErasure { name: String, request: crate::journal::hosted::erasure::SqlErasureRequest },
    /// Pin the named captured checkpoint through this writer's exact installed basis.
    PinCheckpointSuffix {
        name: String,
        deployment: uuid::Uuid,
        lease: uuid::Uuid,
        capture: uuid::Uuid,
        basis: rtdb_types::TransactionKey,
        expires_at_ms: i64,
    },
    /// Publish a compaction a worker produced, as the deployment's holder; the notification is an encoded TriesAdded.
    PublishCompaction { name: String, notification: Vec<u8>, grant: String },
    /// Read a fragment of another node's scan of the deployment, at the fragment's basis (`RefineKeyForLargeDeployments`).
    #[serde(rename = "scan_scoped_fragment")]
    ScanFragment { name: String, fragment: rtdb_query::ScanFragment, grant: String },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct OrderedPredecessor {
    pub epoch: u64,
    pub enrollment: Option<ordered_logkeeper::ordered::Enrollment>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct OrderedActivation {
    pub predecessor: OrderedPredecessor,
    pub target: ordered_logkeeper::ordered::Enrollment,
    pub takeover: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) placement: Option<ordered_logkeeper::ordered::Placement>,
    nonce: uuid::Uuid,
    proof: [u8; 32],
}

impl OrderedActivation {
    pub(crate) fn issue(
        secret: &crate::capability::CellSecret, name: &str, placement: ordered_logkeeper::ordered::Placement,
        predecessor: OrderedPredecessor, target: ordered_logkeeper::ordered::Enrollment, takeover: bool,
    ) -> Self {
        let mut activation = Self { predecessor, target, takeover, placement: Some(placement), nonce: uuid::Uuid::new_v4(), proof: [0; 32] };
        activation.proof = secret.sign_route(&activation.forward(name, placement));
        activation
    }

    pub(crate) fn authentic(
        &self, secret: &crate::capability::CellSecret, name: &str, placement: ordered_logkeeper::ordered::Placement,
    ) -> bool {
        !self.nonce.is_nil() && secret.verify_route(&self.forward(name, placement), &self.proof)
    }

    fn forward(&self, name: &str, placement: ordered_logkeeper::ordered::Placement) -> Vec<u8> {
        serde_json::to_vec(&("rtdb.multi/ordered-activation/v1", name, placement,
            self.predecessor, self.target, self.takeover, self.nonce)).expect("ordered activation serializes")
    }

    pub(crate) fn reply_binding(
        &self, placement: ordered_logkeeper::ordered::Placement, epoch: u64, address: &str,
    ) -> Vec<u8> {
        serde_json::to_vec(&("rtdb.multi/ordered-ready/v1", placement, self.target, self.nonce,
            epoch, address)).expect("ordered readiness serializes")
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WriterHandoffAction { Prepare, Switch, Read, Abandon }

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct WriterHandoffCommand {
    pub(crate) plan: rtdb_directory::WriterHandoffPlan,
    pub(crate) action: WriterHandoffAction,
    nonce: uuid::Uuid,
    proof: [u8; 32],
}

impl WriterHandoffCommand {
    pub(crate) fn issue(
        secret: &crate::capability::CellSecret, name: &str,
        plan: rtdb_directory::WriterHandoffPlan, action: WriterHandoffAction,
    ) -> Self {
        let mut command = Self { plan, action, nonce: uuid::Uuid::new_v4(), proof: [0; 32] };
        command.proof = secret.sign_route(&command.binding(name, None));
        command
    }

    pub(crate) fn authentic(&self, secret: &crate::capability::CellSecret, name: &str) -> bool {
        !self.nonce.is_nil() && secret.verify_route(&self.binding(name, None), &self.proof)
    }

    pub(crate) fn binding(&self, name: &str, witness: Option<&[u8]>) -> Vec<u8> {
        serde_json::to_vec(&("rtdb.multi/writer-handoff/v1", name, &self.plan, self.action, self.nonce, witness))
            .expect("writer handoff binding serializes")
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct MoveTicket {
    pub deployment: String,
    pub request: uuid::Uuid,
}

/// The exact parked directory residence observed by the maintenance scheduler.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ParkedApplication {
    pub deployment: String,
    pub incarnation: u64,
    pub version: u64,
    pub application: uuid::Uuid,
}

impl ParkedApplication {
    pub(crate) fn eligible(record: &rtdb_directory::DeploymentRecord, now: i64) -> bool {
        record.holder.is_none() && record.active_move(now).is_none() && record.ensemble.is_empty()
            && record.writer_pool().is_some()
    }

    pub(crate) fn observe(record: &rtdb_directory::DeploymentRecord, now: i64, application: uuid::Uuid) -> Option<Self> {
        Self::eligible(record, now).then(|| Self {
            deployment: record.id.clone(), incarnation: record.incarnation, version: record.version, application,
        })
    }

    pub(crate) fn matches(&self, record: &rtdb_directory::DeploymentRecord, now: i64) -> bool {
        Self::eligible(record, now) && self.deployment == record.id
            && self.incarnation == record.incarnation && self.version == record.version
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", tag = "outcome")]
pub enum Response {
    /// This member holds the deployment under `epoch`; clients reach it at `address`.
    Held { epoch: u64, address: String },
    OrderedHeld { epoch: u64, address: String, proof: [u8; 32] },
    WriterHandoff { witness: Vec<u8>, proof: [u8; 32] },
    /// Another live member holds it; clients reach that one at `address`.
    Redirect { holder: String, address: String },
    /// This member serves the deployment's reads from a replica; clients reach it at `address`.
    Subscribed { address: String },
    OrderedRead { address: String, flight: Option<String>, proof: [u8; 32] },
    FlightEndpoint { address: String },
    HoldingLoads { holdings: Vec<crate::load::HoldingLoad> },
    ReadLoads { loads: Vec<crate::read_width::ReadLoad> },
    Done,
    Flushed { checkpoint: rtdb_directory::Checkpoint },
    ApplicationMaintained { manifest: Option<String> },
    SqlErasureStaged { checkpoint: ordered_logkeeper::ordered::Checkpoint },
    CheckpointSuffixPinned { pin: rtdb_directory::CheckpointSuffixPin },
    Published { position: i64 },
    /// Length of the binary fragment body following the reply.
    FragmentIpc { bytes: u64 },
    Refused { code: String, message: String },
}

pub(crate) fn ordered_read_binding(
    name: &str, placement: ordered_logkeeper::ordered::Placement,
    enrollment: ordered_logkeeper::ordered::Enrollment, epoch: u64, address: &str, flight: Option<&str>,
) -> Vec<u8> {
    serde_json::to_vec(&("rtdb.multi/ordered-reader/v1", name, placement, enrollment, epoch, address, flight))
        .expect("ordered reader coordinates encode")
}

/// The secret a cell's members sign their control requests with; a cell without one sends them unsigned, to nodes that take them unsigned.
#[derive(Clone, Default)]
pub struct ControlKey(pub Option<Arc<crate::capability::CellSecret>>);

impl std::fmt::Debug for ControlKey {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { formatter.write_str(if self.0.is_some() { "ControlKey(signed)" } else { "ControlKey(unsigned)" }) }
}

const CONTROL_SCOPE: &str = "~control";

/// The longest request a node reads.
const MAXIMUM_REQUEST_BYTES: u64 = 1 << 20;
/// The longest JSON response line a caller reads.
pub const MAXIMUM_RESPONSE_BYTES: u64 = 96 << 20;
/// Maximum Arrow IPC payload returned by a fragment reader.
pub(crate) const MAXIMUM_FRAGMENT_BYTES: u64 = (72 << 20) - 1024;

impl ControlKey {
    fn grant(&self) -> Option<String> { self.0.as_ref().map(|secret| secret.mint(CONTROL_SCOPE, "~cell-member", false, Duration::from_secs(30))) }
    fn admit(&self, grant: Option<&str>) -> Result<()> {
        let Some(secret) = &self.0 else { return Ok(()) };
        let grant = grant.ok_or_else(|| Anomaly::new(AnomalyCategory::Forbidden, "rtdb.multi/control-unsigned", "This cell's control requests must be signed with its secret"))?;
        use rtdb_pgwire::CapabilityVerifier;
        secret.verify(grant, CONTROL_SCOPE).map(|_| ())
    }
}

#[derive(Serialize, Deserialize)]
struct Envelope {
    /// Named apart from any field of a request, which share its JSON object.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    control_grant: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    fragment_literal_bytes: Option<usize>,
    #[serde(flatten)]
    request: Request,
}

#[derive(Serialize, Deserialize)]
struct Reply {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    startup_probe_overflows: Option<u64>,
    #[serde(flatten)]
    response: Response,
}

impl Response {
    pub fn refused(error: &Anomaly) -> Self { Self::Refused { code: error.code.to_string(), message: error.message.clone().unwrap_or_default() } }
}

#[async_trait]
pub trait Handler: Send + Sync + 'static {
    async fn handle(&self, request: Request) -> Response;

    async fn fragment_ipc(&self, _name: &str, _fragment: &rtdb_query::ScanFragment, _grant: &str)
        -> Option<Result<rtdb_query::FragmentBytes>> { None }
}

pub async fn serve(listener: TcpListener, handler: Arc<dyn Handler>, key: ControlKey, cancellation: CancellationToken) -> Result<()> {
    serve_on(listener, handler, key, cancellation, None).await
}

#[derive(Clone)]
struct PgwireEndpoint {
    address: SocketAddr,
    relay_slots: Option<Arc<Semaphore>>,
    status: watch::Receiver<rtdb_pgwire::ServerStatus>,
}

pub async fn serve_with_pgwire(listener: TcpListener, handler: Arc<dyn Handler>, key: ControlKey, cancellation: CancellationToken,
                               mut address: SocketAddr, relay_limit: Option<usize>, status: watch::Receiver<rtdb_pgwire::ServerStatus>) -> Result<()> {
    if address.ip().is_unspecified() {
        address.set_ip(if address.is_ipv4() { IpAddr::V4(Ipv4Addr::LOCALHOST) } else { IpAddr::V6(Ipv6Addr::LOCALHOST) });
    }
    let relay_slots = relay_limit.map(|limit| Arc::new(Semaphore::new(limit.min(Semaphore::MAX_PERMITS))));
    serve_on(listener, handler, key, cancellation, Some(PgwireEndpoint { address, relay_slots, status })).await
}

async fn write_message(stream: &mut TcpStream, value: &impl Serialize) -> std::io::Result<()> {
    let mut bytes = serde_json::to_vec(value).expect("a control message serializes");
    bytes.push(b'\n');
    stream.write_all(&bytes).await
}

async fn serve_on(listener: TcpListener, handler: Arc<dyn Handler>, key: ControlKey, cancellation: CancellationToken,
                  pgwire: Option<PgwireEndpoint>) -> Result<()> {
    loop {
        let (mut stream, _) = tokio::select! {
            _ = cancellation.cancelled() => return Ok(()),
            accepted = listener.accept() => accepted.map_err(io)?,
        };
        let (handler, key, pgwire) = (Arc::clone(&handler), key.clone(), pgwire.clone());
        let stop = cancellation.clone();
        tokio::spawn(async move {
            let request = stop.run_until_cancelled(read_request(&mut stream, &key)).await;
            let Some(request) = request else { return; };
            let mut startup_probe_overflows = None;
            let response = match request {
                Ok((request, _literals)) => match request {
                    Request::OpenPgwire => {
                        if let Some(PgwireEndpoint { address, relay_slots: Some(slots), .. }) = pgwire.filter(|_| key.0.is_some()) {
                            if let Ok(_slot) = slots.try_acquire_owned() {
                                if let Ok(Ok(mut destination)) = tokio::time::timeout(Duration::from_secs(1), TcpStream::connect(address)).await {
                                    let _ = stream.set_nodelay(true);
                                    let _ = destination.set_nodelay(true);
                                    if write_message(&mut stream, &Response::Done).await.is_ok() {
                                        stop.run_until_cancelled(tokio::io::copy_bidirectional(&mut stream, &mut destination)).await;
                                    }
                                    return;
                                }
                            }
                        }
                        Response::Refused { code: "rtdb.multi/pgwire-relay-unavailable".into(), message: "This control endpoint cannot open a Pgwire connection".into() }
                    }
                    request => {
                        if let Request::ScanFragment { name, fragment, grant } = &request
                            && let Some(result) = handler.fragment_ipc(name, fragment, grant).await
                        {
                            match result {
                                Ok(batches) => {
                                    let bytes = batches.as_slice();
                                    let response = Reply { startup_probe_overflows: None, response: Response::FragmentIpc { bytes: bytes.len() as u64 } };
                                    if write_message(&mut stream, &response).await.is_ok() {
                                        let _ = stop.run_until_cancelled(stream.write_all(bytes)).await;
                                    }
                                    return;
                                }
                                Err(error) => {
                                    let _ = write_message(&mut stream, &Reply { startup_probe_overflows: None, response: Response::refused(&error) }).await;
                                    return;
                                }
                            }
                        }
                        let reports_probe = matches!(request, Request::Ping | Request::Activate { .. } | Request::Subscribe { .. }
                            | Request::SubscribeFresh { .. } | Request::SubscribeOrderedFresh { .. } | Request::Snapshot { .. });
                        let response = handler.handle(request).await;
                        if reports_probe {
                            startup_probe_overflows = pgwire.as_ref().map(|endpoint| endpoint.status.borrow().startup_probe_overflows);
                        }
                        response
                    }
                },
                Err(error) => Response::refused(&error),
            };
            let _ = write_message(&mut stream, &Reply { startup_probe_overflows, response }).await;
        });
    }
}

type ReceivedRequest = (Request, Option<Arc<MemoryReservation>>);

async fn read_request(stream: &mut TcpStream, key: &ControlKey) -> Result<ReceivedRequest> {
    let malformed = |message| Anomaly::incorrect("rtdb.multi/control-request", message);
    let mut reader = BufReader::new(stream.take(MAXIMUM_REQUEST_BYTES));
    let mut line = String::new();
    reader.read_line(&mut line).await.map_err(io)?;
    if !line.ends_with('\n') { return Err(malformed("Invalid control request frame")); }
    let Envelope { control_grant, fragment_literal_bytes, mut request } = serde_json::from_str::<Envelope>(&line)
        .map_err(|error| Anomaly::incorrect("rtdb.multi/control-request", error.to_string()))?;
    key.admit(control_grant.as_deref())?;
    let reservation = match (&mut request, fragment_literal_bytes) {
        (Request::ScanFragment { fragment, .. }, Some(length)) => {
            if length as u64 > MAXIMUM_REQUEST_BYTES.saturating_sub(line.len() as u64) {
                return Err(malformed("Fragment arguments exceed their request frame"));
            }
            let memory = MemoryBudget::new(16 << 20);
            let bytes = read_arguments(&mut reader, length, &memory).await?;
            Some(fragment.bind_wire_literals(bytes.as_slice(), &memory)?)
        }
        (Request::ScanFragment { .. }, None) => return Err(malformed("A fragment request needs its literal body length")),
        (_, Some(_)) => return Err(malformed("Unexpected fragment arguments")),
        (_, None) => None,
    };
    Ok((request, reservation))
}

async fn read_arguments(reader: &mut (impl tokio::io::AsyncRead + Unpin), length: usize, memory: &Arc<MemoryBudget>)
    -> Result<FragmentBytes> {
    tokio::time::timeout(Duration::from_secs(5), FragmentBytes::read_from(reader, length, memory)).await
        .map_err(|_| Anomaly::incorrect("rtdb.multi/control-request", "Fragment argument frame timed out"))?
}

async fn exchange(address: &str, request: Request, timeout: Duration, key: &ControlKey) -> Result<(TcpStream, Reply)> {
    let transfer = async {
        let mut stream = TcpStream::connect(address).await.map_err(io)?;
        write_message(&mut stream, &Envelope { control_grant: key.grant(), fragment_literal_bytes: None, request }).await.map_err(io)?;
        let response = read_reply(&mut BufReader::new(&mut stream), address).await?;
        Ok((stream, response))
    };
    tokio::time::timeout(timeout, transfer).await
        .map_err(|_| Anomaly::new(AnomalyCategory::Unavailable, CONTROL_TIMEOUT, format!("No answer from {address}")))?
}

async fn read_reply(reader: &mut (impl tokio::io::AsyncBufRead + Unpin), address: &str) -> Result<Reply> {
    let mut line = String::new();
    reader.take(MAXIMUM_RESPONSE_BYTES).read_line(&mut line).await.map_err(io)?;
    if !line.ends_with('\n') { return Err(Anomaly::new(AnomalyCategory::Unavailable, "rtdb.multi/control-response-size", format!("{address} answered with more than the largest response a caller reads"))); }
    serde_json::from_str(&line).map_err(|error| Anomaly::fault("rtdb.multi/control-response", error.to_string()))
}

pub(crate) async fn start_fragment(
    address: &str, mut request: Request, deadline: tokio::time::Instant, key: &ControlKey, memory: &Arc<MemoryBudget>,
) -> Result<TcpStream> {
    let send = async {
        let Request::ScanFragment { fragment, .. } = &mut request else {
            return Err(Anomaly::incorrect("rtdb.multi/control-request", "Expected a fragment request"));
        };
        let (encoded, bytes) = fragment.for_wire(memory)?;
        *fragment = encoded;
        let payload = bytes.as_slice();
        let mut header = serde_json::to_vec(&Envelope { control_grant: key.grant(),
            fragment_literal_bytes: Some(payload.len()), request })
            .map_err(|error| Anomaly::fault("rtdb.multi/control-request", error.to_string()))?;
        header.push(b'\n');
        if header.len().saturating_add(payload.len()) as u64 > MAXIMUM_REQUEST_BYTES {
            return Err(Anomaly::incorrect("rtdb.multi/control-request", "Control request exceeds its frame limit"));
        }
        let mut stream = TcpStream::connect(address).await.map_err(io)?;
        stream.write_all(&header).await.map_err(io)?;
        if !payload.is_empty() { stream.write_all(payload).await.map_err(io)?; }
        Ok(stream)
    };
    tokio::time::timeout_at(deadline, send).await
        .map_err(|_| Anomaly::new(AnomalyCategory::Unavailable, CONTROL_TIMEOUT, format!("No answer from {address}")))?
}

pub(crate) async fn receive_fragment(stream: TcpStream, address: &str, deadline: tokio::time::Instant, memory: &Arc<MemoryBudget>) -> Result<FragmentBytes> {
    let receive = async {
        let mut reader = BufReader::new(stream);
        match read_reply(&mut reader, address).await?.response {
            Response::FragmentIpc { bytes } if bytes <= MAXIMUM_FRAGMENT_BYTES => {
                FragmentBytes::read_from(&mut reader, bytes as usize, memory).await
            }
            Response::FragmentIpc { .. } => Err(Anomaly::incorrect("rtdb.multi/fragment-response", "A fragment exceeds the response byte limit")),
            Response::Refused { code, message } => Err(Anomaly::new(AnomalyCategory::Unavailable, code, message)),
            other => Err(Anomaly::fault("rtdb.multi/fragment-response", format!("A reader answered a fragment with {other:?}"))),
        }
    };
    tokio::time::timeout_at(deadline, receive).await
        .map_err(|_| Anomaly::new(AnomalyCategory::Unavailable, CONTROL_TIMEOUT, format!("No answer from {address}")))?
}

pub async fn call(address: &str, request: &Request, timeout: Duration, key: &ControlKey) -> Result<Response> {
    exchange(address, request.clone(), timeout, key).await.map(|(_, reply)| reply.response)
}

pub(crate) async fn call_with_pgwire_probe(address: &str, request: Request, timeout: Duration, key: &ControlKey) -> Result<(Response, Option<u64>)> {
    exchange(address, request, timeout, key).await.map(|(_, reply)| (reply.response, reply.startup_probe_overflows))
}

pub(crate) async fn ping(address: &str, timeout: Duration, key: &ControlKey) -> Result<Option<u64>> {
    let (response, overflows) = call_with_pgwire_probe(address, Request::Ping, timeout, key).await?;
    if response == Response::Done { return Ok(overflows); }
    Err(Anomaly::new(AnomalyCategory::Unavailable, "rtdb.multi/probe-refused", "The node's control endpoint did not answer its liveness probe"))
}

pub(crate) async fn open_pgwire(address: &str, timeout: Duration, key: &ControlKey) -> Result<TcpStream> {
    if key.0.is_some() {
        let (stream, response) = exchange(address, Request::OpenPgwire, timeout, key).await?;
        if response.response == Response::Done {
            stream.set_nodelay(true).map_err(io)?;
            return Ok(stream);
        }
    }
    Err(Anomaly::new(AnomalyCategory::Unavailable, "rtdb.multi/pgwire-relay-unavailable", "No signed Pgwire relay is available"))
}

fn io(error: std::io::Error) -> Anomaly { Anomaly::new(AnomalyCategory::Unavailable, CONTROL_IO, error.to_string()) }

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn activation_retries_temporary_refusals_and_reports_a_terminal_failure() {
        let mut calls = 0;
        let result = retry_activation(Duration::from_secs(1), || {
            calls += 1;
            let error = match calls {
                1 => Anomaly::new(AnomalyCategory::Unavailable, NODE_UNDER_PRESSURE, "reclaiming memory"),
                2 => Anomaly::new(AnomalyCategory::Conflict, CLAIM_CONTENDED, "another directory update won"),
                3 => Anomaly::new(AnomalyCategory::Busy, ACTIVATION_RATE_LIMITED, "the activation window is full"),
                _ => Anomaly::incorrect("test/deployment-gone", "the deployment was deleted"),
            };
            std::future::ready(Err::<(), _>(error))
        }).await;
        assert_eq!(result.unwrap_err().code, "test/deployment-gone");
        assert_eq!(calls, 4);
    }

    #[tokio::test]
    async fn an_activation_started_within_the_retry_window_keeps_its_result() {
        let started = Arc::new(tokio::sync::Notify::new());
        let finish = Arc::new(tokio::sync::Notify::new());
        let task = {
            let (started, finish) = (started.clone(), finish.clone());
            tokio::spawn(async move {
                let mut calls = 0;
                retry_activation(Duration::from_millis(500), || {
                    calls += 1;
                    let (calls, started, finish) = (calls, started.clone(), finish.clone());
                    async move {
                        if calls == 1 { return Err(Anomaly::new(AnomalyCategory::Unavailable, NODE_UNDER_PRESSURE, "reclaiming memory")); }
                        started.notify_one();
                        finish.notified().await;
                        Ok(())
                    }
                }).await
            })
        };
        tokio::time::timeout(Duration::from_secs(5), started.notified()).await.unwrap();
        tokio::time::sleep(Duration::from_millis(550)).await;
        assert!(!task.is_finished());
        finish.notify_one();
        task.await.unwrap().unwrap();
    }

    struct Answers;
    #[async_trait]
    impl Handler for Answers { async fn handle(&self, _: Request) -> Response { Response::Done } }

    async fn call_fragment(address: &str, request: Request, timeout: Duration, key: &ControlKey, memory: &Arc<MemoryBudget>) -> Result<FragmentBytes> {
        let deadline = tokio::time::Instant::now() + timeout;
        let stream = start_fragment(address, request, deadline, key, memory).await?;
        receive_fragment(stream, address, deadline, memory).await
    }

    fn literal_fragment() -> Request {
        use rtdb_plan::{Expr, QualifiedTable, Scan, TableBinding, TemporalFilter};
        use rtdb_types::{Interval, TableRef, TemporalBounds, Timestamp, TransactionKey, TxId, Value};

        let fragment = rtdb_query::ScanFragment {
            scan: Scan {
                table: TableBinding { name: QualifiedTable { database: "db".into(), table: TableRef::new("public", "docs") },
                    oid: None, columns: Default::default() },
                columns: Vec::new(), valid_time: TemporalFilter::All, system_time: TemporalFilter::All,
                clamp_valid_time: false, iids: None, predicates: vec![
                    Expr::Literal(Value::Utf8("literal-on-arrow".into())),
                    Expr::Literal(Value::Time { value: i64::MAX, unit: rtdb_types::TimeUnit::Millisecond, bit_width: 32 }),
                ],
                top_k: None, ordered_top_k: None, matches: Vec::new(),
            },
            prefix: rtdb_query::TriePrefix::new(Vec::new()).unwrap(),
            basis: TransactionKey { tx_id: TxId(1), system_time: Timestamp(1) },
            residence: None,
            bounds: TemporalBounds { valid_time: Interval::ALL, system_time: Interval::from_micros(i64::MIN, 2).unwrap() },
            timezone: "UTC".into(),
        };
        Request::ScanFragment { name: "db".into(), fragment, grant: "grant".into() }
    }

    struct FragmentAnswers;

    #[async_trait]
    impl Handler for FragmentAnswers {
        async fn handle(&self, request: Request) -> Response {
            assert_eq!(request, Request::Ping);
            Response::Done
        }

        async fn fragment_ipc(&self, name: &str, fragment: &rtdb_query::ScanFragment, grant: &str)
            -> Option<Result<FragmentBytes>> {
            let Request::ScanFragment { fragment: expected, .. } = literal_fragment() else { unreachable!() };
            assert_eq!(fragment, &expected);
            assert_eq!((name, grant), ("db", "grant"));
            Some(FragmentBytes::from_vec(vec![0xff, b'\n', 1], &MemoryBudget::new(1024)))
        }
    }

    #[tokio::test]
    async fn fragments_carry_arrow_literals_and_return_a_charged_binary_reply() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap().to_string();
        let stop = CancellationToken::new();
        let server = tokio::spawn(serve(listener, Arc::new(FragmentAnswers), ControlKey::default(), stop.clone()));
        let memory = MemoryBudget::new(1 << 20);
        let answer = call_fragment(&address, literal_fragment(), Duration::from_secs(5), &ControlKey::default(), &memory).await.unwrap();
        assert_eq!(answer.as_slice(), &[0xff, b'\n', 1]);
        assert!(memory.used_bytes() >= answer.as_slice().len());
        drop(answer);
        assert_eq!(memory.used_bytes(), 0);
        stop.cancel();
        server.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn fragments_refuse_missing_length_and_inline_literals() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap().to_string();
        let stop = CancellationToken::new();
        let server = tokio::spawn(serve(listener, Arc::new(FragmentAnswers), ControlKey::default(), stop.clone()));
        let refused = call(&address, &literal_fragment(), Duration::from_secs(5), &ControlKey::default()).await.unwrap();
        assert!(matches!(refused, Response::Refused { code, .. } if code == "rtdb.multi/control-request"));

        let mut socket = TcpStream::connect(&address).await.unwrap();
        write_message(&mut socket, &Envelope { control_grant: None, fragment_literal_bytes: Some(0), request: literal_fragment() }).await.unwrap();
        let refused = read_reply(&mut BufReader::new(socket), &address).await.unwrap();
        assert!(matches!(refused.response, Response::Refused { code, .. } if code == "rtdb.query/fragment-argument"));
        stop.cancel();
        server.await.unwrap().unwrap();
    }

    async fn read_fragment_frame(stream: &mut TcpStream) {
        let mut reader = BufReader::new(stream);
        let mut header = String::new();
        reader.read_line(&mut header).await.unwrap();
        let envelope: Envelope = serde_json::from_str(&header).unwrap();
        assert!(matches!(envelope.request, Request::ScanFragment { .. }));
        let length = envelope.fragment_literal_bytes.unwrap();
        assert!(length > 0);
        read_arguments(&mut reader, length, &MemoryBudget::new(1 << 20)).await.unwrap();
    }

    #[tokio::test]
    async fn fragments_refuse_the_old_json_reply() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap().to_string();
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            read_fragment_frame(&mut stream).await;
            stream.write_all(b"{\"outcome\":\"fragment\",\"batches\":\"/woB\"}\n").await.unwrap();
        });
        let memory = MemoryBudget::new(1 << 20);
        let error = call_fragment(&address, literal_fragment(), Duration::from_secs(5), &ControlKey::default(), &memory).await.unwrap_err();
        assert_eq!(error.code, "rtdb.multi/control-response");
        server.await.unwrap();
    }

    #[tokio::test]
    async fn fragment_length_is_admitted_before_reading_its_body() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap().to_string();
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            read_fragment_frame(&mut stream).await;
            write_message(&mut stream, &Reply { startup_probe_overflows: None,
                response: Response::FragmentIpc { bytes: MAXIMUM_FRAGMENT_BYTES } }).await.unwrap();
        });
        let memory = MemoryBudget::new(1024);
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        let stream = start_fragment(&address, literal_fragment(), deadline, &ControlKey::default(), &MemoryBudget::new(1 << 20)).await.unwrap();
        let error = receive_fragment(stream, &address, deadline, &memory).await.unwrap_err();
        assert_eq!(error.code, "rtdb/memory-budget-exceeded");
        assert_eq!(memory.used_bytes(), 0);
        server.await.unwrap();
    }

    #[tokio::test]
    async fn a_node_reads_no_more_of_a_request_than_the_largest_it_takes() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        tokio::spawn(serve(listener, Arc::new(Answers), ControlKey::default(), CancellationToken::new()));
        let mut stream = TcpStream::connect(address).await.unwrap();
        let _ = stream.write_all(&vec![b'x'; 2 << 20]).await;
        let mut answer = String::new();
        BufReader::new(stream).read_line(&mut answer).await.unwrap();
        assert!(matches!(serde_json::from_str::<Response>(&answer).unwrap(), Response::Refused { .. }), "an oversized request is refused, not read whole: {answer}");
        assert!(matches!(call(&address.to_string(), &Request::Ping, Duration::from_secs(5), &ControlKey::default()).await.unwrap(), Response::Done));
    }
}
