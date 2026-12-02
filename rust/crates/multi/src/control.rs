//! The control protocol between the cell and a node's agent uses newline-delimited JSON and can hand off to Pgwire.
//! In a cell with a secret, every request carries a grant signed with it, and a node refuses one that does not.

use std::future::Future;
pub use crate::funded_routes::{FundedWriterEndpoint, LocateFundedWriter};
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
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
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum Request {
    /// Become the deployment's holder, or name who is.
    Activate { name: String },
    ActivateForMove { name: String, ticket: MoveTicket },
    ReserveForMove { name: String, ticket: MoveTicket },
    CancelMoveReservation { name: String, ticket: MoveTicket },
    /// Release the signed writer and its directory placement.
    Park { name: String },
    ParkForMove { name: String, epoch: u64, ticket: MoveTicket },
    ParkForHoldingHandoff { name: String, holding: crate::holder_handoff_evidence::HoldingMove },
    ReleaseRegionalSource { source: RegionalSource },
    ReleasePreparedSource { work: rtdb_server::multi::activation::HostedSourceDrainWork, residence: uuid::Uuid },
    PrepareRegionalWriter { request: RegionalWriterRequest },
    WarmRecovery { name: String, order: rtdb_server::multi::activation::HostedRecoveryOrder, offer: rtdb_db::PreparedCheckpointOffer },
    QuiesceOwnedWriter { request: crate::writer_quiescence::OwnedWriterClose, challenge: uuid::Uuid },
    SettleOwnedHolding { name: String, proof: crate::writer_retirement::completion::HoldingCompletionProof },
    ConfirmRepairedHolding { name: String, epoch: u64, proof: crate::writer_retirement::completion::HoldingRepairProof, challenge: uuid::Uuid },
    ConfirmHoldingHandoff { name: String, holding: crate::holder_handoff_evidence::HoldingMove, challenge: uuid::Uuid },
    /// Answers Done while the agent is serving: the controller's liveness probe.
    Ping,
    OpenPgwire,
    FlightEndpoint,
    HoldingLoads { measure_query_cpu: bool },
    CapacityDemand { name: String, epoch: u64 },
    WarmReplicaStatus { name: String },
    LocateWarmReplica { name: String },
    ApplicationFundingCandidate { name: String, installation: uuid::Uuid, directory_epoch: u64 },
    OrderApplicationFunding { name: String, placement: rtdb_server::multi::activation::FundedPlacement, administrator: [u8; 32] },
    ApplicationFundingReady { name: String, installation: uuid::Uuid, directory_epoch: u64 },
    LocateFundedWriter(LocateFundedWriter),
    PlacementPressure { measure: crate::load::MeasurePressure },
    PlacementCandidates { generation: uuid::Uuid, dimension: crate::load::LoadDimension, limit: u16 },
    /// A client is using the deployment through a gateway.
    Touch { name: String },
    MaintainApplication { name: String, parked: Option<ParkedApplication> },
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MoveTicket {
    pub deployment: String,
    pub request: uuid::Uuid,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RegionalSource {
    pub name: String,
    pub installation: uuid::Uuid,
    pub residence: uuid::Uuid,
    pub park: rtdb_server::multi::activation::HostedParkOrder,
    pub challenge: uuid::Uuid,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RegionalWriterRequest {
    pub name: String,
    pub wake: rtdb_server::multi::activation::HostedWakeOrder,
    pub challenge: uuid::Uuid,
}

impl RegionalWriterRequest {
    pub(crate) fn confirmation(&self, directory_epoch: u64, writer_epoch: u64) -> Vec<u8> {
        let mut bytes = b"rtdb.multi/regional-writer-ready/v1\0".to_vec();
        bytes.extend(serde_json::to_vec(&(self, directory_epoch, writer_epoch)).expect("serializable writer readiness"));
        bytes
    }
}

impl RegionalSource {
    pub(crate) fn matches(&self, record: &rtdb_directory::DeploymentRecord) -> bool {
        record.lifecycle == rtdb_directory::Lifecycle::Vacant && record.name == self.name
            && record.id == self.installation.to_string()
            && record.regional_placement.map_or(0, |placement| placement.epoch.get()) == self.park.serving_epoch
            && record.observes_application_checkpoint_recovery(self.park.binding.revision)
            && record.serving_residences.as_ref().is_some_and(|residences| {
                residences.iter().any(|residence| residence.instance == self.residence)
            })
    }

    pub(crate) fn confirmation(&self) -> Vec<u8> {
        let mut message = b"rtdb.multi/regional-source-release/v1\0".to_vec();
        message.extend(serde_json::to_vec(self).expect("serializable regional source"));
        message
    }
}

/// The exact parked directory residence observed by the maintenance scheduler.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ParkedApplication {
    pub deployment: String,
    pub incarnation: u64,
    pub version: u64,
    pub application: uuid::Uuid,
}

impl ParkedApplication {
    pub(crate) fn eligible(record: &rtdb_directory::DeploymentRecord, now: i64) -> bool {
        record.application_checkpoint_due(now).is_some_and(|(_, due)| due <= now)
    }

    pub(crate) fn observe(record: &rtdb_directory::DeploymentRecord, now: i64, application: uuid::Uuid) -> Option<Self> {
        Self::eligible(record, now).then(|| Self {
            deployment: record.id.clone(), incarnation: record.slot_generation, version: record.version, application,
        })
    }

    pub(crate) fn matches(&self, record: &rtdb_directory::DeploymentRecord, now: i64) -> bool {
        Self::eligible(record, now) && self.deployment == record.id
            && self.incarnation == record.slot_generation && self.version == record.version
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum Response {
    /// This member holds the deployment under `epoch`; clients reach it at `address`.
    Held { epoch: u64, address: String },
    /// Another live member holds it; clients reach that one at `address`.
    Redirect { holder: String, address: String },
    FlightEndpoint { address: String },
    HoldingLoads { holdings: Vec<crate::load::HoldingLoad> },
    CapacityDemand { usage: rtdb_directory::PlacementResources },
    WarmReplicaStatus { replica: Option<WarmReplicaStatus> },
    LocatedWarmReplica { member: rtdb_directory::MemberId, replica: Option<WarmReplicaStatus> },
    ApplicationFundingCandidate { candidate: rtdb_server::multi::activation::FundedCandidate },
    FundedWriterEndpoint { endpoint: FundedWriterEndpoint, proof: [u8; 32] },
    PlacementPressure { sample: Option<crate::load::PlacementPressure> },
    PlacementCandidates { holdings: Vec<crate::load::HoldingLoad> },
    Done,
    HoldingReleased { release: rtdb_db::ReleasedHolding },
    RegionalSourceReleased { proof: [u8; 32] },
    RegionalWriterReady { directory_epoch: u64, writer_epoch: u64, proof: [u8; 32] },
    HoldingConfirmed { release: rtdb_db::ReleasedHolding, proof: [u8; 32] },
    HoldingRepinned { pin: rtdb_directory::WriterHandoffPin, proof: [u8; 32] },
    OwnedWriterQuiesced { census: crate::writer_quiescence::QuiescedWriter, proof: [u8; 32] },
    ApplicationMaintained { manifest: Option<String> },
    Refused { code: String, message: String },
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WarmReplicaStatus {
    pub instance: uuid::Uuid,
    pub through: u64,
    #[serde(default)]
    pub flight_endpoint: Option<String>,
}

/// The secret a cell's members use to sign and verify their control requests.
#[derive(Clone)]
pub struct ControlKey(pub Arc<crate::capability::CellSecret>);

impl std::fmt::Debug for ControlKey {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { formatter.write_str("ControlKey") }
}

const CONTROL_SCOPE: &str = "~control";

/// The longest request a node reads.
const MAXIMUM_REQUEST_BYTES: u64 = 1 << 20;
/// The longest JSON response line a caller reads.
pub const MAXIMUM_RESPONSE_BYTES: u64 = 96 << 20;

impl ControlKey {
    fn grant(&self) -> String {
        self.0.mint(CONTROL_SCOPE, "~cell-member", false, Duration::from_secs(30))
    }

    fn admit(&self, grant: &str) -> Result<()> {
        use rtdb_pgwire::CapabilityVerifier;
        self.0.verify(grant, CONTROL_SCOPE).map(|_| ())
    }
}

#[derive(Clone, Copy, Serialize, Deserialize)]
enum Protocol {
    #[serde(rename = "rtdb-multi-control-v2")]
    V2,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Envelope {
    protocol: Protocol,
    control_grant: String,
    request: Request,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Reply {
    protocol: Protocol,
    #[serde(skip_serializing_if = "Option::is_none")]
    startup_probe_overflows: Option<u64>,
    response: Response,
}

impl Response {
    pub fn refused(error: &Anomaly) -> Self { Self::Refused { code: error.code.to_string(), message: error.message.clone().unwrap_or_default() } }
}

#[async_trait]
pub trait Handler: Send + Sync + 'static {
    async fn handle(&self, request: Request) -> Response;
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
                Ok(request) => match request {
                    Request::OpenPgwire => {
                        if let Some(PgwireEndpoint { address, relay_slots: Some(slots), .. }) = pgwire {
                            if let Ok(_slot) = slots.try_acquire_owned() {
                                if let Ok(Ok(mut destination)) = tokio::time::timeout(Duration::from_secs(1), TcpStream::connect(address)).await {
                                    let _ = stream.set_nodelay(true);
                                    let _ = destination.set_nodelay(true);
                                    if write_message(&mut stream, &Reply { protocol: Protocol::V2, startup_probe_overflows: None, response: Response::Done }).await.is_ok() {
                                        stop.run_until_cancelled(tokio::io::copy_bidirectional(&mut stream, &mut destination)).await;
                                    }
                                    return;
                                }
                            }
                        }
                        Response::Refused { code: "rtdb.multi/pgwire-relay-unavailable".into(), message: "This control endpoint cannot open a Pgwire connection".into() }
                    }
                    request => {
                        let reports_probe = matches!(request, Request::Ping | Request::Activate { .. });
                        let response = handler.handle(request).await;
                        if reports_probe {
                            startup_probe_overflows = pgwire.as_ref().map(|endpoint| endpoint.status.borrow().startup_probe_overflows);
                        }
                        response
                    }
                },
                Err(error) => Response::refused(&error),
            };
            let _ = write_message(&mut stream, &Reply { protocol: Protocol::V2, startup_probe_overflows, response }).await;
        });
    }
}

async fn read_request(stream: &mut TcpStream, key: &ControlKey) -> Result<Request> {
    let mut reader = BufReader::new(stream.take(MAXIMUM_REQUEST_BYTES));
    let mut line = String::new();
    reader.read_line(&mut line).await.map_err(io)?;
    if !line.ends_with('\n') {
        return Err(Anomaly::incorrect("rtdb.multi/control-request", "Invalid control request frame"));
    }
    let Envelope { protocol: Protocol::V2, control_grant, request } = serde_json::from_str::<Envelope>(&line)
        .map_err(|error| Anomaly::incorrect("rtdb.multi/control-request", error.to_string()))?;
    key.admit(&control_grant)?;
    Ok(request)
}

async fn exchange(address: &str, request: Request, timeout: Duration, key: &ControlKey) -> Result<(TcpStream, Reply)> {
    let transfer = async {
        let mut stream = TcpStream::connect(address).await.map_err(io)?;
        write_message(&mut stream, &Envelope { protocol: Protocol::V2, control_grant: key.grant(), request }).await.map_err(io)?;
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
    let (stream, response) = exchange(address, Request::OpenPgwire, timeout, key).await?;
    if response.response == Response::Done {
        stream.set_nodelay(true).map_err(io)?;
        return Ok(stream);
    }
    Err(Anomaly::new(AnomalyCategory::Unavailable, "rtdb.multi/pgwire-relay-unavailable", "No signed Pgwire relay is available"))
}

fn io(error: std::io::Error) -> Anomaly { Anomaly::new(AnomalyCategory::Unavailable, CONTROL_IO, error.to_string()) }

#[cfg(test)]
mod tests {
    #[test]
    fn regional_source_release_is_exact_to_the_registered_process_and_challenge() {
        use rtdb_directory::{DeploymentRecord, Lifecycle, ServingResidence};
        use rtdb_server::multi::activation::{Binding, HostedParkOrder};
        use uuid::Uuid;
        let installation = Uuid::new_v4();
        let source = super::RegionalSource {
            name: "source".into(), installation, residence: Uuid::new_v4(), challenge: Uuid::new_v4(),
            park: HostedParkOrder {
                operation_id: Uuid::new_v4(), binding: Binding { incarnation: Uuid::new_v4(), revision: 1 },
                cell: Uuid::new_v4(), serving_epoch: 0,
            },
        };
        let mut record = DeploymentRecord::new(&source.name, "owner", 0);
        record.id = installation.to_string();
        record.serving_residences = Some(vec![ServingResidence {
            instance: source.residence, control_address: "127.0.0.1:8080".into(),
        }]);
        assert!(!source.matches(&record));
        record.lifecycle = Lifecycle::Vacant;
        assert!(source.matches(&record));
        record.serving_residences.as_mut().unwrap().clear();
        assert!(!source.matches(&record));

        let key = crate::capability::CellSecret::generate().unwrap();
        let receipt = key.sign_route(&source.confirmation());
        assert!(key.verify_route(&source.confirmation(), &receipt));
        let retry = super::RegionalSource { challenge: Uuid::new_v4(), ..source.clone() };
        assert!(!key.verify_route(&retry.confirmation(), &receipt));
        let stale_park = HostedParkOrder { operation_id: Uuid::new_v4(), ..source.park };
        let stale = super::RegionalSource { park: stale_park, ..source };
        assert!(!key.verify_route(&stale.confirmation(), &receipt));
    }

    use super::*;

    #[test]
    fn control_accepts_activation_and_rejects_retired_commands() {
        let request = serde_json::from_str::<Envelope>(r#"{"protocol":"rtdb-multi-control-v2","control_grant":"fixture","request":{"activate":{"name":"shop"}}}"#);
        assert!(matches!(request, Ok(Envelope { request: Request::Activate { name }, .. }) if name == "shop"));

        for op in ["activate_ordered", "flush", "fence_classic_migration", "scan_scoped_fragment", "writer_handoff"] {
            let request = serde_json::json!({ (op): { "name": "shop" } });
            let error = serde_json::from_value::<Request>(request).unwrap_err();
            assert!(error.to_string().contains("unknown variant"));
        }
    }

    #[test]
    fn control_rejects_fields_outside_the_envelope_and_operation() {
        for request in [
            r#"{"protocol":"rtdb-multi-control-v2","control_grant":"fixture","request":"ping","extra":false}"#,
            r#"{"protocol":"rtdb-multi-control-v2","control_grant":"fixture","request":{"ping":{"extra":false}}}"#,
            r#"{"protocol":"rtdb-multi-control-v2","control_grant":"fixture","request":{"activate":{"name":"shop","extra":false}}}"#,
            r#"{"protocol":"rtdb-multi-control-v2","control_grant":"fixture","request":{"holding_loads":{}}}"#,
            r#"{"protocol":"rtdb-multi-control-v2","request":"ping"}"#,
            r#"{"protocol":"rtdb-multi-control-v2","control_grant":null,"request":"ping"}"#,
            r#"{"protocol":"rtdb-multi-control-v1","control_grant":"fixture","request":"ping"}"#,
            r#"{"request":"ping"}"#,
            r#"{"op":"activate","name":"shop"}"#,
        ] {
            assert!(serde_json::from_str::<Envelope>(request).is_err(), "{request}");
        }
        for response in [
            r#"{"protocol":"rtdb-multi-control-v2","response":"done","extra":false}"#,
            r#"{"protocol":"rtdb-multi-control-v2","response":{"done":{"extra":false}}}"#,
            r#"{"protocol":"rtdb-multi-control-v2","response":{"held":{"epoch":1,"address":"127.0.0.1:42","extra":false}}}"#,
            r#"{"protocol":"rtdb-multi-control-v1","response":"done"}"#,
            r#"{"response":"done"}"#,
            r#"{"outcome":"done"}"#,
        ] {
            assert!(serde_json::from_str::<Reply>(response).is_err(), "{response}");
        }
    }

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

    #[test]
    fn control_grants_require_the_cells_key() {
        let key = ControlKey(crate::capability::CellSecret::generate().unwrap().into());
        let other = ControlKey(crate::capability::CellSecret::generate().unwrap().into());
        assert!(key.admit(&key.grant()).is_ok());
        assert!(key.admit(&other.grant()).is_err());
    }

    struct Answers;
    #[async_trait]
    impl Handler for Answers { async fn handle(&self, _: Request) -> Response { Response::Done } }

    #[tokio::test]
    async fn a_node_reads_no_more_of_a_request_than_the_largest_it_takes() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let key = ControlKey(crate::capability::CellSecret::generate().unwrap().into());
        tokio::spawn(serve(listener, Arc::new(Answers), key.clone(), CancellationToken::new()));
        let mut stream = TcpStream::connect(address).await.unwrap();
        let _ = stream.write_all(&vec![b'x'; 2 << 20]).await;
        let mut answer = String::new();
        BufReader::new(stream).read_line(&mut answer).await.unwrap();
        assert!(matches!(serde_json::from_str::<Reply>(&answer).unwrap().response, Response::Refused { .. }), "an oversized request is refused, not read whole: {answer}");
        assert!(matches!(call(&address.to_string(), &Request::Ping, Duration::from_secs(5), &key).await.unwrap(), Response::Done));
    }
}
