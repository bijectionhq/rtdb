use std::{
    collections::BTreeSet,
    net::{IpAddr, SocketAddr},
    sync::{Arc, RwLock},
    time::Duration,
};

use rtdb_columnar::{MemoryBudget, MemoryReservation};
use rtdb_crypt::tokens::{MAX_PEER_MESSAGE_BYTES, TokenAuthority};
use rtdb_node::{
    Clock, MultiWriteAdmission, MultiWriteRoute, Node, SystemClock,
    serving::{ServingDriver, ServingScope},
};
use rtdb_tx::transact::{CanonicalRequest, Receipt, Transact, workload};
use rtdb_types::{
    Anomaly, AnomalyCategory, Result, Timestamp,
    rtdb_v1::{Basis, LabelScope, ManagedCheckpointReservation, ManagedCheckpointTarget, NativeCheckpointCustody, PinnedCheckpointIdentity},
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpSocket, TcpStream},
    sync::Semaphore,
    task::JoinSet,
};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use super::{CLOCK_DRIFT_MICROS, MultiRuntime, managed_transfer::reservation_conflict};

pub(super) const PORT: u16 = 3001;
const MAX_FRAME_BYTES: usize = MAX_PEER_MESSAGE_BYTES + 128;
const IN_FLIGHT: usize = 128;
const ADMISSION_MICROS: i64 = 5_000_000;
const TIMEOUT: Duration = Duration::from_secs(5);

pub(super) struct Peer {
    address: IpAddr,
    live: RwLock<BTreeSet<IpAddr>>,
    tokens: TokenAuthority,
    memory: Arc<MemoryBudget>,
    outgoing: Semaphore,
    workload_profile: Option<WorkloadProfile>,
}

#[derive(PartialEq, Eq)]
pub(super) struct WorkloadProfile {
    pub(super) point: workload::Point,
    pub(super) identity: [u8; 32],
}

impl WorkloadProfile {
    pub(super) fn new(point: workload::Point, issuer: &str, audience: &str, client_prefix: &str) -> Self {
        let mut hash = Sha256::new();
        hash.update(b"rtdb/multi/workload-peer-profile\0");
        for value in [issuer, audience, client_prefix] {
            hash.update((value.len() as u64).to_be_bytes());
            hash.update(value.as_bytes());
        }
        Self { point, identity: hash.finalize().into() }
    }
}

struct DatabaseRoute {
    peer: Arc<Peer>,
    database: String,
}

#[derive(Serialize, Deserialize)]
struct Request {
    nonce: Uuid,
    from: IpAddr,
    to: IpAddr,
    expires: Timestamp,
    database: String,
    incarnation: [u8; 16],
    admission: Admission,
    request: Option<CanonicalRequest>,
}

#[derive(Serialize, Deserialize)]
enum Admission {
    Ordinary(Option<Scope>),
    CustodyResponse,
    Workload { profile: [u8; 32], request: Box<workload::Request> },
    Catalog,
    Export {
        pin: Uuid,
        basis: Basis,
        until: Option<Timestamp>,
    },
    Restore {
        request: [u8; 32],
    },
    ManagedPin {
        destination: String,
        target: ManagedCheckpointTarget,
        pin: Uuid,
        basis: Basis,
    },
    ManagedInstall { reservation: ManagedCheckpointReservation },
    ManagedRelease { destination: String, reservation: ManagedCheckpointReservation },
    NativeCopy { destination: String, reservation: ManagedCheckpointReservation },
    Retire,
}

#[derive(Serialize, Deserialize)]
struct Scope {
    labels: LabelScope,
    namespace: [u8; 32],
}

#[derive(Serialize, Deserialize)]
struct Reply {
    nonce: Uuid,
    result: Result<Answer>,
    unavailable: bool,
}

#[derive(Debug)]
enum PeerError {
    Unavailable(Anomaly),
    Other(Anomaly),
}

impl PeerError {
    fn unavailable() -> Self {
        Self::Unavailable(unavailable())
    }

    fn into_anomaly(self) -> Anomaly {
        match self {
            Self::Unavailable(error) | Self::Other(error) => error,
        }
    }
}

impl From<PeerError> for Anomaly {
    fn from(error: PeerError) -> Self {
        error.into_anomaly()
    }
}

#[derive(Serialize, Deserialize)]
enum Answer {
    Receipt(Receipt),
    Workload(Box<workload::Reply>),
    Ticket(Vec<u8>),
    Installed(Basis),
    ManagedPinned(PinnedCheckpointIdentity),
    ManagedReleased,
    NativeCopyClaimed(NativeCheckpointCustody),
    Retired {
        terminal: u64,
        generation: u64,
        lease_until: i64,
    },
}

impl Peer {
    pub(super) fn workload_profile(&self) -> Option<&WorkloadProfile> {
        self.workload_profile.as_ref()
    }

    pub(super) fn new(
        address: IpAddr,
        tokens: TokenAuthority,
        memory: Arc<MemoryBudget>,
        workload_profile: Option<WorkloadProfile>,
    ) -> Arc<Self> {
        Arc::new(Self {
            address,
            live: RwLock::new(BTreeSet::new()),
            tokens,
            memory,
            outgoing: Semaphore::new(IN_FLIGHT),
            workload_profile,
        })
    }

    pub(super) fn observe(&self, live: &BTreeSet<IpAddr>) {
        self.live
            .write()
            .expect("Multi peer discovery")
            .clone_from(live);
    }

    pub(super) fn database(self: &Arc<Self>, name: &str) -> Arc<dyn MultiWriteRoute> {
        Arc::new(DatabaseRoute {
            peer: Arc::clone(self),
            database: name.to_owned(),
        })
    }

    pub(super) async fn serve(
        self: &Arc<Self>,
        runtime: &MultiRuntime,
        node: &Node,
        stop: &CancellationToken,
    ) -> Result<()> {
        let listener = TcpListener::bind(SocketAddr::new(self.address, PORT))
            .await
            .map_err(network)?;
        let mut calls = JoinSet::new();
        stop.run_until_cancelled(async {
            loop {
                tokio::select! {
                    received = listener.accept(), if calls.len() < IN_FLIGHT => {
                        let (stream, remote) = received.map_err(network)?;
                        if !self.live.read().expect("Multi peer discovery").contains(&remote.ip()) {
                            continue;
                        }
                        let runtime = runtime.clone();
                        let peer = Arc::clone(self);
                        let node = node.clone();
                        calls.spawn(async move {
                            let _ = tokio::time::timeout(TIMEOUT, peer.receive(&runtime, &node, stream, remote.ip())).await;
                        });
                    }
                    _ = calls.join_next(), if !calls.is_empty() => (),
                }
            }
        }).await.unwrap_or(Ok(()))
    }

    async fn receive(
        &self,
        runtime: &MultiRuntime,
        node: &Node,
        mut stream: TcpStream,
        from: IpAddr,
    ) -> Result<()> {
        let (token, reservation) = read_frame(&mut stream, &self.memory).await?;
        let bytes = self.tokens.open_peer_request(&token).await?;
        let request: Request = serde_json::from_slice(&bytes).map_err(encoding)?;
        let latest = SystemClock.now().0.saturating_add(CLOCK_DRIFT_MICROS);
        if request.from != from
            || request.to != self.address
            || request.nonce.is_nil()
            || request.expires.0 <= latest
            || request.expires.0 > latest.saturating_add(ADMISSION_MICROS)
        {
            return Err(Anomaly::new(
                AnomalyCategory::Forbidden,
                "rtdb/peer-admission",
                "Peer write admission has expired or names a different route",
            ));
        }
        let nonce = request.nonce;
        let (result, unavailable) = match self.apply(runtime, node, request, reservation).await {
            Ok(answer) => (Ok(answer), false),
            Err(PeerError::Unavailable(error)) => (Err(error), true),
            Err(PeerError::Other(error)) => (Err(error), false),
        };
        let reply = serde_json::to_vec(&Reply { nonce, result, unavailable }).map_err(encoding)?;
        let token = self.tokens.seal_peer_reply(&reply).await?;
        write_frame(&mut stream, &token).await.map_err(Anomaly::from)
    }

    async fn apply(
        &self,
        runtime: &MultiRuntime,
        node: &Node,
        frame: Request,
        reservation: Arc<MemoryReservation>,
    ) -> std::result::Result<Answer, PeerError> {
        if matches!(
            &frame.admission,
            Admission::Export { .. }
                | Admission::Restore { .. }
                | Admission::ManagedPin { .. }
                | Admission::ManagedInstall { .. }
                | Admission::ManagedRelease { .. }
                | Admission::NativeCopy { .. }
                | Admission::Retire
        ) {
            runtime.require_local_lifecycle().map_err(PeerError::Other)?;
        }
        let target = self.selected(Uuid::from_bytes(frame.incarnation));
        if target != Some(self.address) && !matches!(&frame.admission, Admission::Workload { .. }) {
            return Err(PeerError::unavailable());
        }
        let incarnation = Uuid::from_bytes(frame.incarnation);
        let name = &frame.database;
        let admitted = match frame.admission {
            Admission::Workload { profile, mut request } => {
                if frame.request.is_some() || !node.catalog().is_managed()
                    || !self.workload_profile.as_ref().is_some_and(|installed| {
                        installed.identity == profile && installed.point == request.point
                    })
                {
                    return Err(PeerError::Other(workload::denied()));
                }
                let attached = node.catalog().database(name).map_err(PeerError::Other)?;
                let serving = attached.serving_driver().ok_or_else(PeerError::unavailable)?;
                if serving.incarnation() != frame.incarnation { return Err(PeerError::unavailable()); }
                let writer = runtime.ready_driver(name, incarnation).await.map_err(PeerError::Other)?;
                if !std::ptr::addr_eq(serving, writer.as_ref() as &dyn ServingDriver) {
                    return Err(PeerError::unavailable());
                }
                if let workload::Operation::Submit { transaction: Some(transaction), .. } = &mut request.operation {
                    transaction.request_memory = Some(reservation);
                }
                let reply = writer.managed_workload_local(*request).await.map_err(PeerError::Other)?;
                if !node.catalog().database(name).is_ok_and(|current| Arc::ptr_eq(&current, &attached)) {
                    return Err(PeerError::unavailable());
                }
                return Ok(Answer::Workload(Box::new(reply)));
            }
            Admission::Catalog if name.is_empty() => {
                let request = transaction(frame.request, reservation)?;
                return Ok(Answer::Receipt(
                    runtime
                        .catalog
                        .apply_peer_write(frame.incarnation, &request)
                        .await
                        .map_err(PeerError::Other)?,
                ));
            }
            Admission::Export { pin, basis, until } if frame.request.is_none() => {
                let writer = runtime.ready_driver(name, incarnation).await.map_err(PeerError::Other)?;
                let ticket = writer
                    .export_checkpoint(pin, basis, until, &CancellationToken::new())
                    .await
                    .map_err(PeerError::Other)?;
                return Ok(Answer::Ticket(ticket));
            }
            Admission::Restore { request } if frame.request.is_none() => {
                let basis = runtime
                    .install_peer_transfer(name, incarnation, request)
                    .await
                    .map_err(PeerError::Other)?;
                return Ok(Answer::Installed(basis));
            }
            Admission::ManagedPin { destination, target, pin, basis } => {
                if frame.request.is_some() || basis.incarnation() != frame.incarnation {
                    return Err(PeerError::Other(reservation_conflict()));
                }
                let identity = runtime
                    .pin_peer_managed_transfer(name, incarnation, &destination, target, pin, basis)
                    .await
                    .map_err(PeerError::Other)?;
                return Ok(Answer::ManagedPinned(identity));
            }
            Admission::ManagedInstall { reservation } => {
                if frame.request.is_some() || reservation.target.incarnation != frame.incarnation {
                    return Err(PeerError::Other(reservation_conflict()));
                }
                let basis = runtime.install_peer_managed_transfer(name, reservation).await.map_err(PeerError::Other)?;
                return Ok(Answer::Installed(basis));
            }
            Admission::ManagedRelease { destination, reservation } => {
                if frame.request.is_some() || reservation.source.basis.incarnation() != frame.incarnation {
                    return Err(PeerError::Other(reservation_conflict()));
                }
                runtime.release_peer_managed_transfer(name, &destination, reservation).await.map_err(PeerError::Other)?;
                return Ok(Answer::ManagedReleased);
            }
            Admission::NativeCopy { destination, reservation } => {
                if frame.request.is_some() || reservation.source.basis.incarnation() != frame.incarnation {
                    return Err(PeerError::Other(reservation_conflict()));
                }
                let custody = runtime.claim_peer_native_copy(name, &destination, reservation).await.map_err(PeerError::Other)?;
                return Ok(Answer::NativeCopyClaimed(custody));
            }
            Admission::Retire if frame.request.is_none() => {
                let writer = runtime.ready_driver(name, incarnation).await.map_err(PeerError::Other)?;
                let event = writer.retire_deployment().await.map_err(PeerError::Other)?;
                return Ok(Answer::Retired {
                    terminal: event.terminal.0,
                    generation: event.generation,
                    lease_until: event.lease_until,
                });
            }
            admitted => admitted,
        };
        let attached = node.catalog().database(&frame.database).map_err(PeerError::Other)?;
        let serving = attached.serving_driver().ok_or_else(PeerError::unavailable)?;
        if serving.incarnation() != frame.incarnation {
            return Err(PeerError::unavailable());
        }
        let writer = runtime
            .databases
            .read()
            .expect("Multi serving catalog")
            .get(&frame.database)
            .cloned()
            .ok_or_else(PeerError::unavailable)?;
        if writer.incarnation() != frame.incarnation {
            return Err(PeerError::unavailable());
        }
        let request = transaction(frame.request, reservation)?;
        let receipt = match admitted {
            Admission::Ordinary(scope) => {
                writer
                    .transact_local(
                        request,
                        scope.map(|scope| ServingScope {
                            labels: scope.labels,
                            receipt_namespace: scope.namespace,
                            custody_evidence: false,
                            hold: None,
                        }),
                    )
                    .await
                    .map_err(PeerError::Other)
            }
            Admission::CustodyResponse => writer.submit_response_local(request).await.map_err(PeerError::Other),
            _ => Err(PeerError::unavailable()),
        }?;
        Ok(Answer::Receipt(receipt))
    }

    fn selected(&self, incarnation: Uuid) -> Option<IpAddr> {
        rtdb_db::preferred(
            incarnation,
            &self.live.read().expect("Multi peer discovery"),
        )
    }

    pub(super) async fn forward_catalog(
        &self,
        incarnation: Uuid,
        request: &Transact,
    ) -> Result<Option<Receipt>> {
        self.forward_transaction(
            String::new(),
            *incarnation.as_bytes(),
            request,
            Admission::Catalog,
        )
        .await
    }

    pub(super) async fn forward_export(
        &self,
        name: &str,
        incarnation: Uuid,
        pin: Uuid,
        basis: Basis,
        until: Option<Timestamp>,
    ) -> Result<Option<Vec<u8>>> {
        match self
            .forward(
                name.to_owned(),
                *incarnation.as_bytes(),
                None,
                Admission::Export { pin, basis, until },
            )
            .await?
        {
            Some(Answer::Ticket(ticket)) => Ok(Some(ticket)),
            None => Ok(None),
            _ => Err(unavailable()),
        }
    }

    pub(super) async fn forward_restore(
        &self,
        name: &str,
        incarnation: Uuid,
        request: [u8; 32],
    ) -> Result<Option<Basis>> {
        match self
            .forward(
                name.to_owned(),
                *incarnation.as_bytes(),
                None,
                Admission::Restore { request },
            )
            .await?
        {
            Some(Answer::Installed(basis)) if basis.incarnation() == *incarnation.as_bytes() => {
                Ok(Some(basis))
            }
            None => Ok(None),
            _ => Err(unavailable()),
        }
    }

    pub(super) async fn forward_managed_pin(
        &self, source: &str, destination: &str, target: ManagedCheckpointTarget, pin: Uuid, basis: Basis,
    ) -> Result<Option<PinnedCheckpointIdentity>> {
        match self.forward(source.to_owned(), basis.incarnation(), None, Admission::ManagedPin {
            destination: destination.to_owned(), target, pin, basis,
        }).await? {
            Some(Answer::ManagedPinned(identity)) if identity.basis == basis
                && identity.pin == *pin.as_bytes() && identity.until.is_none() => Ok(Some(identity)),
            None => Ok(None),
            _ => Err(unavailable()),
        }
    }

    pub(super) async fn forward_managed_install(
        &self, name: &str, reservation: ManagedCheckpointReservation,
    ) -> Result<Option<Basis>> {
        match self.forward(name.to_owned(), reservation.target.incarnation, None,
            Admission::ManagedInstall { reservation }).await?
        {
            Some(Answer::Installed(basis)) if basis == Basis::new(
                reservation.target.incarnation, reservation.source.basis.position(),
            ) => Ok(Some(basis)),
            None => Ok(None),
            _ => Err(unavailable()),
        }
    }

    pub(super) async fn forward_managed_release(
        &self, source: &str, destination: &str, reservation: ManagedCheckpointReservation,
    ) -> Result<bool> {
        match self.forward(source.to_owned(), reservation.source.basis.incarnation(), None,
            Admission::ManagedRelease { destination: destination.to_owned(), reservation }).await?
        {
            Some(Answer::ManagedReleased) => Ok(true),
            None => Ok(false),
            _ => Err(unavailable()),
        }
    }

    pub(super) async fn forward_native_copy(
        &self, source: &str, destination: &str, reservation: ManagedCheckpointReservation,
    ) -> Result<Option<NativeCheckpointCustody>> {
        match self.forward(source.to_owned(), reservation.source.basis.incarnation(), None,
            Admission::NativeCopy { destination: destination.to_owned(), reservation }).await?
        {
            Some(Answer::NativeCopyClaimed(custody)) if custody.reservation == reservation => Ok(Some(custody)),
            None => Ok(None),
            _ => Err(unavailable()),
        }
    }

    pub(super) async fn forward_retirement(
        &self,
        name: &str,
        incarnation: Uuid,
    ) -> Result<Option<rtdb_db::DeploymentRetirement>> {
        match self
            .forward(
                name.to_owned(),
                *incarnation.as_bytes(),
                None,
                Admission::Retire,
            )
            .await?
        {
            Some(Answer::Retired {
                terminal,
                generation,
                lease_until,
            }) => Ok(Some(rtdb_db::DeploymentRetirement {
                incarnation,
                terminal: rtdb_stream_journal::Lsn(terminal),
                generation,
                lease_until,
            })),
            None => Ok(None),
            _ => Err(unavailable()),
        }
    }

    async fn forward_transaction(
        &self,
        database: String,
        incarnation: [u8; 16],
        request: &Transact,
        admission: Admission,
    ) -> Result<Option<Receipt>> {
        let target = self.selected(Uuid::from_bytes(incarnation));
        if target.is_none_or(|to| to == self.address) {
            return Ok(None);
        }
        match self
            .forward(
                database,
                incarnation,
                Some(request.canonical_request()?),
                admission,
            )
            .await?
        {
            Some(Answer::Receipt(receipt)) => Ok(Some(receipt)),
            None => Ok(None),
            _ => Err(unavailable()),
        }
    }

    async fn forward_workload(
        &self, database: &str, incarnation: [u8; 16], request: workload::Request,
    ) -> Result<workload::Reply> {
        let profile = self.workload_profile.as_ref().filter(|profile| profile.point == request.point)
            .ok_or_else(workload::denied)?.identity;
        let live = self.live.read().expect("Multi peer discovery").clone();
        let preferred = rtdb_db::preferred(Uuid::from_bytes(incarnation), &live);
        let peers = preferred.into_iter().chain(live.into_iter().filter(|peer| Some(*peer) != preferred));
        tokio::time::timeout(TIMEOUT, async {
            for to in peers.filter(|to| *to != self.address) {
                let frame = Request {
                    nonce: Uuid::new_v4(),
                    from: self.address,
                    to,
                    expires: Timestamp(SystemClock.now().0.saturating_add(ADMISSION_MICROS)),
                    database: database.into(),
                    incarnation,
                    admission: Admission::Workload { profile, request: Box::new(request.clone()) },
                    request: None,
                };
                match self.send(frame).await {
                    Ok(Answer::Workload(reply)) => return Ok(*reply),
                    Err(PeerError::Unavailable(_)) => (),
                    Err(PeerError::Other(error)) if error.code == "rtdb/no-writer" => (),
                    Err(PeerError::Other(error)) => return Err(error),
                    Ok(_) => return Err(unavailable()),
                }
            }
            Err(unavailable())
        }).await.map_err(|_| unavailable())?
    }

    async fn forward(
        &self,
        database: String,
        incarnation: [u8; 16],
        request: Option<CanonicalRequest>,
        admission: Admission,
    ) -> Result<Option<Answer>> {
        let Some(to) = self
            .selected(Uuid::from_bytes(incarnation))
            .filter(|to| *to != self.address)
        else {
            return Ok(None);
        };
        let frame = Request {
            nonce: Uuid::new_v4(),
            from: self.address,
            to,
            expires: Timestamp(SystemClock.now().0.saturating_add(ADMISSION_MICROS)),
            database,
            incarnation,
            admission,
            request,
        };
        let answer = tokio::time::timeout(TIMEOUT, self.send(frame))
            .await
            .map_err(|_| unavailable())??;
        Ok(Some(answer))
    }

    async fn send(&self, request: Request) -> std::result::Result<Answer, PeerError> {
        let _permit = self.outgoing.try_acquire().map_err(|_| PeerError::Other(overloaded()))?;
        let encoded = serde_json::to_vec(&request).map_err(|error| PeerError::Other(encoding(error)))?;
        if encoded.len() > MAX_PEER_MESSAGE_BYTES {
            return Err(PeerError::Other(overloaded()));
        }
        let token = self.tokens.seal_peer_request(&encoded).await.map_err(PeerError::Other)?;
        let target = SocketAddr::new(request.to, PORT);
        let socket = if request.to.is_ipv4() {
            TcpSocket::new_v4()
        } else {
            TcpSocket::new_v6()
        }
        .map_err(network_peer)?;
        socket
            .bind(SocketAddr::new(self.address, 0))
            .map_err(network_peer)?;
        let mut stream = socket.connect(target).await.map_err(network_peer)?;
        write_frame(&mut stream, &token).await?;
        let (reply, _reservation) = read_frame(&mut stream, &self.memory).await?;
        let bytes = self.tokens.open_peer_reply(&reply).await.map_err(PeerError::Other)?;
        let reply: Reply = serde_json::from_slice(&bytes).map_err(|error| PeerError::Other(encoding(error)))?;
        if reply.nonce != request.nonce {
            return Err(PeerError::unavailable());
        }
        match reply.result {
            Ok(answer) => Ok(answer),
            Err(error) if reply.unavailable => Err(PeerError::Unavailable(error)),
            Err(error) => Err(PeerError::Other(error)),
        }
    }
}

#[async_trait::async_trait]
impl MultiWriteRoute for DatabaseRoute {
    async fn forward_workload(&self, incarnation: [u8; 16], request: workload::Request)
        -> Result<workload::Reply> {
        self.peer.forward_workload(&self.database, incarnation, request).await
    }

    async fn forward(
        &self,
        incarnation: [u8; 16],
        request: &Transact,
        admitted: MultiWriteAdmission<'_>,
    ) -> Result<Option<Receipt>> {
        let admission = match admitted {
            MultiWriteAdmission::Ordinary(scope) => Admission::Ordinary(scope.map(|scope| Scope {
                labels: scope.labels.clone(),
                namespace: scope.receipt_namespace,
            })),
            MultiWriteAdmission::CustodyResponse => Admission::CustodyResponse,
        };
        self.peer
            .forward_transaction(self.database.clone(), incarnation, request, admission)
            .await
    }
}

fn transaction(raw: Option<CanonicalRequest>, reservation: Arc<MemoryReservation>) -> std::result::Result<Transact, PeerError> {
    let mut request = raw.ok_or_else(PeerError::unavailable)?.decode().map_err(PeerError::Other)?;
    request.request_memory = Some(reservation);
    Ok(request)
}

async fn read_frame(
    stream: &mut TcpStream,
    memory: &Arc<MemoryBudget>,
) -> std::result::Result<(Vec<u8>, Arc<MemoryReservation>), PeerError> {
    let size = stream.read_u32().await.map_err(network_peer)? as usize;
    if !(1..=MAX_FRAME_BYTES).contains(&size) {
        return Err(PeerError::Other(overloaded()));
    }
    let reservation = memory.reserve(size * 32 + 4096).map_err(PeerError::Other)?;
    let mut token = vec![0; size];
    stream.read_exact(&mut token).await.map_err(network_peer)?;
    Ok((token, reservation))
}

async fn write_frame(stream: &mut TcpStream, token: &[u8]) -> std::result::Result<(), PeerError> {
    if !(1..=MAX_FRAME_BYTES).contains(&token.len()) {
        return Err(PeerError::Other(overloaded()));
    }
    stream
        .write_u32(token.len() as u32)
        .await
        .map_err(network_peer)?;
    stream.write_all(token).await.map_err(network_peer)
}

fn encoding(error: serde_json::Error) -> Anomaly {
    Anomaly::incorrect("rtdb/peer-encoding", error.to_string())
}

fn network(_: std::io::Error) -> Anomaly {
    unavailable()
}

fn network_peer(_: std::io::Error) -> PeerError {
    PeerError::unavailable()
}

fn unavailable() -> Anomaly {
    Anomaly::new(
        AnomalyCategory::Unavailable,
        "rtdb/peer-unavailable",
        "The selected writer peer is unavailable",
    )
}

fn overloaded() -> Anomaly {
    Anomaly::new(
        AnomalyCategory::Busy,
        "rtdb/peer-admission",
        "The peer write is outside the supported admission budget",
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn workload_peer_frame_preserves_settlement_identity_and_grant_cutoff() {
        let point = workload::Point::new("public.installation_authority", "authority".into(), Timestamp(0)).unwrap();
        let profile = WorkloadProfile::new(point.clone(), "https://issuer.example/", "cell", "workload-").identity;
        let nonce = Uuid::new_v4();
        let frame = Request {
            nonce,
            from: "192.0.2.1".parse().unwrap(),
            to: "192.0.2.2".parse().unwrap(),
            expires: Timestamp(20),
            database: "original".into(),
            incarnation: [1; 16],
            admission: Admission::Workload {
                profile,
                request: Box::new(workload::Request {
                    point: point.clone(), namespace: [2; 32], expires_at: Timestamp(90),
                    operation: workload::Operation::Settle {
                        key: vec![3; 16], family: workload::Family::Write, digest: [4; 32],
                    },
                }),
            },
            request: None,
        };
        let decoded: Request = serde_json::from_slice(&serde_json::to_vec(&frame).unwrap()).unwrap();
        assert_eq!(decoded.nonce, nonce);
        assert_eq!(decoded.incarnation, [1; 16]);
        assert_eq!(decoded.expires, Timestamp(20));
        let Admission::Workload { profile: received, request } = decoded.admission else { panic!("expected workload admission") };
        assert_eq!(received, profile);
        assert_eq!(request.point, point);
        assert_eq!(request.namespace, [2; 32]);
        assert_eq!(request.expires_at, Timestamp(90));
        assert!(matches!(request.operation, workload::Operation::Settle { key, family: workload::Family::Write, digest }
            if key == vec![3; 16] && digest == [4; 32]));
        assert_ne!(WorkloadProfile::new(point, "https://issuer.example/", "another-cell", "workload-").identity, profile);
    }

    #[test]
    fn a_forwarded_frame_carries_the_exact_canonical_request() {
        let transaction = Transact {
            key: vec![3; 16], require: Vec::new(), window: Default::default(), guards: Vec::new(),
            ops: vec![rtdb_tx::transact::Op::Erase {
                table: rtdb_types::TableRef::new("public", "docs"), ids: vec![rtdb_types::EntityId::Integer(1)],
            }], otherwise: Vec::new(),
            requires: Vec::new(), custody_request_digest: None, request_memory: None,
        };
        let canonical = transaction.canonical_request().unwrap();
        let frame = Request {
            nonce: Uuid::new_v4(), from: "192.0.2.1".parse().unwrap(), to: "192.0.2.2".parse().unwrap(),
            expires: Timestamp(20), database: "original".into(), incarnation: [1; 16],
            admission: Admission::Ordinary(None), request: Some(canonical.clone()),
        };
        let decoded: Request = serde_json::from_slice(&serde_json::to_vec(&frame).unwrap()).unwrap();
        assert_eq!(decoded.request.as_ref(), Some(&canonical));
        assert_eq!(decoded.request.unwrap().decode().unwrap().key, transaction.key);
    }

    #[test]
    fn peer_reply_round_trips_typed_unavailability_flag() {
        let nonce = Uuid::new_v4();
        let reply = Reply { nonce, result: Err(unavailable()), unavailable: true };
        let encoded = serde_json::to_vec(&reply).unwrap();
        let decoded: Reply = serde_json::from_slice(&encoded).unwrap();
        assert_eq!(decoded.nonce, nonce);
        assert!(decoded.unavailable);
        assert_eq!(decoded.result.err().unwrap().code, "rtdb/peer-unavailable");

        let terminal = Reply { nonce, result: Err(overloaded()), unavailable: false };
        let mut encoded = serde_json::to_value(terminal).unwrap();
        assert_eq!(encoded["unavailable"], false);
        let decoded: Reply = serde_json::from_value(encoded.clone()).unwrap();
        assert!(!decoded.unavailable);
        assert_eq!(decoded.result.err().unwrap().code, "rtdb/peer-admission");

        encoded.as_object_mut().unwrap().remove("unavailable");
        assert!(serde_json::from_value::<Reply>(encoded).is_err());
    }
}
