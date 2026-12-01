//! The hosted gateway's private installation and retirement endpoint.

use std::{
    num::NonZeroU64,
    path::Path,
    sync::Arc,
    time::Duration,
};

use ring::hmac;
use rtdb_directory::{Directory, DisposalReceipt};
use rtdb_types::{
    Anomaly,
    AnomalyCategory,
    Result,
};
use serde::{
    Deserialize,
    Serialize,
};
use tokio::{
    io::{
        AsyncBufReadExt,
        AsyncReadExt,
        AsyncWriteExt,
        BufReader,
    },
    net::{
        TcpListener,
        TcpStream,
    },
    sync::Semaphore,
};
use tokio_rustls::{
    rustls::ServerConfig,
    TlsAcceptor,
};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::{
    application::{Admission, CellApplication, NativeDisposal, RegionalAdmission}, deployment::CellStorage,
};
use rtdb_server::config::NodeConfiguration;
use rtdb_server::multi::activation::{Binding, HostedParkOrder, HostedParkState, HostedPredecessorHandoff, HostedRecoveryOrder, HostedWakeOrder, HostedWakeReplacement};

const FRAME_BYTES: u64 = 2048;
const DEADLINE: Duration = Duration::from_secs(15);
const TOKEN_LENGTH: usize = 64;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Request {
    operation: Operation,
    token: String,
    name: String,
    authority: Uuid,
    incarnation: u64,
    observation: Option<serde_json::Value>,
    org: Option<String>,
    cell: Option<Uuid>,
    attempt: Option<NonZeroU64>,
    activation_authority: Option<Uuid>,
    control_connection_sha256: Option<String>,
    recovery: Option<HostedRecoveryOrder>,
    handoff: Option<HostedPredecessorHandoff>,
    park: Option<HostedParkOrder>,
    wake: Option<HostedWakeOrder>,
    replacement: Option<HostedWakeReplacement>,
}

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Operation {
    Install,
    AdmitInstall,
    ActiveBinding,
    GatewayLoad,
    PrepareRecovery,
    DrainRecoverySource,
    ReleaseRecovery,
    ParkRegional,
    ParkState,
    WakeRegional,
    MoveRegional,
    AuthorizeRegionalMove,
    ReleaseRecoveredPlacement,
    ReplaceRegionalWake,
    ReleaseRegionalWake,
    SettlePredecessor,
    InspectPredecessor,
    ScheduleDisposal,
    InspectDisposal,
    ScheduleRecoveryDisposal,
    ConfirmRecoveryArchive,
}

#[derive(Serialize)]
#[serde(tag = "outcome", rename_all = "snake_case")]
enum Reply {
    Installed {
        name: String,
        authority: Uuid,
    },
    Admitted(AdmissionReceipt),
    AdmissionClosed(AdmissionReceipt),
    ActiveBinding {
        name: String,
        authority: Uuid,
        org: String,
        active_incarnation: Uuid,
        cell: Uuid,
        revision: u64,
        #[serde(skip_serializing_if = "Option::is_none")]
        recovery_operation: Option<Uuid>,
        #[serde(skip_serializing_if = "Option::is_none")]
        serving_epoch: Option<u64>,
        #[serde(skip_serializing_if = "Option::is_none")]
        serving_operation: Option<Uuid>,
        #[serde(skip_serializing_if = "Option::is_none")]
        ready_writer_epoch: Option<u64>,
    },
    RegionalParked {
        order: HostedParkOrder,
        through: u64,
    },
    GatewayLoad {
        name: String,
        authority: Uuid,
        org: String,
        cell: Uuid,
        slots: u64,
        load: crate::gateway::GatewayLoadSample,
    },
    RegionalParkState(HostedParkState),
    RegionalAwake {
        order: HostedWakeOrder,
        serving_epoch: u64,
    },
    RegionalMoveAccepted {
        order: HostedWakeOrder,
    },
    RegionalWakeReplaced {
        replacement: HostedWakeReplacement,
    },
    RegionalWakeReleased {
        order: HostedWakeOrder,
    },
    RecoveryPrepared {
        name: String,
        authority: Uuid,
        org: String,
        incarnation: u64,
        cell: Uuid,
        recovery_operation: Uuid,
        predecessor: Binding,
    },
    RecoverySourceDrained {
        cell: Uuid,
        recovery: HostedRecoveryOrder,
    },
    RecoveryReleased {
        name: String,
        authority: Uuid,
        org: String,
        incarnation: u64,
        cell: Uuid,
        recovery_operation: Uuid,
        predecessor: Binding,
    },
    RecoveredPlacementReleased {
        name: String,
        authority: Uuid,
        org: String,
        cell: Uuid,
        handoff: HostedPredecessorHandoff,
    },
    PredecessorSettled {
        name: String,
        authority: Uuid,
        org: String,
        incarnation: u64,
        cell: Uuid,
        handoff: HostedPredecessorHandoff,
        receipt_id: String,
        permanently_fenced: bool,
        duties_settled_or_transferred: bool,
    },
    Inactive {
        name: String,
        authority: Uuid,
        org: String,
    },
    Scheduled {
        name: String,
        authority: Uuid,
        epoch: u64,
    },
    Disposed {
        name: String,
        authority: Uuid,
        epoch: u64,
        serving_inventory: rtdb_directory::ServingInventory,
        evidence: [u8; 32],
    },
    Refused,
    Deferred,
}

#[derive(Serialize)]
struct AdmissionReceipt {
    name: String,
    authority: Uuid,
    org: String,
    incarnation: u64,
    cell: Uuid,
    attempt: NonZeroU64,
}

pub struct Installer {
    install: Token,
    disposal: Option<Token>,
    org: String,
    install_capacity: Option<u64>,
    application: CellApplication,
    control: crate::control::ControlKey,
    gateway_load: Option<(Arc<crate::gateway::GatewayLoad>, bool)>,
}

pub(crate) struct Token {
    expected: hmac::Tag,
    verifier: hmac::Key,
}

impl Token {
    pub(crate) fn read(path: &Path) -> Result<String> {
        let token = std::fs::read_to_string(path)
            .map_err(|_| invalid("Cannot read the hosted lifecycle credential"))?;
        let token = token.trim_end_matches('\n');
        if token.len() != TOKEN_LENGTH || !token.bytes().all(|byte| byte.is_ascii_hexdigit()) {
            return Err(invalid("Lifecycle tokens must contain 32 hexadecimal bytes"));
        }
        Ok(token.to_owned())
    }

    pub(crate) fn new(token: &str) -> Result<Self> {
        let verifier = hmac::Key::generate(hmac::HMAC_SHA256, &ring::rand::SystemRandom::new())
            .map_err(|_| invalid("Cannot initialize the hosted lifecycle credential verifier"))?;
        let expected = hmac::sign(&verifier, token.as_bytes());
        Ok(Self { expected, verifier })
    }

    pub(crate) fn accepts(&self, token: &str) -> bool {
        hmac::verify(&self.verifier, token.as_bytes(), self.expected.as_ref()).is_ok()
    }
}

impl Installer {
    pub async fn from_file(
        path: &Path,
        disposal_path: Option<&Path>,
        org: String,
        settings: &NodeConfiguration,
        storage: CellStorage,
        install_capacity: Option<u64>,
        control: crate::control::ControlKey,
    ) -> Result<Self> {
        let journal = settings.journal.as_ref()
            .ok_or_else(|| invalid("The installation requires an application journal"))?;
        let install = Token::new(&Token::read(path)?)?;
        let disposal = disposal_path
            .map(|path| {
                let token = Token::read(path)?;
                if install.accepts(&token) {
                    return Err(invalid("Installation and disposal require separate credentials"));
                }
                Token::new(&token)
            })
            .transpose()?;
        let application = CellApplication::connect_installer(journal, settings, storage).await?;
        Ok(Self {
            install,
            disposal,
            org,
            install_capacity,
            application,
            control,
            gateway_load: None,
        })
    }

    pub fn with_gateway_load(mut self, load: Arc<crate::gateway::GatewayLoad>, has_flight: bool) -> Self {
        self.gateway_load = Some((load, has_flight));
        self
    }

    async fn handle(&self, directory: &dyn Directory, line: &str) -> Reply {
        let Ok(request) = serde_json::from_str::<Request>(line) else {
            return Reply::Refused;
        };
        let operation = request.operation;
        match self.dispatch(directory, request).await {
            Ok(reply) => reply,
            Err(error)
                if matches!(
                    error.category,
                    AnomalyCategory::Incorrect | AnomalyCategory::Forbidden | AnomalyCategory::Conflict
                ) =>
            {
                Reply::Refused
            },
            Err(error) => {
                tracing::debug!(?operation, code = %error.code, "The regional installation request was deferred");
                Reply::Deferred
            }
        }
    }

    async fn dispatch(&self, directory: &dyn Directory, request: Request) -> Result<Reply> {
        let token = match request.operation {
            Operation::Install | Operation::AdmitInstall | Operation::ActiveBinding | Operation::GatewayLoad | Operation::PrepareRecovery | Operation::ReleaseRecovery | Operation::DrainRecoverySource
            | Operation::ParkRegional | Operation::ParkState | Operation::WakeRegional | Operation::MoveRegional | Operation::AuthorizeRegionalMove
            | Operation::ReleaseRecoveredPlacement | Operation::ReplaceRegionalWake | Operation::ReleaseRegionalWake => Some(&self.install),
            Operation::ScheduleDisposal | Operation::InspectDisposal
            | Operation::SettlePredecessor | Operation::InspectPredecessor
            | Operation::ScheduleRecoveryDisposal | Operation::ConfirmRecoveryArchive => self.disposal.as_ref(),
        };
        if !token.is_some_and(|token| token.accepts(&request.token)) {
            return Ok(Reply::Refused);
        }
        if request.incarnation == 0 || request.authority.is_nil()
            || request.observation.is_some() != matches!(request.operation, Operation::ConfirmRecoveryArchive)
            || request.recovery.is_some() != matches!(request.operation, Operation::PrepareRecovery | Operation::ReleaseRecovery | Operation::DrainRecoverySource)
            || request.park.is_some() != matches!(request.operation, Operation::ParkRegional)
            || request.wake.is_some() != matches!(request.operation, Operation::WakeRegional | Operation::MoveRegional | Operation::AuthorizeRegionalMove | Operation::ReleaseRegionalWake)
            || request.replacement.is_some() != matches!(request.operation, Operation::ReplaceRegionalWake)
            || request.handoff.is_some() != matches!(request.operation,
                Operation::ReleaseRecoveredPlacement | Operation::SettlePredecessor | Operation::InspectPredecessor)
        {
            return Ok(Reply::Refused);
        }
        if request.incarnation != 1 { return Ok(Reply::Refused); }
        let regional = matches!(request.operation, Operation::AdmitInstall | Operation::ActiveBinding | Operation::GatewayLoad | Operation::PrepareRecovery | Operation::ReleaseRecovery | Operation::DrainRecoverySource
            | Operation::ReleaseRecoveredPlacement | Operation::SettlePredecessor | Operation::InspectPredecessor
            | Operation::ParkRegional | Operation::ParkState | Operation::WakeRegional | Operation::MoveRegional | Operation::AuthorizeRegionalMove
            | Operation::ReplaceRegionalWake | Operation::ReleaseRegionalWake);
        if regional {
            if self.install_capacity.is_none() || request.org.as_deref() != Some(self.org.as_str()) {
                return Ok(Reply::Refused);
            }
            let (Some(authority), Some(connection)) = (
                request.activation_authority,
                request.control_connection_sha256.as_deref().and_then(control_digest),
            ) else { return Ok(Reply::Refused); };
            let local = if matches!(request.operation, Operation::InspectPredecessor) { None } else { request.cell };
            self.application.require_install_authority(authority, connection, local)?;
        } else if request.org.is_some() || request.cell.is_some() || request.attempt.is_some()
            || request.activation_authority.is_some() || request.control_connection_sha256.is_some()
        {
            return Ok(Reply::Refused);
        }
        match request.operation {
            Operation::Install => {
                if self.install_capacity.is_some() { return Ok(Reply::Refused); }
                self.application.install(directory, &request.name, &self.org, request.authority, None).await?;
                Ok(Reply::Installed { name: request.name, authority: request.authority })
            }
            Operation::AdmitInstall => {
                let (Some(cell), Some(attempt), Some(capacity)) = (request.cell, request.attempt, self.install_capacity)
                else { return Ok(Reply::Refused); };
                let admitted = self.application.install(
                    directory, &request.name, &self.org, request.authority, Some(RegionalAdmission { attempt, capacity }),
                ).await?;
                let receipt = AdmissionReceipt {
                    name: request.name, authority: request.authority, org: self.org.clone(),
                    incarnation: request.incarnation, cell, attempt,
                };
                Ok(match admitted {
                    Admission::Installed => Reply::Admitted(receipt),
                    Admission::Closed => Reply::AdmissionClosed(receipt),
                })
            }
            Operation::ActiveBinding => {
                if request.cell.is_some() || request.attempt.is_some() { return Ok(Reply::Refused); }
                let active = self.application.active_binding(&request.name, request.authority, &self.org).await?;
                Ok(match active {
                    Some(active) => Reply::ActiveBinding {
                        name: request.name, authority: request.authority, org: self.org.clone(),
                        active_incarnation: active.binding.incarnation, revision: active.binding.revision,
                        cell: active.cell, recovery_operation: active.recovery_operation,
                        serving_epoch: (active.serving_epoch != 0).then_some(active.serving_epoch),
                        serving_operation: active.serving_operation,
                        ready_writer_epoch: active.ready_writer_epoch.map(|epoch| epoch.0),
                    },
                    None => Reply::Inactive { name: request.name, authority: request.authority, org: self.org.clone() },
                })
            }
            Operation::GatewayLoad => {
                let (Some(cell), Some(slots), Some((load, has_flight))) =
                    (request.cell, self.install_capacity, &self.gateway_load) else { return Ok(Reply::Refused); };
                if request.attempt.is_some() { return Ok(Reply::Refused); }
                // This probe also checks the configured activation journal through the normal read path.
                if self.application.active_binding(&request.name, request.authority, &self.org).await?.is_some() {
                    return Ok(Reply::Refused);
                }
                let Some(load) = load.sample(*has_flight) else { return Ok(Reply::Deferred); };
                Ok(Reply::GatewayLoad { name: request.name, authority: request.authority, org: self.org.clone(), cell, slots, load })
            }
            Operation::ParkRegional => {
                let (Some(cell), Some(order)) = (request.cell, request.park) else { return Ok(Reply::Refused); };
                if request.attempt.is_some() { return Ok(Reply::Refused); }
                let through = self.application.park_regional(directory, &request.name, request.authority, &self.org, cell, order, &self.control).await?;
                Ok(Reply::RegionalParked { order, through })
            }
            Operation::ParkState => {
                if request.cell.is_some() || request.attempt.is_some() { return Ok(Reply::Refused); }
                Ok(match self.application.regional_park_state(&request.name, request.authority, &self.org).await? {
                    Some(park) => Reply::RegionalParkState(park),
                    None => Reply::Inactive { name: request.name, authority: request.authority, org: self.org.clone() },
                })
            }
            Operation::AuthorizeRegionalMove => {
                let (Some(cell), Some(order), Some(capacity)) = (request.cell, request.wake, self.install_capacity)
                else { return Ok(Reply::Refused); };
                if request.attempt.is_some() || order.cell != cell { return Ok(Reply::Refused); }
                let work = rtdb_server::multi::HostedMoveWork {
                    database: request.name, deployment_id: request.authority, org: self.org.clone(), order, capacity,
                };
                self.application.authorize_regional_move(&work).await?;
                Ok(Reply::RegionalMoveAccepted { order })
            }
            Operation::WakeRegional | Operation::MoveRegional => {
                let (Some(cell), Some(order), Some(capacity)) = (request.cell, request.wake, self.install_capacity)
                else { return Ok(Reply::Refused); };
                if request.attempt.is_some() || order.cell != cell { return Ok(Reply::Refused); }
                let serving_epoch = if matches!(request.operation, Operation::MoveRegional) {
                    self.application.move_regional(directory, &request.name, request.authority, &self.org, order, capacity, &self.control).await?
                } else {
                    self.application.wake_regional(directory, &request.name, request.authority, &self.org, order, capacity, &self.control).await?
                };
                Ok(Reply::RegionalAwake { order, serving_epoch })
            }
            Operation::ReplaceRegionalWake => {
                let (Some(cell), Some(replacement)) = (request.cell, request.replacement) else { return Ok(Reply::Refused); };
                if request.attempt.is_some() || replacement.next.cell != cell { return Ok(Reply::Refused); }
                self.application.replace_regional_wake(&request.name, request.authority, &self.org, replacement).await?;
                Ok(Reply::RegionalWakeReplaced { replacement })
            }
            Operation::ReleaseRegionalWake => {
                let (Some(cell), Some(order)) = (request.cell, request.wake) else { return Ok(Reply::Refused); };
                if request.attempt.is_some() || order.cell != cell { return Ok(Reply::Refused); }
                self.application.release_regional_wake(directory, &request.name, request.authority, &self.org, order).await?;
                Ok(Reply::RegionalWakeReleased { order })
            }
            Operation::DrainRecoverySource => {
                let (Some(cell), Some(order)) = (request.cell, request.recovery) else { return Ok(Reply::Refused); };
                if request.attempt.is_some() { return Ok(Reply::Refused); }
                if self.application.drain_recovery_source(directory, &request.name, &self.org, request.authority, order).await? {
                    Ok(Reply::RecoverySourceDrained { cell, recovery: order })
                } else {
                    Ok(Reply::Deferred)
                }
            }
            Operation::PrepareRecovery | Operation::ReleaseRecovery => {
                let (Some(cell), Some(order), Some(capacity)) = (request.cell, request.recovery, self.install_capacity)
                else { return Ok(Reply::Refused); };
                if request.attempt.is_some() || order.operation_id.is_nil()
                    || order.predecessor.incarnation.is_nil() || order.predecessor.revision == 0
                {
                    return Ok(Reply::Refused);
                }
                if matches!(request.operation, Operation::ReleaseRecovery) {
                    self.application.release_recovery(directory, &request.name, &self.org, request.authority, order).await?;
                    return Ok(Reply::RecoveryReleased {
                        name: request.name, authority: request.authority, org: self.org.clone(), incarnation: request.incarnation,
                        cell, recovery_operation: order.operation_id, predecessor: order.predecessor,
                    });
                }
                self.application.prepare_recovery(directory, &request.name, &self.org, request.authority, order, capacity).await?;
                Ok(Reply::RecoveryPrepared {
                    name: request.name, authority: request.authority, org: self.org.clone(), incarnation: request.incarnation,
                    cell, recovery_operation: order.operation_id, predecessor: order.predecessor,
                })
            }
            Operation::SettlePredecessor | Operation::InspectPredecessor => {
                let (Some(cell), Some(handoff)) = (request.cell, request.handoff) else { return Ok(Reply::Refused); };
                if request.attempt.is_some() { return Ok(Reply::Refused); }
                let receipt = if matches!(request.operation, Operation::SettlePredecessor) {
                    self.application.settle_predecessor(directory, &request.name, &self.org, request.authority, handoff).await?
                } else {
                    self.application.inspect_predecessor(&request.name, &self.org, request.authority, cell, handoff).await?
                };
                let Some(receipt) = receipt else { return Ok(Reply::Deferred); };
                Ok(Reply::PredecessorSettled {
                    name: request.name, authority: request.authority, org: self.org.clone(), incarnation: request.incarnation,
                    cell, handoff, receipt_id: receipt.iter().map(|byte| format!("{byte:02x}")).collect(),
                    permanently_fenced: true, duties_settled_or_transferred: true,
                })
            }
            Operation::ReleaseRecoveredPlacement => {
                let (Some(cell), Some(handoff)) = (request.cell, request.handoff) else { return Ok(Reply::Refused); };
                if request.attempt.is_some() { return Ok(Reply::Refused); }
                self.application.release_recovered_placement(directory, &request.name, request.authority, &self.org, handoff).await?;
                Ok(Reply::RecoveredPlacementReleased {
                    name: request.name, authority: request.authority, org: self.org.clone(), cell, handoff,
                })
            }
            Operation::ScheduleDisposal => {
                let installation = self.application.schedule_disposal(directory, &request.name, &self.org, request.authority).await?;
                native_disposal_reply(installation, request.name, request.authority)
            }
            Operation::InspectDisposal => {
                match self.application.inspect_disposal(directory, &request.name, &self.org, request.authority).await? {
                    Some(installation) => native_disposal_reply(installation, request.name, request.authority),
                    None => Ok(Reply::Deferred),
                }
            }
            Operation::ScheduleRecoveryDisposal | Operation::ConfirmRecoveryArchive => Ok(Reply::Deferred),
        }
    }
}

fn control_digest(encoded: &str) -> Option<[u8; 32]> {
    if encoded.len() != 64 || !encoded.bytes().all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte)) {
        return None;
    }
    let mut digest = [0; 32];
    for (index, byte) in digest.iter_mut().enumerate() {
        *byte = u8::from_str_radix(&encoded[2 * index..2 * index + 2], 16).ok()?;
    }
    Some(digest)
}

fn native_disposal_reply(disposal: NativeDisposal, name: String, authority: Uuid) -> Result<Reply> {
    match disposal {
        NativeDisposal::Scheduled(epoch) => Ok(Reply::Scheduled { name, authority, epoch: epoch.get() }),
        NativeDisposal::Disposed { epoch, receipt } => disposed_reply_at_epoch(name, authority, &receipt, epoch.get()),
    }
}

fn disposed_reply_at_epoch(name: String, authority: Uuid, receipt: &DisposalReceipt, epoch: u64) -> Result<Reply> {
    Ok(Reply::Disposed {
        name,
        authority,
        epoch,
        serving_inventory: receipt.serving_inventory,
        evidence: receipt_evidence(receipt)?,
    })
}

fn receipt_evidence(receipt: &impl Serialize) -> Result<[u8; 32]> {
    let bytes = serde_json::to_vec(receipt)
        .map_err(|_| invalid("Cannot encode the disposal receipt"))?;
    let digest = ring::digest::digest(&ring::digest::SHA256, &bytes);
    Ok(digest.as_ref().try_into().expect("SHA-256 has 32 bytes"))
}

pub async fn serve(
    listener: TcpListener,
    tls: Arc<ServerConfig>,
    directory: Arc<dyn Directory>,
    installer: Arc<Installer>,
    cancellation: CancellationToken,
) -> Result<()> {
    let capacity = Arc::new(Semaphore::new(32));
    let acceptor = TlsAcceptor::from(tls);
    loop {
        let (socket, _) = tokio::select! {
            _ = cancellation.cancelled() => return Ok(()),
            accepted = listener.accept() => accepted.map_err(|_| invalid("The installation listener stopped accepting connections"))?,
        };
        let Ok(permit) = capacity.clone().try_acquire_owned() else {
            continue;
        };
        let (installer, directory, acceptor, cancellation) = (
            installer.clone(),
            directory.clone(),
            acceptor.clone(),
            cancellation.clone(),
        );
        tokio::spawn(async move {
            let _permit = permit;
            let request =
                tokio::time::timeout(DEADLINE, exchange(socket, acceptor, directory, installer));
            let _ = cancellation.run_until_cancelled(request).await;
        });
    }
}

async fn exchange(
    socket: TcpStream,
    acceptor: TlsAcceptor,
    directory: Arc<dyn Directory>,
    installer: Arc<Installer>,
) -> std::io::Result<()> {
    let mut socket = acceptor.accept(socket).await?;
    let mut line = String::new();
    let mut bounded = BufReader::new((&mut socket).take(FRAME_BYTES));
    bounded.read_line(&mut line).await?;
    if !line.ends_with('\n') {
        return Ok(());
    }
    let reply = installer.handle(directory.as_ref(), &line).await;
    let mut bytes = serde_json::to_vec(&reply).expect("installation response serializes");
    bytes.push(b'\n');
    socket.write_all(&bytes).await?;
    socket.shutdown().await
}

fn invalid(message: &'static str) -> Anomaly {
    Anomaly::incorrect("rtdb.multi/installation-endpoint", message)
}
