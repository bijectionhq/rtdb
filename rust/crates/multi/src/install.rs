//! The hosted gateway's private installation and retirement endpoint.

use std::{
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
    application::{CellApplication, NativeDisposal}, deployment::CellStorage,
};
use rtdb_server::config::NodeConfiguration;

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
}

#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
enum Operation {
    Install,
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

pub struct Installer {
    install: Token,
    disposal: Option<Token>,
    org: String,
    application: CellApplication,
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
            application,
        })
    }

    async fn handle(&self, directory: &dyn Directory, line: &str) -> Reply {
        let Ok(request) = serde_json::from_str::<Request>(line) else {
            return Reply::Refused;
        };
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
            Err(_) => Reply::Deferred,
        }
    }

    async fn dispatch(&self, directory: &dyn Directory, request: Request) -> Result<Reply> {
        let token = match request.operation {
            Operation::Install => Some(&self.install),
            Operation::ScheduleDisposal | Operation::InspectDisposal
            | Operation::ScheduleRecoveryDisposal | Operation::ConfirmRecoveryArchive => self.disposal.as_ref(),
        };
        if !token.is_some_and(|token| token.accepts(&request.token)) {
            return Ok(Reply::Refused);
        }
        if request.incarnation == 0 || request.authority.is_nil()
            || request.observation.is_some() != matches!(request.operation, Operation::ConfirmRecoveryArchive)
        {
            return Ok(Reply::Refused);
        }
        if request.incarnation != 1 { return Ok(Reply::Refused); }
        match request.operation {
            Operation::Install => {
                self.application.install(directory, &request.name, &self.org, request.authority).await?;
                Ok(Reply::Installed { name: request.name, authority: request.authority })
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
