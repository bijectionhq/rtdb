use std::{
    collections::BTreeSet,
    fs::{self, File, OpenOptions},
    io::Read,
    os::unix::fs::{FileTypeExt, MetadataExt, OpenOptionsExt, PermissionsExt},
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};

use rtdb_types::{Anomaly, AnomalyCategory, Result};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::Value;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{UnixListener, UnixStream},
    signal::unix::{SignalKind, signal},
    task::JoinSet,
    time::timeout,
};
use uuid::Uuid;

use super::{Access, ActivationAuthority, Attestors, Destination, JournalReaders, Request, Source};
#[cfg(feature = "backup-object-holds")]
use super::{Attestation, Intent, RemoteInstallation, recovery, verify_recovery_installation};

use super::super::{ActivationProfile, BROKER_FRAME_BYTES, ranked::Providers};
#[cfg(feature = "backup-object-holds")]
use super::super::{
    recovery_work::{RecoveryRoute, RecoveryWork},
};
#[cfg(feature = "backup-object-holds")]
use crate::{config::JournalFile, multi::root_stream};

const MAX_CONNECTIONS: usize = 16;
const IO_TIMEOUT: Duration = Duration::from_secs(10);

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Config {
    authority_id: Uuid,
    authority_journal: PathBuf,
    operator_uids: BTreeSet<u32>,
    source: Option<Source>,
    #[serde(default)]
    destination_attestors: Attestors,
    #[serde(default)]
    destination_journal_readers: JournalReaders,
    #[serde(default)]
    ranked_providers: Providers,
}

impl Config {
    fn read(path: &Path) -> Result<Self> {
        let file = OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
            .open(path)
            .map_err(io_error)?;
        require_private_file(&file)?;
        let mut bytes = Vec::new();
        file.take((BROKER_FRAME_BYTES + 1) as u64)
            .read_to_end(&mut bytes)
            .map_err(io_error)?;
        if bytes.len() > BROKER_FRAME_BYTES {
            return Err(configuration());
        }
        let config: Self = serde_json::from_slice(&bytes).map_err(|_| configuration())?;
        if config.operator_uids.is_empty()
            || config.authority_id.is_nil()
            || config
                .destination_attestors
                .iter()
                .any(|(cell, key)| cell.is_nil() || *key == [0; 32])
            || config
                .destination_attestors
                .values()
                .collect::<BTreeSet<_>>()
                .len()
                != config.destination_attestors.len()
            || !config.authority_journal.is_absolute()
            || config.destination_journal_readers.iter().any(|(cell, reader)| {
                !config.destination_attestors.contains_key(cell) || !reader.valid_location()
            })
            || config.source.as_ref().is_some_and(|source| {
                source.incarnation.is_nil() || source.cell.is_some_and(|cell| cell.is_nil())
                    || !source.journal_binding.is_absolute()
            })
        {
            return Err(configuration());
        }
        config.ranked_providers.validate()?;
        Ok(config)
    }
}

fn control_profile(config: &Config) -> Result<ActivationProfile> {
    let control = ActivationProfile::read(&config.authority_journal)?;
    control.require_identity(config.authority_id)?;
    let require_independent = |binding: &Path| -> Result<()> {
        let application = validated_journal_binding(binding)?;
        if !control.independent_of(&application.anchor) {
            return Err(configuration());
        }
        Ok(())
    };
    for reader in config.destination_journal_readers.values() {
        require_independent(&reader.journal_binding)?;
    }
    if let Some(source) = &config.source {
        require_independent(&source.journal_binding)?;
    }
    Ok(control)
}

#[cfg(feature = "backup-object-holds")]
pub(in crate::multi) struct HostedPublisher {
    authority_id: Uuid,
    control_digest: [u8; 32],
    destination: Uuid,
    attestors: Attestors,
    readers: JournalReaders,
    ranked: Providers,
}

#[cfg(feature = "backup-object-holds")]
impl HostedPublisher {
    pub(in crate::multi) fn read(
        path: &Path,
        destination: Uuid,
        application: &crate::config::JournalFile,
        namespace: &rtdb_types::S3ObjectNamespace,
    ) -> Result<Self> {
        let config = Config::read(path)?;
        if !config.operator_uids.contains(&effective_uid()) {
            return Err(configuration());
        }
        let reader = config.destination_journal_readers.get(&destination).ok_or_else(configuration)?;
        reader.require_object_namespace(namespace)?;
        let binding = validated_journal_binding(&reader.journal_binding)?;
        if binding.anchor != application.anchor {
            return Err(configuration());
        }
        Ok(Self {
            authority_id: config.authority_id,
            control_digest: control_profile(&config)?.digest(),
            destination,
            attestors: config.destination_attestors,
            readers: config.destination_journal_readers,
            ranked: config.ranked_providers,
        })
    }

    pub(in crate::multi) fn require_authority(&self, authority: &ActivationAuthority) -> Result<()> {
        if self.authority_id != authority.identity()
            || self.control_digest != authority.connection_digest()?
            || authority.serving_cell.is_some_and(|cell| cell != self.destination)
        {
            return Err(configuration());
        }
        authority.access.require_operator()
    }

    pub(in crate::multi) async fn prepare(
        &self, authority: &ActivationAuthority, route: RecoveryRoute, work: &RecoveryWork, source: &JournalFile,
    ) -> Result<bool> {
        self.require_authority(authority)?;
        if route.destination_custody_cell != self.destination { return Err(configuration()); }
        let operation = work.operation();
        let recovery = self.ranked.freeze(authority, &work.database, operation).await?;
        if matches!(recovery, recovery::Status::Pending {
            intent: recovery::Intent { loss_policy: recovery::LossPolicy::Lossless, .. },
            sealed_segment_end: None, ..
        }) {
            let journal = root_stream::connect_journal(source)?;
            if authority.seal_signed_source_if_ready(
                &work.database, operation, &journal, recovery::PredecessorStream::Hosted(route.source_custody_cell),
            ).await?.is_none() {
                return Ok(false);
            }
        }
        Ok(true)
    }

    pub(in crate::multi) async fn abandoned_candidate(
        &self, authority: &ActivationAuthority, intent: &Intent, hold: Option<rtdb_crypt::RecoveryKeyHold>,
        namespace: &rtdb_types::S3ObjectNamespace,
    ) -> Result<super::AbandonedCandidate> {
        self.require_authority(authority)?;
        if intent.cell != Some(self.destination) { return Err(configuration()); }
        super::verify_abandoned_candidate(authority, &intent.database, intent, hold, namespace, &self.readers).await
    }

    pub(in crate::multi) async fn acknowledge(
        &self, authority: &ActivationAuthority, route: RecoveryRoute, work: &RecoveryWork, binding: super::super::Binding,
    ) -> Result<()> {
        self.require_authority(authority)?;
        if route.destination_custody_cell != self.destination { return Err(configuration()); }
        authority.acknowledge_hosted_recovery_work(route, work, binding).await
    }

    pub(in crate::multi) async fn record_installation(
        &self, authority: &ActivationAuthority, database: &str, operation: recovery::Operation,
        manifest_sha256: [u8; 32], attestation: Attestation,
    ) -> Result<()> {
        let proof = RemoteInstallation { cell: self.destination, manifest_sha256, attestation };
        let verified = verify_recovery_installation(
            authority, database, operation, Some(proof), &self.attestors, &self.readers,
        ).await?;
        authority.record_recovery_installation(database, operation, verified).await.map(drop)
    }

    #[cfg(test)]
    pub(in crate::multi) async fn complete(
        &self,
        authority: &ActivationAuthority,
        database: &str,
        operation: recovery::Operation,
        installation: Option<([u8; 32], Attestation)>,
    ) -> Result<super::super::Binding> {
        if let Some((manifest_sha256, attestation)) = installation {
            self.record_installation(authority, database, operation, manifest_sha256, attestation).await?;
        }
        match authority.publish_recovery(database, operation).await? {
            recovery::Status::Published { binding, .. } => Ok(binding),
            recovery::Status::Pending { .. } => Err(super::super::conflict()),
        }
    }
}

pub(super) async fn serve(path: &Path, config_path: &Path) -> Result<()> {
    let config = Arc::new(Config::read(config_path)?);
    let control = control_profile(&config)?;
    let authority = ActivationAuthority::from_profile(control, config.authority_id, Access::Operator)?;
    let mut interrupt = signal(SignalKind::interrupt()).map_err(io_error)?;
    let mut terminate = signal(SignalKind::terminate()).map_err(io_error)?;
    let socket = BoundSocket::bind(path)?;
    let mut requests = JoinSet::new();
    loop {
        tokio::select! {
            _ = interrupt.recv() => break,
            _ = terminate.recv() => break,
            _ = requests.join_next(), if !requests.is_empty() => (),
            accepted = socket.listener.accept(), if requests.len() < MAX_CONNECTIONS => {
                let (stream, _) = accepted.map_err(io_error)?;
                let authority = authority.clone();
                let config = config.clone();
                requests.spawn(async move {
                    handle_peer(stream, &authority, &config).await;
                });
            }
        }
    }
    requests.shutdown().await;
    Ok(())
}

async fn handle_peer(
    mut stream: UnixStream,
    authority: &ActivationAuthority,
    config: &Config,
) {
    let result: Result<Value> = if stream
        .peer_cred()
        .is_ok_and(|peer| config.operator_uids.contains(&peer.uid()))
    {
        match timeout(IO_TIMEOUT, read_frame::<Request>(&mut stream)).await {
            Ok(Ok(request)) => {
                request
                    .execute(
                        authority,
                        config.source.as_ref(),
                        &config.destination_attestors,
                        &config.destination_journal_readers,
                        &config.ranked_providers,
                    )
                    .await
            }
            Ok(Err(error)) => Err(error),
            Err(_) => Err(protocol()),
        }
    } else {
        Err(Anomaly::new(
            AnomalyCategory::Forbidden,
            "rtdb/activation-broker-operator",
            "The Unix peer is not an activation operator",
        ))
    };
    let _ = timeout(IO_TIMEOUT, write_frame(&mut stream, &result)).await;
}

pub(super) fn validate_destination(destination: &Destination) -> Result<crate::config::JournalFile> {
    require_directory(&destination.data, 0o022)?;
    validated_journal_binding(&destination.journal)
}

pub(super) fn validated_journal_binding(path: &Path) -> Result<crate::config::JournalFile> {
    let metadata = fs::symlink_metadata(path).map_err(io_error)?;
    if !path.is_absolute() || !metadata.is_file() || metadata.uid() != effective_uid() || metadata.mode() & 0o022 != 0 {
        return Err(configuration());
    }
    let binding = crate::config::JournalFile::read(path)?;
    require_directory(&binding.tls_dir, 0o022)?;
    Ok(binding)
}

pub(super) async fn call(path: &Path, request: Request) -> Result<Value> {
    let mut stream = UnixStream::connect(path).await.map_err(io_error)?;
    timeout(IO_TIMEOUT, write_frame(&mut stream, &request))
        .await
        .map_err(|_| protocol())??;
    read_frame::<Result<Value>>(&mut stream).await?
}

async fn read_frame<T: DeserializeOwned>(stream: &mut UnixStream) -> Result<T> {
    let length = stream.read_u32().await.map_err(io_error)? as usize;
    if !(1..=BROKER_FRAME_BYTES).contains(&length) {
        return Err(protocol());
    }
    let mut body = vec![0; length];
    stream.read_exact(&mut body).await.map_err(io_error)?;
    serde_json::from_slice(&body).map_err(|_| protocol())
}

async fn write_frame<T: Serialize>(stream: &mut UnixStream, value: &T) -> Result<()> {
    let body = serde_json::to_vec(value).map_err(|_| protocol())?;
    if body.len() > BROKER_FRAME_BYTES {
        return Err(protocol());
    }
    stream
        .write_u32(body.len() as u32)
        .await
        .map_err(io_error)?;
    stream.write_all(&body).await.map_err(io_error)
}

struct BoundSocket {
    listener: UnixListener,
    path: PathBuf,
    _lock: File,
}

impl BoundSocket {
    fn bind(path: &Path) -> Result<Self> {
        let parent = path
            .parent()
            .filter(|_| path.is_absolute())
            .ok_or_else(configuration)?;
        require_directory(parent, 0o027)?;
        let mut lock_path = path.as_os_str().to_owned();
        lock_path.push(".lock");
        let lock = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .mode(0o600)
            .custom_flags(libc::O_NOFOLLOW)
            .open(lock_path)
            .map_err(io_error)?;
        require_private_file(&lock)?;
        fs2::FileExt::try_lock_exclusive(&lock).map_err(io_error)?;
        match fs::symlink_metadata(path) {
            Ok(metadata)
                if metadata.file_type().is_socket() && metadata.uid() == effective_uid() =>
            {
                fs::remove_file(path).map_err(io_error)?;
            }
            Ok(_) => return Err(configuration()),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => (),
            Err(error) => return Err(io_error(error)),
        }
        let bound = Self {
            listener: UnixListener::bind(path).map_err(io_error)?,
            path: path.to_owned(),
            _lock: lock,
        };
        fs::set_permissions(path, fs::Permissions::from_mode(0o660)).map_err(io_error)?;
        Ok(bound)
    }
}

impl Drop for BoundSocket {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.path);
    }
}

pub(super) fn effective_uid() -> u32 {
    // geteuid reads the current process credential and takes no arguments.
    unsafe { libc::geteuid() }
}

fn require_directory(path: &Path, disallowed_permissions: u32) -> Result<()> {
    let metadata = fs::symlink_metadata(path).map_err(io_error)?;
    if metadata.is_dir()
        && metadata.uid() == effective_uid()
        && metadata.mode() & disallowed_permissions == 0
    {
        Ok(())
    } else {
        Err(configuration())
    }
}

fn require_private_file(file: &File) -> Result<()> {
    let metadata = file.metadata().map_err(io_error)?;
    if metadata.is_file() && metadata.uid() == effective_uid() && metadata.mode() & 0o077 == 0 {
        Ok(())
    } else {
        Err(configuration())
    }
}

fn configuration() -> Anomaly {
    Anomaly::incorrect(
        "rtdb/activation-broker-configuration",
        "Activation requires a broker-owned private configuration and a protected Unix socket directory",
    )
}

fn protocol() -> Anomaly {
    Anomaly::incorrect(
        "rtdb/activation-broker-protocol",
        "Invalid activation broker frame",
    )
}

fn io_error(error: std::io::Error) -> Anomaly {
    Anomaly::new(
        AnomalyCategory::Unavailable,
        "rtdb/activation-broker-io",
        error.to_string(),
    )
}

#[cfg(test)]
mod tests {
    use super::super::Action;
    use super::*;

    #[tokio::test]
    async fn only_authenticated_local_operators_can_mutate() {
        let directory = tempfile::tempdir().unwrap();
        let authority =
            ActivationAuthority::open_local(&directory.path().join("authority"), Uuid::new_v4())
                .await
                .unwrap();
        let incarnation = Uuid::new_v4();
        let request = Request {
            database: "xtdb".into(),
            action: Action::Bootstrap { incarnation },
        };
        for permitted in [false, true] {
            let requested = request.clone();
            let (mut client, server) = UnixStream::pair().unwrap();
            let allowed = if permitted {
                BTreeSet::from([effective_uid()])
            } else {
                BTreeSet::new()
            };
            let authority = authority.clone();
            let config = test_config(&authority, allowed, Attestors::new());
            let job = tokio::spawn(async move {
                handle_peer(server, &authority, &config).await;
            });
            // Unauthenticated connections are rejected before a request is read.
            if permitted {
                write_frame(&mut client, &requested).await.unwrap();
            }
            let result = read_frame::<Result<Value>>(&mut client).await.unwrap();
            if permitted {
                assert_eq!(result.unwrap()["incarnation"], incarnation.to_string());
            } else {
                assert_eq!(result.unwrap_err().code, "rtdb/activation-broker-operator");
            }
            job.await.unwrap();
        }
        assert_eq!(
            authority.binding("xtdb").await.unwrap().incarnation,
            incarnation
        );
    }

    #[test]
    fn wire_installation_accepts_no_destination_paths_from_the_caller() {
        let mut request = serde_json::json!({
            "database": "xtdb",
            "action": {
                "Recovery": {
                    "operation": {
                        "predecessor": { "incarnation": Uuid::new_v4(), "revision": 1 },
                        "operation_id": Uuid::new_v4(),
                    },
                    "action": { "RecordInstall": {} },
                }
            }
        });
        assert!(serde_json::from_value::<Request>(request.clone()).is_ok());
        request["action"]["Recovery"]["action"]["RecordInstall"]["data"] = serde_json::json!("/arbitrary");
        assert!(serde_json::from_value::<Request>(request).is_err());
    }

    #[tokio::test]
    async fn socket_is_exclusive_and_reclaims_only_stale_sockets() {
        let directory = tempfile::tempdir().unwrap();
        fs::set_permissions(directory.path(), fs::Permissions::from_mode(0o700)).unwrap();
        let path = directory.path().join("activation.sock");
        let owned = BoundSocket::bind(&path).unwrap();
        assert!(BoundSocket::bind(&path).is_err());
        drop(owned);
        assert!(!path.exists());

        drop(UnixListener::bind(&path).unwrap());
        let restarted = BoundSocket::bind(&path).unwrap();
        drop(restarted);
        fs::write(&path, b"keep").unwrap();
        assert!(BoundSocket::bind(&path).is_err());
        assert_eq!(fs::read(&path).unwrap(), b"keep");
    }
}

#[cfg(test)]
fn test_config(authority: &ActivationAuthority, operator_uids: BTreeSet<u32>, destination_attestors: Attestors) -> Config {
    Config {
        authority_id: authority.identity(),
        authority_journal: PathBuf::new(),
        operator_uids,
        source: None,
        destination_attestors,
        destination_journal_readers: JournalReaders::new(),
        ranked_providers: Providers::default(),
    }
}
