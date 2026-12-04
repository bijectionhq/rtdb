use std::{
    collections::BTreeMap,
    fs::{self, File},
    io::{self, Read, Write},
    net::Ipv4Addr,
    path::{Path, PathBuf},
    sync::Arc,
};

use rtdb_auth::{AuthConfig, Secret};
use rtdb_crypt::{BucketKeyService, DataKey, KeyService, ServiceGeneration, StorageDomain};
use rtdb_format::database::proto::{
    LocalLog, LocalStorage,
    database_config::{Log, Storage},
};
use rtdb_node::{
    NativeResources,
    serving::{NativeCheckpointAuthority, NativeServingAuthority},
};
use rtdb_replication::Role;
use rtdb_storage::{
    AppleSync, IoRegion,
    log::{
        AppendTimestampSource, LocalLogOptions, Log as _, ReadOnlyLocalLog, ReadOnlyLocalLogOptions,
    },
};
use rtdb_types::{
    Anomaly, Result, Timestamp,
    rtdb_v1::{Basis, Claim, ClaimEvidence},
};
use serde::{Deserialize, Serialize};
use tokio_rustls::rustls;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;
use zeroize::Zeroizing;

use crate::{
    ServerDriver, ServerHandle,
    config::{FlightSettings, NodeConfiguration, PgwireSettings, parse_custody_provider_config},
};

pub const PROTOCOL: u32 = 3;
const AUTHORITY_FORMAT: u32 = 2;
const AUTHORITY: &str = "native-authority.json";
const LOGS: &str = "log";
const REPLICA: &str = "REPLICA_LOG";
const OBJECTS: &str = "objects";
const KEYS: &str = "keys";
const CHECKPOINT_GENERATION: u64 = 1;

#[derive(Clone, Debug)]
pub struct Target {
    pub state: PathBuf,
    pub name: String,
    pub id: Uuid,
}

#[derive(Clone, Debug)]
pub struct Launch {
    pub target: Target,
    pub certificate: PathBuf,
    pub private_key: PathBuf,
    pub password_file: PathBuf,
    pub ready_file: PathBuf,
    pub custody_provider_config: Option<PathBuf>,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Authority {
    format: u32,
    database: String,
    installation: Uuid,
    replica_lineage: Uuid,
    token_witness: Claim,
    checkpoint_witness: Vec<u8>,
}

impl Target {
    pub fn validate(&self) -> Result<()> {
        let name = self.name.as_str();
        if self.id.is_nil()
            || name.is_empty()
            || name.len() > 128
            || matches!(name, "." | "..")
            || !name
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.'))
        {
            return Err(invalid(
                "Standalone requires an installation name and a nonzero UUID",
            ));
        }
        Ok(())
    }

    fn configuration(&self, apple_sync: AppleSync) -> Result<NodeConfiguration> {
        let path = |name| {
            self.state
                .join(name)
                .into_os_string()
                .into_string()
                .map_err(|_| invalid("Standalone paths must be UTF-8"))
        };
        let mut config = NodeConfiguration::from_yaml_with_environment("", &|_| None, false)?;
        config.apple_sync = apple_sync;
        config.primary.log = Some(Log::LocalLog(LocalLog {
            path: Some(path(LOGS)?),
            epoch: Some(0),
        }));
        config.primary.storage = Some(Storage::LocalStorage(LocalStorage {
            path: Some(path(OBJECTS)?),
            epoch: Some(0),
        }));
        config.primary.critical = Some(true);
        config.fixed_databases = Some(BTreeMap::from([(
            self.name.clone(),
            config.primary.clone(),
        )]));
        config.default_v1_serving = true;
        config.server = None;
        config.flight_sql = None;
        Ok(config)
    }

    fn resources(
        &self, keys: Arc<dyn KeyService>, lineages: Arc<dyn rtdb_types::LineageSecrets>, apple_sync: AppleSync,
    ) -> NativeResources {
        NativeResources::default()
            .with_single_log()
            .with_apple_sync(apple_sync)
            .with_key_service(Arc::clone(&keys))
            .with_lineage_secrets(lineages)
            .with_native_serving_authority(
                self.name.clone(),
                NativeServingAuthority {
                    database_id: *self.id.as_bytes(),
                    checkpoints: Some(NativeCheckpointAuthority {
                        keys,
                        generation: self.checkpoint_generation(),
                    }),
                },
            )
    }

    fn checkpoint_generation(&self) -> ServiceGeneration {
        ServiceGeneration {
            domain: rtdb_storage::reclaim::names::legacy_database_id(self.id),
            generation: CHECKPOINT_GENERATION,
        }
    }

    fn token_evidence(&self) -> ClaimEvidence {
        ClaimEvidence {
            scope: rtdb_node::serving::claim_scope(Basis::new(*self.id.as_bytes(), 0)),
            footprint: Default::default(),
        }
    }

    fn checkpoint_challenge(&self) -> DataKey {
        let mut bytes = [0; 32];
        bytes[..16].copy_from_slice(self.id.as_bytes());
        bytes[16..].copy_from_slice(self.id.as_bytes());
        DataKey::new(bytes)
    }
}

pub async fn initialize(target: Target) -> Result<()> {
    initialize_with_sync(target, crate::cli::default_memory_limit_bytes(), AppleSync::Full).await
}

pub async fn initialize_with_sync(
    target: Target,
    allocation_limit_bytes: usize,
    apple_sync: AppleSync,
) -> Result<()> {
    target.validate()?;
    private_directory(&target.state)?;
    if fs::read_dir(&target.state)
        .map_err(io_error)?
        .next()
        .is_some()
    {
        return Err(invalid(
            "Standalone initialization requires an empty private staging directory",
        ));
    }
    let config = target.configuration(apple_sync)?;
    for name in [LOGS, OBJECTS, KEYS] {
        let mut directory = fs::DirBuilder::new();
        #[cfg(unix)]
        {
            use std::os::unix::fs::DirBuilderExt;
            directory.mode(0o700);
        }
        directory
            .create(target.state.join(name))
            .map_err(io_error)?;
    }

    let replica_lineage = initialize_log(&target.state.join(LOGS).join(REPLICA), apple_sync).await?;
    let keys = open_keys(&target.state).await?;
    let lineages = standalone_lineages(&target, true).await?;
    let resources = target.resources(Arc::clone(&keys), lineages, apple_sync);
    let (handle, driver) =
        ServerDriver::open_installed(config, allocation_limit_bytes, resources, None).await?;
    let witness = async {
        let database = handle.node().catalog().database(&target.name)?;
        database
            .token_authority()
            .await?
            .seal_claim(&target.token_evidence())
            .await
    }
    .await;
    let token_witness = after_close(witness, driver.close_without_run().await)?;
    let checkpoint_witness = keys
        .wrap(
            target.checkpoint_generation(),
            &target.checkpoint_challenge(),
            checkpoint_context(&target).as_bytes(),
        )
        .await?;
    publish_json(
        &target.state.join(AUTHORITY),
        &Authority {
            format: AUTHORITY_FORMAT,
            database: target.name,
            installation: target.id,
            replica_lineage,
            token_witness,
            checkpoint_witness,
        },
        Some(apple_sync),
    )
}

pub async fn serve(launch: Launch, stop: CancellationToken) -> Result<()> {
    serve_with_sync(launch, crate::cli::default_memory_limit_bytes(), AppleSync::Full, stop).await
}

pub async fn serve_with_sync(
    launch: Launch,
    allocation_limit_bytes: usize,
    apple_sync: AppleSync,
    stop: CancellationToken,
) -> Result<()> {
    let target = &launch.target;
    target.validate()?;
    private_directory(&target.state)?;
    match target.state.join("authority.json").symlink_metadata() {
        Ok(_) => {
            return Err(invalid(
                "Classic standalone authority requires an explicit migration and cutover",
            ));
        }
        Err(error) if error.kind() == io::ErrorKind::NotFound => (),
        Err(error) => return Err(io_error(error)),
    }
    let authority_file = target.state.join(AUTHORITY);
    let file = private_input(&authority_file)?;
    fs2::FileExt::try_lock_exclusive(&file).map_err(io_error)?;
    let authority: Authority =
        serde_json::from_slice(&read_bounded(file.try_clone().map_err(io_error)?, 4096)?)
            .map_err(|_| invalid("Invalid native standalone authority record"))?;
    if authority.database != target.name || authority.installation != target.id {
        return Err(invalid(
            "Native standalone authority belongs to another installation",
        ));
    }

    if authority.format != AUTHORITY_FORMAT {
        return Err(invalid("Unsupported native standalone authority format"));
    }
    for name in [LOGS, OBJECTS, KEYS] {
        private_directory(&target.state.join(name))?;
    }
    private_directory(parent(&launch.ready_file))?;
    match launch.ready_file.symlink_metadata() {
        Err(error) if error.kind() == io::ErrorKind::NotFound => (),
        Err(error) => return Err(io_error(error)),
        Ok(_) => return Err(invalid("The standalone ready file already exists")),
    }
    let keys = open_keys(&target.state).await?;
    let checkpoint = keys
        .unwrap(
            target.checkpoint_generation(),
            &authority.checkpoint_witness,
            checkpoint_context(target).as_bytes(),
        )
        .await?;
    if *checkpoint != *target.checkpoint_challenge() {
        return Err(invalid(
            "The original standalone checkpoint authority is missing",
        ));
    }

    let replica = target.state.join(LOGS).join(REPLICA);
    verify_single_log(&replica, authority.replica_lineage, apple_sync)?;

    let password = Zeroizing::new(read_bounded(private_input(&launch.password_file)?, 64)?);
    if password.len() != 64 || !password.iter().all(u8::is_ascii_hexdigit) {
        return Err(invalid(
            "The standalone password must contain 64 hexadecimal digits",
        ));
    }
    let password = Secret::new(std::str::from_utf8(&password).expect("validated ASCII"));
    let mut flight = FlightSettings::default();
    flight.store_only = true;
    if let Some(path) = &launch.custody_provider_config {
        let bytes = Zeroizing::new(read_bounded(private_input(path)?, 64 * 1024)?);
        let config = std::str::from_utf8(&bytes)
            .map_err(|_| invalid("Invalid custody provider configuration"))?;
        flight.custody_providers = parse_custody_provider_config(config)?;
        if flight.custody_providers.len() != 1
            || !flight.custody_providers[0].matches_installation(&target.name, target.id)
            || flight.custody_providers[0].owner.as_deref().is_some_and(|owner| owner != "xtdb")
        {
            return Err(invalid(
                "The custody provider must identify the original standalone installation",
            ));
        }
    }
    let tls = tls(&launch.certificate, &launch.private_key)?;
    if stop.is_cancelled() {
        return Ok(());
    }

    let mut config = target.configuration(apple_sync)?;
    config.auth = AuthConfig::SingleRootUser {
        password: Some(password),
    };
    config.server = Some(PgwireSettings::default());
    config.flight_sql = Some(flight);
    let lineages = standalone_lineages(target, false).await?;
    let (handle, driver) = ServerDriver::open_installed(
        config,
        allocation_limit_bytes,
        target.resources(keys, lineages, apple_sync),
        Some(tls),
    )
    .await?;
    let attachment = async {
        let database = handle.node().catalog().database(&target.name)?;
        if database.wire_database_id().await? != target.id
            || database
                .token_authority()
                .await?
                .open_claim(&authority.token_witness)
                .await?
                != target.token_evidence()
        {
            return Err(invalid(
                "The token authority belongs to another installation",
            ));
        }
        Ok(database)
    }
    .await;
    let database = match attachment {
        Ok(database) => database,
        Err(error) => return after_close(Err(error), driver.close_without_run().await),
    };
    if stop.is_cancelled() {
        return driver.close_without_run().await;
    }

    let running = driver.run();
    tokio::pin!(running);
    let outcome = {
        let acknowledge = async {
            let Some(ready) = stop
                .run_until_cancelled(ready(&handle, target, &database, &stop))
                .await
            else {
                return Ok(());
            };
            let ready = ready?;
            if stop.is_cancelled() {
                return Ok(());
            }
            publish_json(&launch.ready_file, &ready, None)?;
            let _acknowledgement = ReadyFile(&launch.ready_file);
            stop.cancelled().await;
            Ok(())
        };
        tokio::select! {
            biased;
            result = &mut running => return result,
            result = acknowledge => result,
        }
    };
    handle.shutdown();
    after_close(outcome, running.await)
}

#[derive(Serialize)]
struct Ready<'a> {
    format: u32,
    database: &'a str,
    installation: Uuid,
    host: Ipv4Addr,
    port: u16,
    native_flight_port: u16,
}

async fn ready<'a>(
    handle: &ServerHandle,
    target: &'a Target,
    database: &rtdb_node::Database,
    stop: &CancellationToken,
) -> Result<Ready<'a>> {
    let source = database.latest_submitted_position()?;
    let replica = database.startup_replica_target()?;
    database.progress().await_source(source, stop).await?;
    let mut status = database.watch_status();
    let status = status
        .wait_for(|status| {
            status.role == Role::Stopped
                || status.promotion_failure.is_some()
                || matches!(status.role, Role::Leading(_))
                    && status.installed.is_some_and(|installed| {
                        installed.source >= source
                            && replica.is_none_or(|position| installed.replica >= position)
                    })
        })
        .await
        .map_err(|_| invalid("The standalone writer stopped during recovery"))?;
    if let Some(error) = &status.promotion_failure {
        return Err(error.clone());
    }
    if !matches!(status.role, Role::Leading(_)) {
        return Err(invalid("The standalone writer stopped during recovery"));
    }
    drop(status);

    let native = database
        .serving_driver()
        .ok_or_else(|| invalid("The native serving route is missing"))?;
    if native.database_id() != *target.id.as_bytes() || !native.features().contains(&"transact") {
        return Err(invalid(
            "The recovered native serving route does not match the installed database",
        ));
    }
    let port = handle
        .addresses()
        .pgwire
        .filter(|address| address.ip() == Ipv4Addr::LOCALHOST)
        .ok_or_else(|| invalid("The private PostgreSQL listener is missing"))?
        .port();
    let native_flight_port = handle
        .addresses()
        .flight_sql
        .filter(|address| address.ip() == Ipv4Addr::LOCALHOST)
        .ok_or_else(|| invalid("The private Flight listener is missing"))?
        .port();
    Ok(Ready {
        format: PROTOCOL,
        database: &target.name,
        installation: target.id,
        host: Ipv4Addr::LOCALHOST,
        port,
        native_flight_port,
    })
}

struct ReadyFile<'a>(&'a Path);
impl Drop for ReadyFile<'_> {
    fn drop(&mut self) {
        let _ = fs::remove_file(self.0);
    }
}

struct LogTimestamp;
impl AppendTimestampSource for LogTimestamp {
    fn timestamp(&self, _: &[u8], supplied: Timestamp) -> rtdb_storage::Result<Timestamp> {
        Ok(supplied)
    }
}

async fn initialize_log(path: &Path, apple_sync: AppleSync) -> Result<Uuid> {
    let (log, driver) = rtdb_storage::log::LocalLog::open_replica_with_sync(
        path,
        LocalLogOptions {
            maximum_message_bytes: ReadOnlyLocalLogOptions::default().maximum_message_bytes,
            queue_capacity: 1,
        },
        Arc::new(LogTimestamp),
        IoRegion::new(),
        None,
        apple_sync,
    )?;
    drop(driver);
    log.close_and_wait().await;
    log.log_lineage()
        .ok_or_else(|| invalid("Native standalone log did not persist its lineage"))
}

fn verify_log(path: &Path, lineage: Uuid) -> Result<()> {
    if !fs::symlink_metadata(path).map_err(io_error)?.is_file()
        || ReadOnlyLocalLog::open(path, ReadOnlyLocalLogOptions::default())?.log_lineage() != Some(lineage)
    {
        return Err(invalid("The original standalone log lineage is missing"));
    }
    Ok(())
}

fn verify_single_log(path: &Path, lineage: Uuid, apple_sync: AppleSync) -> Result<()> {
    if !fs::symlink_metadata(path).map_err(io_error)?.is_file() {
        return Err(invalid("The original standalone log lineage is missing"));
    }
    let options = ReadOnlyLocalLogOptions::default();
    match ReadOnlyLocalLog::open(path, options.clone()) {
        Ok(log) if log.log_lineage() == Some(lineage) => Ok(()),
        Ok(_) => Err(invalid("The original standalone log lineage is missing")),
        Err(rtdb_storage::Error::CorruptLog { .. }) => {
            rtdb_storage::log::LocalLog::recover_incomplete_replica_tail(path, lineage, options.maximum_message_bytes, apple_sync)?;
            verify_log(path, lineage)
        }
        Err(error) => Err(error.into()),
    }
}

struct StandaloneLineages(Arc<keyhome::LineageSecrets>);

impl rtdb_types::LineageSecrets for StandaloneLineages {
    fn of(&self, database: [u8; 16]) -> Arc<dyn rtdb_types::LineageSecret> {
        Arc::new(StandaloneLineage { home: Arc::clone(&self.0), id: keyhome::LineageId(database) })
    }
}

struct StandaloneLineage {
    home: Arc<keyhome::LineageSecrets>,
    id: keyhome::LineageId,
}

impl rtdb_types::LineageSecret for StandaloneLineage {
    fn lineage_secret(&self) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<[u8; 32]>> + Send + '_>> {
        Box::pin(async move {
            let key = self.home.lineage_secret(self.id).await.map_err(lineage_error)?;
            Ok(*key.as_bytes())
        })
    }
}

fn lineage_error(error: keyhome::Error) -> Anomaly {
    invalid(format!("Standalone lineage key home: {error}"))
}

async fn standalone_lineages(target: &Target, initialize: bool) -> Result<Arc<dyn rtdb_types::LineageSecrets>> {
    let path = target.state.join(KEYS).join("lineage");
    let kms_path = path.join("kms.key");
    let kms: Arc<dyn keyhome::Kms> = if initialize {
        let mut directory = fs::DirBuilder::new();
        #[cfg(unix)]
        {
            use std::os::unix::fs::DirBuilderExt;
            directory.mode(0o700);
        }
        directory.create(&path).map_err(io_error)?;
        Arc::new(keyhome::FileKms::open(&kms_path).map_err(lineage_error)?)
    } else {
        private_directory(&path)?;
        let bytes = Zeroizing::new(read_bounded(private_input(&kms_path)?, 32)?);
        let key = bytes.as_slice().try_into().map_err(|_| invalid("Invalid standalone lineage KMS key length"))?;
        Arc::new(keyhome::MemoryKms::new(keyhome::Key32::new(key)))
    };
    let home = keyhome::KeyHome::open("standalone", Arc::new(keyhome::FileKeyBucket::new("primary", path.join("primary"))),
        Arc::new(keyhome::FileKeyBucket::new("secondary", path.join("secondary")))).await.map_err(lineage_error)?;
    let lineages = Arc::new(keyhome::LineageSecrets::new(Arc::new(home), kms));
    if initialize {
        lineages.create(keyhome::LineageId(target.id.into_bytes())).await.map_err(lineage_error)?;
    }
    Ok(Arc::new(StandaloneLineages(lineages)))
}

/// Standalone has no `domainStorage`: its token and checkpoint generations live on the filesystem key medium beside its
/// log, durable on that one disk.
async fn open_keys(state: &Path) -> Result<Arc<dyn KeyService>> {
    let domain = StorageDomain::new("standalone")?;
    Ok(Arc::new(BucketKeyService::files(domain, state.join(KEYS)).await?))
}

fn checkpoint_context(target: &Target) -> String {
    format!("rtdb/installed-local/single-log/{}:{}", target.id, target.name)
}

fn tls(certificate: &Path, key: &Path) -> Result<Arc<rustls::ServerConfig>> {
    let certificate = read_bounded(private_input(certificate)?, 64 * 1024)?;
    let key = Zeroizing::new(read_bounded(private_input(key)?, 64 * 1024)?);
    crate::tls::from_pem_identity(&certificate, &key).map(Arc::new).map_err(|error| {
        invalid(format!("Invalid standalone TLS identity: {error}"))
    })
}

fn read_bounded(file: File, maximum: usize) -> Result<Vec<u8>> {
    let mut bytes = Vec::new();
    file.take((maximum + 1) as u64)
        .read_to_end(&mut bytes)
        .map_err(io_error)?;
    if bytes.len() > maximum {
        return Err(invalid("Standalone input exceeds its size limit"));
    }
    Ok(bytes)
}

fn private_input(path: &Path) -> Result<File> {
    let metadata = fs::symlink_metadata(path).map_err(io_error)?;
    if !metadata.is_file() {
        return Err(invalid("Standalone inputs must be original regular files"));
    }
    require_private(&metadata)?;
    File::open(path).map_err(io_error)
}

fn private_directory(path: &Path) -> Result<()> {
    let metadata = fs::symlink_metadata(path).map_err(io_error)?;
    if !metadata.is_dir() {
        return Err(invalid("Standalone requires an original private directory"));
    }
    require_private(&metadata)
}

fn require_private(_metadata: &fs::Metadata) -> Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        if _metadata.permissions().mode() & 0o077 != 0 {
            return Err(invalid("Standalone requires private files and directories"));
        }
    }
    Ok(())
}

fn parent(path: &Path) -> &Path {
    path.parent()
        .filter(|path| !path.as_os_str().is_empty())
        .unwrap_or(Path::new("."))
}

fn publish_json(path: &Path, value: &impl Serialize, durable: Option<AppleSync>) -> Result<()> {
    let mut staged = tempfile::NamedTempFile::new_in(parent(path)).map_err(io_error)?;
    serde_json::to_writer(&mut staged, value).map_err(|error| invalid(error.to_string()))?;
    staged.flush().map_err(io_error)?;
    if let Some(apple_sync) = durable {
        rtdb_storage::sync_file(staged.as_file(), apple_sync).map_err(io_error)?;
    }
    staged
        .persist_noclobber(path)
        .map_err(|error| io_error(error.error))?;
    if let Some(apple_sync) = durable {
        rtdb_storage::sync_directory(parent(path), apple_sync).map_err(io_error)?;
    }
    Ok(())
}

fn after_close<T>(result: Result<T>, closed: Result<()>) -> Result<T> {
    match (result, closed) {
        (Ok(value), Ok(())) => Ok(value),
        (Err(error), Err(close)) => {
            Err(error.with_context("resource-close-error", close.to_string().into()))
        }
        (Err(error), Ok(())) | (Ok(_), Err(error)) => Err(error),
    }
}

fn invalid(message: impl Into<String>) -> Anomaly {
    Anomaly::incorrect("rtdb.server/standalone", message)
}

fn io_error(error: io::Error) -> Anomaly {
    Anomaly::fault("rtdb.server/standalone-io", error.to_string())
}
