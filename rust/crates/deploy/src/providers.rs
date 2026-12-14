//! The real providers of a [`Deployment`] (Pass O §2 `providers`, §3.3): the exhaustive match from deployment to the
//! process's port handles, yielding a keeper boundary, never a log tier. `assemble` composes the engine over them;
//! nothing here knows of faults, and nothing here builds memory media.

use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use rtdb_cell::registers::Registers;
use rtdb_effects::{Effects, Monotonic, WallClock, WallTime, deadline_tick};
use rtdb_host::KeyHomeMedia;
use rtdb_host::providers::{
    Certification, ControlProviders, DomainMedia, FollowerProviders, IngressHttp2, IngressProviders, Keys, NodeProviders,
    OpenedObjects, Providers, StorageMedia, WorkerProviders,
};
use rtdb_identity::{Certificate, IdentityPort, NodeIdentity, NodeKey, Policy, PoolAddress, Renewal, Standing, Trust};
use rtdb_net::{MemberNetwork, Network, TcpNetwork};
use rtdb_outbound::AwsHttpClient;
use rtdb_value::error::{Anomaly, Result};
use tokio::sync::watch;

use crate::config::{FollowerProcess, NodeProcess, Process};
use crate::deployment::{CertificateFiles, CloudObjects, Deployment, GcsCredentials, IdentitySource};

mod key_home;
mod keepers;
mod registers;

pub use keepers::{KeeperTransport, keeper_zones};
pub use registers::{bind_pool_domain, pool_domains};

#[cfg(test)]
mod tests;

/// Opens only the providers `process` requires over `deployment` (Pass O §3.1, §3.3): a node opens keepers, storage
/// domain with key retirement and client TLS; a worker opens storage with a shared key service and no retirement; a
/// read follower opens keepers and storage with a shared key service and no retirement; the HTTP/2 ingress opens its dedicated identity, client trust and registers; control opens a control-pool identity and registers.
pub async fn providers(deployment: &Deployment, process: &Process, effects: Effects) -> Result<Providers> {
    match process {
        Process::Node(node) => node_providers(deployment, node, effects).await,
        Process::Worker(_) => worker_providers(deployment, effects).await,
        Process::Follower(follower) => follower_providers(deployment, follower, effects).await,
        Process::Ingress(ingress) => ingress_providers(deployment, ingress, effects).await,
        Process::Control(_) => control_providers(deployment, effects).await,
    }
}

/// A node's providers over `deployment`: its identity, the cell's registers, a keeper boundary presenting that
/// identity, the storage domain's media under the domain's key home, and the cell's client certificate.
async fn node_providers(deployment: &Deployment, node: &NodeProcess, effects: Effects) -> Result<Providers> {
    let scale = node.scale()?;
    let (identity, certification) = identity(deployment, &effects).await?;
    let (registers, heads, hints) = registers::with_log_objects(deployment, &effects).await?;
    let records = rtdb_cell::records::ControlRecords::new(registers.clone());
    let pool = records.log_pool(&rtdb_store::register::Pool::new(identity.scope().pool.as_str())).await?;
    if pool.domain.as_str() != deployment.domain() {
        return Err(Anomaly::from_code(rtdb_log::errors::LOG_SCOPE, "The deployment storage domain differs from the pool registry"));
    }
    let key_home = key_home::open_domain(deployment, rtdb_keys::StorageDomain::new(pool.domain.as_str())?, &effects).await?;
    let segment_keys = key_home.segment_keys().await?;
    let zones = keeper_zones(deployment.keepers().zones.iter().cloned())?;
    let (log, transport) = keepers::open(&identity, key_home.domain(), hints, scale, zones)?;
    // SPEC P6: a renewal installs the new chain into the keepers' transport in place, so a writer keeps its segments
    // across it.
    if let Certification::Renewed(renewal) = &certification {
        renewal.on_renew(Arc::new(move |renewed: &NodeIdentity| transport.renew(renewed)));
    }
    let domain = domain_media(deployment, &key_home, &identity.scope(), &effects).await?;
    let keeper_verifier = keepers::verifier(identity.trust());
    let network: Arc<dyn Network> = Arc::new(MemberNetwork::new(Arc::clone(effects.monotonic())));
    Ok(Providers::Node(NodeProviders {
        effects,
        identity,
        certification,
        registers,
        heads,
        log,
        keeper_verifier,
        segment_keys,
        domain,
        network,
    }))
}

/// A compaction worker's providers over `deployment`: its identity, the cell's registers, and the storage domain's
/// objects and shared key service (no key retirement, no provider retirement handle).
pub async fn worker_providers(deployment: &Deployment, effects: Effects) -> Result<Providers> {
    let (identity, certification) = identity(deployment, &effects).await?;
    let registers = register_store(deployment, &effects).await?;
    let key_home = key_home(deployment, &effects).await?;
    let storage = worker_storage_media(deployment, &key_home, &identity.scope(), &effects).await?;
    let network: Arc<dyn Network> = Arc::new(MemberNetwork::new(Arc::clone(effects.monotonic())));
    Ok(Providers::Worker(WorkerProviders {
        effects,
        identity,
        certification,
        registers,
        storage,
        network,
    }))
}

/// A read follower's providers over `deployment`: its identity, the cell's registers, a keeper boundary presenting that
/// identity, the storage domain's objects with a shared key service (no key retirement, no provider retirement
/// handle), and the key home's due-signing and session-state keys.
pub async fn follower_providers(deployment: &Deployment, follower: &FollowerProcess, effects: Effects) -> Result<Providers> {
    let scale = follower.scale()?;
    let (identity, certification) = identity(deployment, &effects).await?;
    let (registers, heads, hints) = registers::with_log_objects(deployment, &effects).await?;
    let records = rtdb_cell::records::ControlRecords::new(registers.clone());
    let pool = records.log_pool(&rtdb_store::register::Pool::new(identity.scope().pool.as_str())).await?;
    if pool.domain.as_str() != deployment.domain() {
        return Err(Anomaly::from_code(rtdb_log::errors::LOG_SCOPE, "The deployment storage domain differs from the pool registry"));
    }
    let key_home = key_home::open_domain(deployment, rtdb_keys::StorageDomain::new(pool.domain.as_str())?, &effects).await?;
    let segment_keys = key_home.segment_keys().await?;
    let zones = keeper_zones(deployment.keepers().zones.iter().cloned())?;
    let (log, transport) = keepers::open(&identity, key_home.domain(), hints, scale, zones)?;
    if let Certification::Renewed(renewal) = &certification {
        renewal.on_renew(Arc::new(move |renewed: &NodeIdentity| transport.renew(renewed)));
    }
    let scope = identity.scope();
    let storage = worker_storage_media(deployment, &key_home, &scope, &effects).await?;
    let keeper_verifier = keepers::verifier(identity.trust());
    let network: Arc<dyn Network> = Arc::new(MemberNetwork::new(Arc::clone(effects.monotonic())));
    Ok(Providers::Follower(FollowerProviders {
        effects,
        due_keys: key_home.due_signing_keys(scope.cell.as_str(), scope.pool.as_str())?,
        session_state: key_home.session_state_keys(scope.cell.as_str(), scope.pool.as_str())?,
        identity,
        certification,
        registers,
        heads,
        log,
        keeper_verifier,
        segment_keys,
        storage,
        network,
    }))
}

/// The ingress reads membership and, when serving HTTP/2, holds its own certificate and the client trust anchors.
pub async fn ingress_providers(deployment: &Deployment, ingress: &crate::config::IngressProcess, effects: Effects) -> Result<Providers> {
    let trust = trust(deployment)?;
    let registers = register_store(deployment, &effects).await?;
    let network: Arc<dyn Network> = Arc::new(MemberNetwork::new(Arc::clone(effects.monotonic())));
    let http2 = if ingress.flight_listen.is_some() {
        let cell = rtdb_value::names::CellName::try_from(ingress.cell.clone())?;
        let anchors = match &ingress.client_ca_pem {
            Some(pem) => pem.as_bytes().to_vec(),
            None => trust_pem(deployment)?,
        };
        let clients = rtdb_identity::ingress::ClientPoolTrust::from_pem(cell, &anchors)?;
        let (identity, certification) = identity(deployment, &effects).await?;
        Some(IngressHttp2 { identity, certification, clients })
    } else {
        None
    };
    Ok(Providers::Ingress(IngressProviders {
        effects,
        trust,
        http2,
        registers,
        network,
    }))
}

/// The control process's providers over `deployment`: its control-pool identity and the cell's registers.
pub async fn control_providers(deployment: &Deployment, effects: Effects) -> Result<Providers> {
    let (identity, certification) = identity(deployment, &effects).await?;
    let (registers, heads, _) = registers::with_log_objects(deployment, &effects).await?;
    let network: Arc<dyn Network> = Arc::new(MemberNetwork::new(Arc::clone(effects.monotonic())));
    Ok(Providers::Control(ControlProviders {
        effects,
        identity,
        certification,
        registers,
        heads: rtdb_log::scoped_head::HeadCensus::new(heads),
        network,
    }))
}

/// The cell CA's trust anchors, parsed for membership gossip on a process that holds no identity of its own (the edge).
pub fn trust(deployment: &Deployment) -> Result<Trust> {
    Trust::from_pem(&trust_pem(deployment)?, Arc::new(rtdb_identity::subject::logkeeper::LogkeeperSubjectCodec))
}

/// The cell CA's anchors, PEM, for a process that holds no identity of its own (the edge).
pub fn trust_pem(deployment: &Deployment) -> Result<Vec<u8>> {
    read(deployment.trust())
}

/// The process identity and how its certificate stays current; a renewed certificate renews for as long as the
/// process holds its [`Certification`].
pub async fn identity(deployment: &Deployment, effects: &Effects) -> Result<(NodeIdentity, Certification)> {
    match deployment {
        Deployment::Cloud(cloud) => open_identity(&cloud.trust, &cloud.identity, effects).await,
        Deployment::Local(local) => open_identity(&local.trust, &IdentitySource::Certificate(local.identity.clone()), effects).await,
    }
}

/// An identity from `source`, under the anchors at `trust`: a deployment's, or an operator's own.
pub async fn open_identity(trust: &Path, source: &IdentitySource, effects: &Effects) -> Result<(NodeIdentity, Certification)> {
    let trust = Trust::from_pem(&read(trust)?, Arc::new(rtdb_identity::subject::logkeeper::LogkeeperSubjectCodec))?;
    let wall = Arc::clone(effects.wall());
    let monotonic = Arc::clone(effects.monotonic());
    match source {
        IdentitySource::Issued { url, ca_certificate } => {
            let anchors = rtdb_outbound::TrustAnchors::from_pem(ca_certificate.as_bytes())?;
            let network = Arc::new(TcpNetwork::new(Arc::clone(&monotonic)));
            let memory = rtdb_budget::memory::MemoryBudget::new(2 << 20);
            let aws = AwsHttpClient::from_environment(network.clone(), memory.clone())?;
            let endpoint = rtdb_outbound::InfrastructureEndpoint::new(url, Some(anchors))?;
            let grant = rtdb_outbound::Infrastructure::new(network, vec![endpoint], None)?;
            let http = rtdb_outbound::HttpClient::new(grant, memory);
            let port = rtdb_identity_aws::FunctionUrlPort::from_environment(url, trust.clone(), Arc::clone(&wall), http, aws).await?;
            let now = wall.now().to_system_time().unwrap_or(SystemTime::UNIX_EPOCH);
            let identity = NodeIdentity::obtain(port.as_ref(), trust, now).await?;
            let renewal = Renewal::spawn(identity.clone(), port as Arc<dyn IdentityPort>, Policy::default(), wall, monotonic);
            Ok((identity, Certification::Renewed(renewal)))
        }
        IdentitySource::Certificate(files) => fixed_identity(files, trust, wall, monotonic),
    }
}

fn fixed_identity(
    files: &CertificateFiles,
    trust: Trust,
    wall: Arc<dyn WallClock>,
    monotonic: Arc<dyn Monotonic>,
) -> Result<(NodeIdentity, Certification)> {
    let certificate = Certificate::from_pem(&read(&files.certificate)?)?;
    let key = NodeKey::from_pkcs8(&read(&files.private_key)?)?;
    let now = wall.now().to_system_time().unwrap_or(SystemTime::UNIX_EPOCH);
    let identity = NodeIdentity::new(key, certificate, trust, now)?;
    Ok((identity.clone(), Certification::Fixed(static_standing(identity, wall, monotonic))))
}

/// A certificate that is never renewed still hands off before it expires: `Expiring` one lead before `not_after`, then
/// `Expired`.
fn static_standing(identity: NodeIdentity, wall: Arc<dyn WallClock>, monotonic: Arc<dyn Monotonic>) -> watch::Receiver<Standing> {
    let not_after_sys = identity.not_after();
    let not_before = WallTime::from_system_time(identity.not_before());
    let not_after = WallTime::from_system_time(not_after_sys);
    let lead = Policy::default().expiry_lead;
    let expiring_at = not_after.checked_sub(lead).unwrap_or(not_before).max(not_before);
    let standing = move |now: WallTime| {
        if now >= not_after { Standing::Expired }
        else if now >= expiring_at { Standing::Expiring { not_after: not_after_sys } }
        else { Standing::Serving { not_after: not_after_sys } }
    };
    let (sender, receiver) = watch::channel(standing(wall.now()));
    tokio::spawn(async move {
        loop {
            let now = wall.now();
            let next = if now < expiring_at { expiring_at } else if now < not_after { not_after } else { return };
            let capped = now.saturating_add(Duration::from_secs(60)).min(next);
            let deadline = deadline_tick(wall.as_ref(), monotonic.as_ref(), capped);
            monotonic.sleep_until(deadline).await;
            let current = standing(wall.now());
            sender.send_if_modified(|value| { let changed = *value != current; *value = current; changed });
            if sender.is_closed() { return; }
        }
    });
    receiver
}

/// The cell's registers.
pub async fn registers(deployment: &Deployment, effects: &Effects) -> Result<Registers> {
    Ok(Registers::new(register_store(deployment, effects).await?))
}

/// The register space the cell's registers live in: a local provider leaf under the deployment's `registers/`
/// directory, or an S3 bucket's register space with conditional puts.
pub async fn register_store(deployment: &Deployment, effects: &Effects) -> Result<rtdb_blob::RegisterSpace> {
    match deployment {
        Deployment::Local(local) => {
            let dir = local.directory.join("registers");
            std::fs::create_dir_all(&dir).map_err(|error| {
                Anomaly::from_code(crate::errors::IO, format!("{}: {error}", dir.display()))
            })?;
            let opened = rtdb_store_fs::FsConfig::new(dir)
                .open(rtdb_blob::IoRegion::new(), &rtdb_blob::StorageRoot::root())
                .await?;
            Ok(opened.registers)
        }
        Deployment::Cloud(cloud) => registers::s3(&cloud.registers, effects).await,
    }
}

/// The key home of the deployment's storage domain.
pub async fn key_home(deployment: &Deployment, effects: &Effects) -> Result<KeyHomeMedia> {
    key_home::open(deployment, effects).await
}

/// The media of the deployment's storage domain for a node of `scope`'s pool: its objects (opened at the
/// deployment's provider leaf with its retirement handle) and the services of its key home, `key_home`.
pub async fn domain_media(
    deployment: &Deployment, key_home: &KeyHomeMedia, scope: &PoolAddress, effects: &Effects,
) -> Result<DomainMedia> {
    let domain = key_home.domain().clone();
    tracing::info!(cell = %scope.cell, pool = %scope.pool, %domain, "Opening the pool's storage domain");
    let root = rtdb_blob::StorageRoot::parse(&format!("data/{domain}"))?;
    let objects = match deployment {
        Deployment::Local(local) => local_objects(&local.directory, &root, true).await?,
        Deployment::Cloud(cloud) => cloud_objects(&cloud.objects, &root, effects, true).await?,
    };
    let recovery_history = match deployment {
        Deployment::Cloud(cloud) => Some(key_home::recovery_history(cloud, effects).await?),
        Deployment::Local(_) => None,
    };
    Ok(DomainMedia {
        storage: StorageMedia {
            domain,
            objects,
            recovery_history,
            // A node over a storage domain disposes of its databases' key series, so it holds the retirement.
            keys: Keys::Retiring(key_home::key_service(deployment, effects).await?.with_retirement().1),
            key_home: key_home.home().await?,
            keyrings: key_home.keyrings(scope).await?,
        },
        due_keys: key_home.due_signing_keys(scope.cell.as_str(), scope.pool.as_str())?,
        session_state: key_home.session_state_keys(scope.cell.as_str(), scope.pool.as_str())?,
    })
}

/// The storage media of `deployment` for a compaction worker of `scope`'s pool: its objects (without a provider
/// retirement handle) and the shared key service (without a key retirement).
pub async fn worker_storage_media(
    deployment: &Deployment, key_home: &KeyHomeMedia, scope: &PoolAddress, effects: &Effects,
) -> Result<StorageMedia> {
    let domain = key_home.domain().clone();
    tracing::info!(cell = %scope.cell, pool = %scope.pool, %domain, "Opening the pool's worker storage domain");
    let root = rtdb_blob::StorageRoot::parse(&format!("data/{domain}"))?;
    let objects = match deployment {
        Deployment::Local(local) => local_objects(&local.directory, &root, false).await?,
        Deployment::Cloud(cloud) => cloud_objects(&cloud.objects, &root, effects, false).await?,
    };
    Ok(StorageMedia {
        domain,
        objects,
        recovery_history: None,
        keys: Keys::Shared(Arc::new(key_home::key_service(deployment, effects).await?)),
        key_home: key_home.home().await?,
        keyrings: key_home.keyrings(scope).await?,
    })
}

/// A local domain's objects through [`rtdb_store_fs::FsConfig`], under the domain's root, together with its
/// retirement handle when `with_retirement` is true (nodes only; workers never delete).
async fn local_objects(
    directory: &Path, root: &rtdb_blob::StorageRoot, with_retirement: bool,
) -> Result<OpenedObjects> {
    let dir = directory.join("objects");
    std::fs::create_dir_all(&dir).map_err(|error| {
        Anomaly::from_code(crate::errors::IO, format!("{}: {error}", dir.display()))
    })?;
    let io = rtdb_blob::IoRegion::new();
    let config = rtdb_store_fs::FsConfig::new(dir);
    let opened = config.open(Arc::clone(&io), root).await?;
    let retirement = if with_retirement { Some(Arc::new(config.open_retirement(io, root).await?)) } else { None };
    Ok(OpenedObjects { opened, retirement })
}

/// A cloud domain's objects at their provider, under the domain's root, together with its retirement handle when
/// `with_retirement` is true (nodes only; workers never delete).
async fn cloud_objects(
    objects: &CloudObjects, root: &rtdb_blob::StorageRoot, effects: &Effects, with_retirement: bool,
) -> Result<OpenedObjects> {
    let io = rtdb_blob::IoRegion::new();
    let wall = Arc::clone(effects.wall());
    match objects {
        CloudObjects::S3(location) => {
            let http = aws_http(effects)?;
            let aws = aws_config::defaults(aws_config::BehaviorVersion::latest()).http_client(http.clone()).load().await;
            let mut config = rtdb_s3::S3Config::new(location.bucket.clone());
            config.prefix = location.prefix.clone();
            config.region = aws.region().map(|region| region.as_ref().to_owned());
            let creds: Arc<dyn rtdb_s3::credential_port::S3CredentialPort> =
                Arc::new(rtdb_cloud_identity::AwsDefaultChainSource::from_sdk_config(&aws, wall)?);
            let opened = config.open(http.clone(), Arc::clone(&creds), Arc::clone(&io), root).await?;
            let retirement = if with_retirement { Some(Arc::new(config.open_retirement(http, creds, io, root).await?)) } else { None };
            Ok(OpenedObjects { opened, retirement })
        }
        CloudObjects::Azure(azure) => {
            let mut config = rtdb_azure::AzureConfig::new(azure.storage_account.clone(), azure.container.clone());
            config.prefix = azure.prefix.clone();
            config.user_managed_identity_client_id = azure.user_managed_identity_client_id.clone();
            config.storage_account_endpoint = azure.storage_account_endpoint.clone();
            let http = cloud_object_http(config.endpoint()?.as_str(), azure.ca_certificate.as_deref(), effects)?;
            let creds: Arc<dyn rtdb_azure::credential_port::AzureCredentialPort> =
                Arc::new(rtdb_cloud_identity::AzureManagedIdentitySource::new(azure.user_managed_identity_client_id.clone(), wall)?);
            let opened = config.open(http.clone(), Arc::clone(&creds), Arc::clone(&io), root).await?;
            let retirement = if with_retirement { Some(Arc::new(config.open_retirement(http, creds, io, root).await?)) } else { None };
            Ok(OpenedObjects { opened, retirement })
        }
        CloudObjects::Gcs(gcs) => {
            use rtdb_identity::network::{GoogleCredentials, GoogleStorage, GoogleStoragePorts, bind};

            let credentials = match gcs.credentials.as_ref() {
                Some(GcsCredentials::ManagedMetadata) => GoogleCredentials::Managed(()),
                Some(GcsCredentials::TokenFile { path, user_project }) => {
                    GoogleCredentials::Supplied((path.clone(), user_project.clone()))
                }
                None => return Err(Anomaly::from_code(
                    rtdb_cloud_identity::errors::GCP_CREDENTIALS, "GCS requires a configured credential source",
                )),
            };
            let mut config = rtdb_gcs::GcsConfig::new(gcs.project_id.clone(), gcs.bucket.clone());
            config.prefix = gcs.prefix.clone();
            config.endpoint = gcs.endpoint.clone();
            let anchors = gcs.ca_certificate.as_ref()
                .map(|pem| rtdb_outbound::TrustAnchors::from_pem(pem.as_bytes())).transpose()?;
            let network: Arc<dyn Network> = Arc::new(TcpNetwork::new(Arc::clone(effects.monotonic())));
            let memory = rtdb_budget::memory::MemoryBudget::new(1 << 30);
            let GoogleStoragePorts { objects: http, credentials } = bind(
                GoogleStorage { object_origin: config.endpoint()?.to_string(), anchors, credentials },
                &network,
                &memory,
            )?;
            let creds: Arc<dyn rtdb_gcs::credential_port::GcsCredentialPort> = match credentials {
                GoogleCredentials::Managed(metadata) => Arc::new(rtdb_cloud_identity::GcpMetadataSource::new(metadata, wall)),
                GoogleCredentials::Supplied((path, project)) => Arc::new(rtdb_cloud_identity::GcpTokenFileSource::new(
                    path, project, wall, Duration::from_secs(30),
                )),
            };
            let opened = config.open(http.clone(), Arc::clone(&creds), Arc::clone(&io), root).await?;
            let retirement = if with_retirement { Some(Arc::new(config.open_retirement(http, creds, io, root).await?)) } else { None };
            Ok(OpenedObjects { opened, retirement })
        }
    }
}

fn aws_http(effects: &Effects) -> Result<AwsHttpClient> {
    AwsHttpClient::from_environment(
        Arc::new(TcpNetwork::new(Arc::clone(effects.monotonic()))), rtdb_budget::memory::MemoryBudget::new(1 << 30),
    )
}

fn cloud_object_http(
    endpoint: &str,
    pem: Option<&str>,
    effects: &Effects,
) -> Result<rtdb_outbound::HttpClient<rtdb_outbound::Infrastructure>> {
    let anchors = pem.map(|pem| rtdb_outbound::TrustAnchors::from_pem(pem.as_bytes())).transpose()?;
    let origin = rtdb_outbound::InfrastructureEndpoint::new(endpoint, anchors)?;
    let network = Arc::new(TcpNetwork::new(Arc::clone(effects.monotonic())));
    let grant = rtdb_outbound::Infrastructure::new(network, vec![origin], None)?;
    Ok(rtdb_outbound::HttpClient::new(grant, rtdb_budget::memory::MemoryBudget::new(1 << 30)))
}

/// The client-facing TLS configuration: the cell's public certificate, never the node identity.
fn read(path: &Path) -> Result<Vec<u8>> {
    std::fs::read(path).map_err(|error| Anomaly::from_code(crate::errors::IO, format!("{}: {error}", path.display())))
}
