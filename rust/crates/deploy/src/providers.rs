//! The real providers of a [`Deployment`] (Pass O §2 `providers`, §3.3): the exhaustive match from deployment to the
//! process's port handles, yielding a keeper boundary, never a log tier. `assemble` composes the engine over them;
//! nothing here knows of faults, and nothing here builds memory media.

use std::path::Path;
use std::sync::Arc;

use rtdb_cell_registers::registers::Registers;
use bijection_effects::{Monotonic, WallClock, WallTime, deadline_tick};
use rtdb_effects::Effects;
use rtdb_host::{KeyHomeMedia, LogKeyMedia};
use rtdb_host::providers::{
    Certification, ControlProviders, DomainMedia, FollowerProviders, IngressProviders, Keys, NodeProviders,
    OpenedObjects, Providers, StorageMedia, WorkerProviders,
};
use rtdb_identity::{Certificate, IdentityPort, NodeIdentity, NodeKey, Policy, Renewal, Standing, Trust};
use rtdb_identity_records::PoolAddress;
use rtdb_identity_aws::network::{Aws, AwsService, AwsSettings};
use rtdb_net::{MemberNetwork, Network, TcpNetwork};
use rtdb_value::error::{Anomaly, Result};
use tokio::sync::watch;

use crate::config::{FollowerSpec, NodeSpec, Runtime};
use rtdb_deploy_config::{CertificateFiles, FollowerProcess, IngressProcess, LocalProcess, Process};
use crate::deployment::{CloudObjects, Deployment, IdentitySource};
use crate::secret::Environment;
use standing_step::{Phase, hand_off_at, next_change, phase};

mod evidence;
mod head_look;
mod key_home;
mod object_token;
mod keepers;
mod recovery;
mod registers;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod standing_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod providers_step;

use providers_step::{self as step, LocalPair, Role};

pub(crate) use head_look::{look_at_head, look_at_signed_birth};
pub use keepers::{KeeperTransport, keeper_zones};
pub use recovery::{DeclaredLossReader, DeclaredLossSource};
pub use registers::{attest_destroyed_store, bind_pool_domain, move_domain_media, pool_domains};

#[cfg(test)]
mod tests;

/// A process's uses of its deployment, bound once at the process root: a cloud deployment binds its AWS composition
/// (pc-d29 slice 1) from the environment snapshot its configuration decoded, before any AWS service client exists.
/// A local deployment binds no cloud use.
pub struct Bound<'a> {
    deployment: &'a Deployment,
    effects: Effects,
    aws: Option<Aws>,
}

impl<'a> Bound<'a> {
    /// Binds `deployment`'s cloud uses for this process; a cloud deployment refuses startup if its AWS uses do not bind.
    pub async fn open(deployment: &'a Deployment, effects: Effects) -> Result<Self> {
        let aws = match deployment {
            Deployment::Cloud(cloud) => Some(bind_aws(&cloud.aws, &effects).await?),
            Deployment::Local(_) => None,
        };
        Ok(Self { deployment, effects, aws })
    }

    pub fn deployment(&self) -> &'a Deployment { self.deployment }

    pub fn effects(&self) -> &Effects { &self.effects }

    /// The bound AWS composition of a cloud deployment.
    fn aws(&self) -> Result<&Aws> {
        self.aws.as_ref().ok_or_else(|| Anomaly::from_code(
            rtdb_identity_aws::errors::AWS_CREDENTIALS, "A cloud medium was opened without its bound AWS composition",
        ))
    }

    /// The CloudWatch destination's bound AWS use, for a cloud deployment's serving processes.
    fn cloudwatch(&self) -> Result<Option<rtdb_outbound::AwsScope>> {
        self.aws.as_ref().map(|aws| aws.scope(AwsService::CloudWatch, aws.region()?)).transpose()
    }
}

async fn bind_aws(settings: &AwsSettings, effects: &Effects) -> Result<Aws> {
    let network: Arc<dyn Network> = Arc::new(TcpNetwork::new(Arc::clone(effects.monotonic())));
    Aws::bind(settings, network, rtdb_budget::memory::MemoryBudget::new(1 << 30)).await
}

/// Opens only the providers `process` requires over `deployment` (Pass O §3.1, §3.3): a node opens keepers, storage
/// domain with key retirement and client TLS; a worker opens storage with a shared key service and no retirement; a
/// read follower opens keepers and storage with a shared key service and no retirement; the ingress opens its dedicated identity, client trust and registers; control opens a control-pool identity and registers.
/// The deployment's cloud uses are bound once, here, for every provider of the process.
pub async fn providers(deployment: &Deployment, process: &Process<Runtime>, effects: Effects) -> Result<Providers> {
    let bound = Bound::open(deployment, effects).await?;
    match process {
        Process::Node(node) => Ok(Providers::Node(node_providers(&bound, node.scale()?, identity(&bound).await?).await?)),
        Process::Worker(_) => worker_providers(&bound).await,
        Process::Follower(follower) => follower_providers(&bound, follower).await,
        Process::Ingress(ingress) => ingress_providers(&bound, ingress).await,
        Process::Control(_) => Ok(Providers::Control(control_providers(&bound, identity(&bound).await?).await?)),
        Process::Local(_) => Err(crate::config::invalid("process.local has both control and node providers")),
    }
}

/// Opens the Control and Node providers for one local cell, in that order.
pub async fn local_providers(
    deployment: &Deployment, process: &LocalProcess<Runtime>, effects: Effects,
) -> Result<(Providers, Providers)> {
    let Deployment::Local(local) = deployment else {
        return Err(crate::config::invalid("process.local requires deployment.local"));
    };
    let bound = Bound::open(deployment, effects).await?;
    let trust = read_trust(&local.trust)?;
    let control = fixed_identity(&process.control_identity, trust.clone(), bound.effects())?;
    let node = fixed_identity(&local.identity, trust, bound.effects())?;
    let control_scope = control.0.scope();
    let node_scope = node.0.scope();
    match step::local_pair(control_scope.is_control(), node_scope.is_data(), control_scope.cell == node_scope.cell) {
        LocalPair::Stands => {}
        LocalPair::WrongPool | LocalPair::TwoCells =>
            return Err(crate::config::invalid("process.local requires control-pool and data-pool identities of the same cell")),
    }
    let control = control_providers(&bound, control).await?;
    let node = node_providers(&bound, process.node.scale()?, node).await?;
    Ok((Providers::Control(control), Providers::Node(node)))
}

/// A node's providers over `deployment`: its identity, the cell's registers, a keeper boundary presenting that
/// identity, the storage domain's media under the domain's key home, and the cell's client certificate.
async fn node_providers(
    bound: &Bound<'_>, scale: rtdb_log::keeper::Scale, (identity, certification): (NodeIdentity, Certification),
) -> Result<NodeProviders> {
    let deployment = bound.deployment();
    let effects = bound.effects().clone();
    let (registers, heads, hints) = registers::with_log_objects(bound).await?;
    let records = rtdb_cell_registers::records::ControlRecords::new(registers.clone());
    let key_home = bound_key_home(bound, &records, &identity.scope()).await?;
    let log_keys = log_key_home(bound).await?;
    let segment_keys = log_keys.segment_keys().await?;
    let (zones, replication) = deployment.keeper_topology()?;
    let (log, transport) = keepers::open(
        &identity, key_home.domain(), hints, scale, zones, replication, &effects,
    )?;
    // SPEC P6: a renewal installs the new chain into the keepers' transport in place, so a writer keeps its segments
    // across it.
    if let (Certification::Renewed(renewal), Some(transport)) = (&certification, transport) {
        renewal.on_renew(Arc::new(move |renewed: &NodeIdentity| transport.renew(renewed)));
    }
    let domain = domain_media(bound, &key_home, &identity.scope()).await?;
    let keeper_verifier = log.verifier(keepers::ca_verifier(identity.trust(), deployment.retired_trust(), effects.wall().as_ref())?);
    let network: Arc<dyn Network> = Arc::new(MemberNetwork::new(Arc::clone(effects.monotonic())));
    let cloudwatch = bound.cloudwatch()?;
    let region_recovery = recovery::node_ports(
        bound, &identity.scope().cell, &key_home, &identity.scope(),
    ).await?;
    Ok(NodeProviders {
        effects,
        cloudwatch,
        identity,
        certification,
        registers,
        heads,
        log,
        keeper_verifier,
        pool_keks: Arc::new(rtdb_cell_custody::pool_kek::key_home::KeyHomePoolKeks::new(Arc::clone(&segment_keys))),
        segment_keys,
        log_key_home: log_keys.node_home().await?,
        domain,
        region_recovery,
        network,
    })
}

/// A compaction worker's providers over `deployment`: its identity, the cell's registers, and the storage domain's
/// objects and shared key service (no key retirement, no provider retirement handle).
async fn worker_providers(bound: &Bound<'_>) -> Result<Providers> {
    let effects = bound.effects().clone();
    let (identity, certification) = identity(bound).await?;
    let registers = register_store(bound).await?;
    let records = rtdb_cell_registers::records::ControlRecords::new(registers.clone());
    let key_home = bound_key_home(bound, &records, &identity.scope()).await?;
    let storage = worker_storage_media(bound, &key_home, &identity.scope()).await?;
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
async fn follower_providers(bound: &Bound<'_>, follower: &FollowerProcess) -> Result<Providers> {
    let deployment = bound.deployment();
    let effects = bound.effects().clone();
    let scale = follower.scale()?;
    let (identity, certification) = identity(bound).await?;
    let (registers, heads, hints) = registers::with_log_objects(bound).await?;
    let records = rtdb_cell_registers::records::ControlRecords::new(registers.clone());
    let key_home = bound_key_home(bound, &records, &identity.scope()).await?;
    let log_keys = log_key_home(bound).await?;
    let segment_keys = log_keys.segment_keys().await?;
    let (zones, replication) = deployment.keeper_topology()?;
    let (log, transport) = keepers::open(
        &identity, key_home.domain(), hints, scale, zones, replication, &effects,
    )?;
    if let (Certification::Renewed(renewal), Some(transport)) = (&certification, transport) {
        renewal.on_renew(Arc::new(move |renewed: &NodeIdentity| transport.renew(renewed)));
    }
    let scope = identity.scope();
    let storage = worker_storage_media(bound, &key_home, &scope).await?;
    let keeper_verifier = log.verifier(keepers::ca_verifier(identity.trust(), deployment.retired_trust(), effects.wall().as_ref())?);
    let network: Arc<dyn Network> = Arc::new(MemberNetwork::new(Arc::clone(effects.monotonic())));
    let cloudwatch = bound.cloudwatch()?;
    Ok(Providers::Follower(FollowerProviders {
        effects,
        cloudwatch,
        due_keys: key_home.due_signing_keys(scope.cell.as_str(), scope.pool.as_str())?,
        session_state: key_home.session_state_keys(scope.cell.as_str(), scope.pool.as_str())?,
        identity,
        certification,
        registers,
        heads,
        log,
        keeper_verifier,
        segment_keys,
        log_key_home: log_keys.node_home().await?,
        storage,
        network,
    }))
}

/// The ingress reads membership and holds its own certificate and the client trust anchors.
async fn ingress_providers(bound: &Bound<'_>, ingress: &IngressProcess) -> Result<Providers> {
    let deployment = bound.deployment();
    let effects = bound.effects().clone();
    let cell = rtdb_domain::names::CellName::try_from(ingress.cell.clone())?;
    let anchors = match &ingress.client_ca_pem {
        Some(pem) => pem.as_bytes().to_vec(),
        None => read(deployment.trust())?,
    };
    let clients = rtdb_identity::ingress::ClientPoolTrust::from_pem(cell, &anchors)?;
    let (identity, certification) = identity(bound).await?;
    let registers = register_store(bound).await?;
    let network: Arc<dyn Network> = Arc::new(MemberNetwork::new(Arc::clone(effects.monotonic())));
    Ok(Providers::Ingress(IngressProviders {
        effects, identity, certification, clients, registers, network,
    }))
}

/// The control process's providers over `deployment`: its control-pool identity and the cell's registers.
async fn control_providers(
    bound: &Bound<'_>, (identity, certification): (NodeIdentity, Certification),
) -> Result<ControlProviders> {
    let effects = bound.effects().clone();
    let (registers, heads, _) = registers::with_log_objects(bound).await?;
    let network: Arc<dyn Network> = Arc::new(MemberNetwork::new(Arc::clone(effects.monotonic())));
    Ok(ControlProviders {
        effects,
        identity,
        certification,
        registers,
        heads: rtdb_log::scoped_head::HeadCensus::new(heads),
        region_recovery: recovery::control_ports(bound)?,
        network,
    })
}

/// The process identity and how its certificate stays current; a renewed certificate renews for as long as the
/// process holds its [`Certification`].
async fn identity(bound: &Bound<'_>) -> Result<(NodeIdentity, Certification)> {
    let effects = bound.effects();
    match bound.deployment() {
        Deployment::Cloud(cloud) => match &cloud.identity {
            IdentitySource::Issued { url, ca_certificate } => {
                issued_identity(&cloud.trust, url, ca_certificate, bound.aws()?, effects).await
            }
            IdentitySource::Certificate(files) => fixed_identity(files, read_trust(&cloud.trust)?, effects),
        },
        Deployment::Local(local) => fixed_identity(&local.identity, read_trust(&local.trust)?, effects),
    }
}

/// An operator's own identity from `source`, under the anchors at `trust`. An issued identity binds the operator
/// process's AWS composition from `environment`, the snapshot its root captured; a certificate binds none.
pub(crate) async fn open_operator(
    trust: &Path, source: &IdentitySource, environment: &Environment, effects: &Effects,
) -> Result<rtdb_identity::OperatorIdentity> {
    let trust = read_trust(trust)?;
    let (key, certificate) = match source {
        IdentitySource::Issued { url, ca_certificate } => {
            let settings = AwsSettings::decode(|name| environment.get(name).map(str::to_owned))?;
            let aws = bind_aws(&settings, effects).await?;
            let key = NodeKey::generate(effects.entropy().as_ref())?;
            let certificate = issuance_port(&trust, url, ca_certificate, &aws, effects)?.obtain(&key).await?;
            (key, certificate)
        }
        IdentitySource::Certificate(files) => (
            NodeKey::from_pkcs8(&read(&files.private_key)?)?, Certificate::from_pem(&read(&files.certificate)?)?,
        ),
    };
    let now = effects.wall().now().to_system_time().ok_or_else(|| {
        Anomaly::from_code(rtdb_identity_records::errors::INVALID_CERTIFICATE, "The operator clock is outside its supported range")
    })?;
    rtdb_identity::OperatorIdentity::new(key, certificate, trust, now)
}

fn issuance_port(
    trust: &Trust, url: &str, ca_certificate: &str, aws: &Aws, effects: &Effects,
) -> Result<Arc<rtdb_identity_aws::FunctionUrlPort>> {
    let wall = effects.wall();
    let monotonic = effects.monotonic();
    let anchors = rtdb_outbound::TrustAnchors::from_pem(ca_certificate.as_bytes())?;
    let network: Arc<dyn Network> = Arc::new(TcpNetwork::new(Arc::clone(monotonic)));
    let endpoint = rtdb_outbound::InfrastructureEndpoint::new(url, Some(anchors))?;
    let grant = rtdb_outbound::Infrastructure::new(network, vec![endpoint], None)?;
    let http = rtdb_outbound::HttpClient::new(grant, rtdb_budget::memory::MemoryBudget::new(2 << 20));
    let port = Arc::new(rtdb_identity_aws::FunctionUrlPort::new(
        url, aws.region()?, aws.credentials(), trust.clone(), Arc::clone(wall), http,
    )?);
    Ok(port)
}

fn read_trust(trust: &Path) -> Result<Trust> {
    Trust::from_pem(&read(trust)?, Arc::new(rtdb_identity::UrnSubjectCodec::logkeeper()))
}

/// An identity issued by the cell's function URL: the request is signed with the process's bound AWS credentials and
/// posted only to the URL's origin under its own HTTPS anchors; the cell CA anchors at `trust` verify the result.
async fn issued_identity(
    trust: &Path, url: &str, ca_certificate: &str, aws: &Aws, effects: &Effects,
) -> Result<(NodeIdentity, Certification)> {
    let trust = read_trust(trust)?;
    let wall = Arc::clone(effects.wall());
    let monotonic = Arc::clone(effects.monotonic());
    let port = issuance_port(&trust, url, ca_certificate, aws, effects)?;
    let now = wall.now().to_system_time().ok_or_else(|| {
        Anomaly::from_code(rtdb_identity_records::errors::INVALID_CERTIFICATE, "The deployment identity clock is outside its supported range")
    })?;
    let identity = NodeIdentity::obtain(effects.entropy().as_ref(), port.as_ref(), trust, now).await?;
    let renewal = Renewal::spawn(identity.clone(), port as Arc<dyn IdentityPort>, Policy::default(), wall, monotonic);
    Ok((identity, Certification::Renewed(renewal)))
}

fn fixed_identity(files: &CertificateFiles, trust: Trust, effects: &Effects) -> Result<(NodeIdentity, Certification)> {
    let wall = Arc::clone(effects.wall());
    let monotonic = Arc::clone(effects.monotonic());
    let certificate = Certificate::from_pem(&read(&files.certificate)?)?;
    let key = NodeKey::from_pkcs8(&read(&files.private_key)?)?;
    let now = wall.now().to_system_time().ok_or_else(|| {
        Anomaly::from_code(rtdb_identity_records::errors::INVALID_CERTIFICATE, "The deployment identity clock is outside its supported range")
    })?;
    let identity = NodeIdentity::new(key, certificate, trust, now)?;
    Ok((identity.clone(), Certification::Fixed(static_standing(identity, wall, monotonic))))
}

/// A certificate that is never renewed still hands off before it expires: `Expiring` one lead before `not_after`, then
/// `Expired`.
fn static_standing(identity: NodeIdentity, wall: Arc<dyn WallClock>, monotonic: Arc<dyn Monotonic>) -> watch::Receiver<Standing> {
    let not_after_sys = identity.not_after();
    let not_after = WallTime::from_system_time(not_after_sys).as_micros();
    let lead = step::lead_micros(Policy::default().expiry_lead.as_micros());
    let hand_off = hand_off_at(WallTime::from_system_time(identity.not_before()).as_micros(), not_after, lead);
    let standing = move |now: WallTime| certificate_standing(phase(now.as_micros(), hand_off, not_after), not_after_sys);
    let (sender, receiver) = watch::channel(standing(wall.now()));
    tokio::spawn(async move {
        loop {
            let now = wall.now();
            let Some(next) = next_change(now.as_micros(), hand_off, not_after) else { return };
            let capped = WallTime::from_micros(step::next_look(now.as_micros(), next));
            let deadline = deadline_tick(wall.as_ref(), monotonic.as_ref(), capped);
            tokio::select! {
                biased;
                () = sender.closed() => return,
                () = monotonic.sleep_until(deadline) => {}
            }
            let current = standing(wall.now());
            sender.send_if_modified(|value| { let changed = *value != current; *value = current; changed });
        }
    });
    receiver
}

fn certificate_standing(phase: Phase, not_after: std::time::SystemTime) -> Standing {
    match phase {
        Phase::Expired => Standing::Expired,
        Phase::Expiring => Standing::Expiring { not_after },
        Phase::Serving => Standing::Serving { not_after },
    }
}

/// The cell's registers.
pub async fn registers(bound: &Bound<'_>) -> Result<Registers> {
    Ok(Registers::new(register_store(bound).await?))
}

fn apple_sync() -> Result<rtdb_store_fs::AppleSync> {
    rtdb_store_fs::AppleSync::from_setting(std::env::var("RTDB_APPLE_SYNC").ok().as_deref())
}

pub(self) fn keyhome_sync_policy() -> Result<logkeeper_durable::SyncPolicy> {
    Ok(match apple_sync()? {
        rtdb_store_fs::AppleSync::Full => logkeeper_durable::SyncPolicy::Full,
        rtdb_store_fs::AppleSync::Fsync => logkeeper_durable::SyncPolicy::Fsync,
    })
}

/// The register space the cell's registers live in: a local provider leaf under the deployment's `registers/`
/// directory, or an S3 bucket's register space with conditional puts.
pub async fn register_store(bound: &Bound<'_>) -> Result<rtdb_blob::RegisterSpace> {
    match bound.deployment() {
        Deployment::Local(local) => {
            let dir = local.directory.join("registers");
            std::fs::create_dir_all(&dir).map_err(|error| {
                Anomaly::from_code(crate::errors::IO, format!("{}: {error}", dir.display()))
            })?;
            let opened = rtdb_store_fs::FsConfig::new(dir)
                .with_apple_sync(apple_sync()?)
                .open(
                    rtdb_blob::IoRegion::new(Arc::clone(bound.effects().monotonic())), Arc::clone(bound.effects().entropy()),
                    &rtdb_blob::StorageRoot::root(),
                )
                .await?;
            Ok(opened.registers)
        }
        Deployment::Cloud(cloud) => registers::s3(&cloud.registers, bound.effects(), bound.aws()?).await,
    }
}

/// The key home of the deployment's storage domain.
pub async fn key_home(bound: &Bound<'_>) -> Result<KeyHomeMedia> {
    key_home::open(bound).await
}

/// The key home of the log of the deployment's storage domain, for a node or a follower. Its caller has confirmed the pool's
/// domain and media ([`bound_key_home`]), which name these buckets too.
pub async fn log_key_home(bound: &Bound<'_>) -> Result<LogKeyMedia> {
    key_home::open_log(bound).await
}

/// The key home of `scope`'s pool, opened only where the pool is bound to the domain and the media this deployment names.
/// Media under another name can be empty, and a process over an empty store finds nothing owed and records it as done.
async fn bound_key_home(
    bound: &Bound<'_>, records: &rtdb_cell_registers::records::ControlRecords, scope: &PoolAddress,
) -> Result<KeyHomeMedia> {
    let pool = rtdb_cell_registers::pool_name::data_pool(scope.pool.as_str())?;
    records.confirm_pool_domain(&pool, &bound.deployment().binding()?).await?;
    key_home(bound).await
}

/// The media of the deployment's storage domain for a node of `scope`'s pool: its objects (opened at the
/// deployment's provider leaf with its retirement handle) and the services of its key home, `key_home`.
pub async fn domain_media(bound: &Bound<'_>, key_home: &KeyHomeMedia, scope: &PoolAddress) -> Result<DomainMedia> {
    let domain = key_home.domain();
    tracing::info!(cell = %scope.cell, pool = %scope.pool, %domain, "Opening the pool's storage domain");
    Ok(DomainMedia {
        storage: storage_media(bound, key_home, scope, Role::Node).await?,
        due_keys: key_home.due_signing_keys(scope.cell.as_str(), scope.pool.as_str())?,
        session_state: key_home.session_state_keys(scope.cell.as_str(), scope.pool.as_str())?,
    })
}

/// The storage media of `deployment` for a compaction worker of `scope`'s pool: its objects (without a provider
/// retirement handle) and the shared key service (without a key retirement).
pub async fn worker_storage_media(bound: &Bound<'_>, key_home: &KeyHomeMedia, scope: &PoolAddress) -> Result<StorageMedia> {
    let domain = key_home.domain();
    tracing::info!(cell = %scope.cell, pool = %scope.pool, %domain, "Opening the pool's worker storage domain");
    storage_media(bound, key_home, scope, Role::Reader).await
}

/// The storage media of the deployment's domain with the handles that `role` holds.
async fn storage_media(bound: &Bound<'_>, key_home: &KeyHomeMedia, scope: &PoolAddress, role: Role) -> Result<StorageMedia> {
    let domain = key_home.domain().clone();
    let root = rtdb_blob::StorageRoot::parse(&format!("data/{domain}"))?;
    let objects = domain_objects(bound, &root, step::holds_retirement(role)).await?;
    Ok(StorageMedia {
        domain,
        opened: bound.deployment().binding()?,
        recovery_history: recovery_history(bound, role)?,
        objects,
        keys: domain_keys(bound, role).await?,
        key_home: key_home.node_home().await?,
        keyrings: key_home.keyrings(scope).await?,
    })
}

async fn domain_objects(bound: &Bound<'_>, root: &rtdb_blob::StorageRoot, with_retirement: bool) -> Result<OpenedObjects> {
    match bound.deployment() {
        Deployment::Local(local) => local_objects(&local.directory, root, bound.effects(), with_retirement).await,
        Deployment::Cloud(cloud) => cloud_objects(&cloud.objects, root, bound.effects(), bound.aws()?, with_retirement).await,
    }
}

fn recovery_history(bound: &Bound<'_>, role: Role) -> Result<Option<rtdb_log::recovery_history::RecoveryHistory>> {
    let cloud = match bound.deployment() {
        Deployment::Cloud(cloud) => Some(cloud),
        Deployment::Local(_) => None,
    };
    if !step::reads_recovery(role, cloud.is_some()) { return Ok(None); }
    cloud.map(|cloud| key_home::recovery_history(cloud, bound)).transpose()
}

/// A node over a storage domain disposes of its databases' key series, so it holds the retirement.
async fn domain_keys(bound: &Bound<'_>, role: Role) -> Result<Keys> {
    let service = key_home::key_service(bound).await?;
    Ok(if step::holds_retirement(role) { Keys::Retiring(service.with_retirement().1) } else { Keys::Shared(Arc::new(service)) })
}

/// A local domain's objects through [`rtdb_store_fs::FsConfig`], under the domain's root, together with its
/// retirement handle when `with_retirement` is true (nodes only; workers never delete).
async fn local_objects(
    directory: &Path, root: &rtdb_blob::StorageRoot, effects: &Effects, with_retirement: bool,
) -> Result<OpenedObjects> {
    let dir = directory.join("objects");
    std::fs::create_dir_all(&dir).map_err(|error| {
        Anomaly::from_code(crate::errors::IO, format!("{}: {error}", dir.display()))
    })?;
    let io = rtdb_blob::IoRegion::new(Arc::clone(effects.monotonic()));
    let config = rtdb_store_fs::FsConfig::new(dir).with_apple_sync(apple_sync()?);
    let opened = config.open(Arc::clone(&io), Arc::clone(effects.entropy()), root).await?;
    let retirement = if with_retirement { Some(Arc::new(config.open_retirement(io, Arc::clone(effects.entropy()), root).await?)) } else { None };
    Ok(OpenedObjects { opened, retirement })
}

/// A cloud domain's objects at their provider, under the domain's root, together with its retirement handle when
/// `with_retirement` is true (nodes only; workers never delete). S3 objects use the process's bound AWS composition.
async fn cloud_objects(
    objects: &CloudObjects, root: &rtdb_blob::StorageRoot, effects: &Effects, aws: &Aws, with_retirement: bool,
) -> Result<OpenedObjects> {
    let io = rtdb_blob::IoRegion::new(Arc::clone(effects.monotonic()));
    let wall = Arc::clone(effects.wall());
    match objects {
        CloudObjects::S3(location) => {
            let scope = aws.scope(AwsService::S3 { bucket: &location.bucket }, aws.region()?)?;
            let mut config = rtdb_s3::S3Config::new(location.bucket.clone());
            config.prefix = location.prefix.clone();
            config.region = Some(scope.region().to_owned());
            let creds: Arc<dyn rtdb_s3::credential_port::S3CredentialPort> =
                Arc::new(rtdb_s3::aws_credentials::AwsBoundCredentials::from_provider(scope.credentials().clone(), wall));
            let http = scope.http().clone();
            let opened = config.open(http.clone(), Arc::clone(&creds), Arc::clone(&io), Arc::clone(effects.entropy()), root).await?;
            let retirement = if with_retirement { Some(Arc::new(config.open_retirement(http, creds, io, Arc::clone(effects.entropy()), root).await?)) } else { None };
            Ok(OpenedObjects { opened, retirement })
        }
        CloudObjects::Azure { storage_account, container, prefix, token_file, ca_certificate } => {
            let mut config = rtdb_azure::AzureConfig::new(storage_account, container);
            config.prefix = prefix.clone();
            let http = object_http(config.endpoint()?.as_str(), ca_certificate, effects)?;
            let creds: Arc<dyn rtdb_azure::credential_port::AzureCredentialPort> = Arc::new(object_token::ObjectToken::new(token_file.clone(), Arc::clone(&wall)));
            let ports = rtdb_azure::AzurePorts { wall, entropy: Arc::clone(effects.entropy()) };
            let opened = config.open(http.clone(), Arc::clone(&creds), Arc::clone(&io), ports.clone(), root).await?;
            let retirement = if with_retirement { Some(Arc::new(config.open_retirement(http, creds, io, ports, root).await?)) } else { None };
            Ok(OpenedObjects { opened, retirement })
        }
        CloudObjects::Gcs { project_id, bucket, prefix, token_file, ca_certificate } => {
            let mut config = rtdb_gcs::GcsConfig::new(project_id, bucket);
            config.prefix = prefix.clone();
            let http = object_http(config.endpoint()?.as_str(), ca_certificate, effects)?;
            let creds: Arc<dyn rtdb_gcs::credential_port::GcsCredentialPort> = Arc::new(object_token::ObjectToken::new(token_file.clone(), Arc::clone(&wall)));
            let opened = config.open(http.clone(), Arc::clone(&creds), Arc::clone(&io), Arc::clone(effects.entropy()), root).await?;
            let retirement = if with_retirement { Some(Arc::new(config.open_retirement(http, creds, io, Arc::clone(effects.entropy()), root).await?)) } else { None };
            Ok(OpenedObjects { opened, retirement })
        }
    }
}

fn object_http(url: &str, ca: &str, effects: &Effects) -> Result<rtdb_outbound::HttpClient<rtdb_outbound::Infrastructure>> {
    use rtdb_outbound::{InfrastructureEndpoint, Infrastructure, TrustAnchors, HttpClient};
    let network = Arc::new(TcpNetwork::new(Arc::clone(effects.monotonic())));
    let endpoint = InfrastructureEndpoint::new(url, Some(TrustAnchors::from_pem(ca.as_bytes())?))?;
    let grant = Infrastructure::new(network, vec![endpoint], None)?;
    Ok(HttpClient::new(grant, rtdb_budget::memory::MemoryBudget::new(128 << 20)))
}

/// The client-facing TLS configuration: the cell's public certificate, never the node identity.
fn read(path: &Path) -> Result<Vec<u8>> {
    std::fs::read(path).map_err(|error| Anomaly::from_code(crate::errors::IO, format!("{}: {error}", path.display())))
}
