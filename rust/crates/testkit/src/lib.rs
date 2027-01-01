//! In-process hosted RTDB on a seeded virtual clock.
//!
//! Call [`run`] from a synchronous test. The scenario and all drivers run inside the same paused runtime.
//! Each endpoint owns a separate client link into one shared pool. The addresses exist only on its memory network.
#![forbid(unsafe_code)]

mod scenario_step;

use std::{net::{Ipv4Addr, SocketAddr}, num::NonZeroU16, sync::Arc, time::Duration};

use base64::{Engine as _, engine::general_purpose::STANDARD};
use rtdb_auth::{AuthConfig, ROOT_USERNAME, Secret};
use rtdb_client::{
    AdminClient, CellName, TrustBundle, Connections, Effects, FixedCredentials, HandleEvidence, HostedConfig,
    HostedDatabase, Origin,
    admin::{AdminConfig, CreateDatabase, Login}, api::{Anomaly, DatabaseId},
};
use rtdb_effects::deterministic::{Consultation, DeterministicEffects, FaultPlan, ProcessIdentity, Seed, SiteFilter, StreamFault};
use rtdb_host::{
    assemble::assemble, errors::{INVALID_NODE_CONFIG, NOT_SERVED}, handle::HostHandle,
    memory::{MEMORY_CELL, MemoryMedia}, spec::Role,
};
use rtdb_log::SourceId;
use rtdb_net::faulty::Faulty;

const POOL: &str = "pool-a";
const PASSWORD: &str = "in-process-test";
const WITHIN: Duration = Duration::from_secs(30);

type Result<T> = std::result::Result<T, Anomaly>;

fn unavailable(message: &str) -> Anomaly { Anomaly::from_code(NOT_SERVED, message) }
fn invalid(message: &str) -> Anomaly { Anomaly::from_code(INVALID_NODE_CONFIG, message) }

/// A client of one serving node, with the time and credentials of this simulation.
pub struct Endpoint {
    connections: Arc<Connections>,
    login: Login,
    evidence: HandleEvidence,
    consultation: Consultation,
    client: ProcessIdentity,
}

impl Endpoint {
    pub fn connections(&self) -> Arc<Connections> { self.connections.clone() }
    pub fn evidence(&self) -> &HandleEvidence { &self.evidence }

    pub fn admin(&self) -> AdminClient {
        AdminClient::new(self.connections(), AdminConfig {
            login: Some(self.login.clone()), patience: WITHIN,
        })
    }

    pub fn database(&self, id: DatabaseId, name: &str) -> HostedDatabase {
        HostedDatabase::new(self.connections(), HostedConfig {
            id, name: name.to_owned(), requires: Default::default(),
            credentials: Arc::new(FixedCredentials(None)), patience: WITHIN, evidence: Some(self.evidence.clone()),
        }).with_login(self.login.clone())
    }

    pub async fn create(&self, order: &CreateDatabase) -> Result<HostedDatabase> {
        self.admin().create_database(order).await?;
        Ok(self.database(order.database, &order.name))
    }

    fn filter(&self) -> SiteFilter {
        SiteFilter { process: Some(self.client.clone()), ..SiteFilter::any() }
    }

    /// Interrupts both open streams and subsequent attempts to connect.
    pub fn disconnect(&self) { self.consultation.partition_stream(self.filter(), StreamFault::Sever); }
    pub fn delay(&self, by: Duration) { self.consultation.partition_stream(self.filter(), StreamFault::Delay(by)); }
    pub fn heal(&self) -> bool { self.consultation.heal_stream(&self.filter()) }
}

pub struct Cluster {
    media: MemoryMedia,
    endpoints: Vec<Endpoint>,
}

impl Cluster {
    pub fn endpoints(&self) -> &[Endpoint] { &self.endpoints }
    pub fn keeper_count(&self) -> usize { self.media.logs().keepers().len() }

    fn keeper(&self, index: usize) -> Result<SourceId> {
        scenario_step::keeper_id(&self.media.logs().keepers(), index)
            .map_err(|scenario_step::UnknownKeeper| invalid("Unknown keeper index"))
    }

    pub fn stop_keeper(&self, index: usize) -> Result<()> {
        self.media.logs().stop(self.keeper(index)?);
        Ok(())
    }

    pub fn restart_keeper(&self, index: usize) -> Result<()> {
        self.media.logs().restart(self.keeper(index)?);
        Ok(())
    }

    /// Cuts the power of a keeper and restarts it at once. It lost what its disk had not synced.
    pub fn crash_keeper(&self, index: usize) -> Result<()> {
        self.media.logs().crash(self.keeper(index)?);
        Ok(())
    }

    /// Restarts a keeper on an empty disk. It has none of the records that it held.
    pub fn lose_keeper_disk(&self, index: usize) -> Result<()> {
        self.media.logs().replace_disk(self.keeper(index)?);
        Ok(())
    }

    /// Answers of a keeper take `by` longer. Zero ends the fault.
    pub fn slow_keeper(&self, index: usize, by: Duration) -> Result<()> {
        self.media.logs().delay(self.keeper(index)?, by);
        Ok(())
    }

    /// Yield to the same virtual clock as the client retries, node leases and keeper timers.
    pub async fn sleep(&self, duration: Duration) { tokio::time::sleep(duration).await; }
}

struct Process {
    host: HostHandle,
    driver: tokio::task::JoinHandle<Result<()>>,
    _cache: Option<tempfile::TempDir>,
}

impl Process {
    async fn serving(&self) -> Result<rtdb_host::driver::Addresses> {
        tokio::time::timeout(WITHIN, self.host.lifecycle().serving()).await
            .map_err(|_| unavailable("Host startup timed out"))?
    }

    async fn drain(&mut self) -> Result<()> {
        self.host.shutdown();
        tokio::time::timeout(WITHIN, &mut self.driver).await
            .map_err(|_| unavailable("Host shutdown timed out"))?
            .map_err(|e| unavailable(&e.to_string()))?
    }
}

impl Drop for Process {
    fn drop(&mut self) {
        if !self.driver.is_finished() {
            self.host.kill();
            self.driver.abort();
        }
    }
}

fn anchors(media: &MemoryMedia) -> Result<TrustBundle> {
    let encoded = STANDARD.encode(media.client_root().as_ref());
    let mut pem = b"-----BEGIN CERTIFICATE-----\n".to_vec();
    for line in encoded.as_bytes().chunks(64) {
        pem.extend_from_slice(line);
        pem.push(b'\n');
    }
    pem.extend_from_slice(b"-----END CERTIFICATE-----\n");
    TrustBundle::simulated(CellName::try_from(MEMORY_CELL.to_owned())?, &pem, media.logs().identities())
}

async fn start_control(media: &MemoryMedia, auth: &AuthConfig) -> Result<Process> {
    let mut spec = media.embedded_control_spec();
    let Role::Control(settings) = &mut spec.role else { return Err(invalid("Expected Control")) };
    settings.configured_access = auth.clone();
    let (host, driver) = assemble(spec, media.control_providers().await?).await?;
    Ok(Process { host, driver: tokio::spawn(driver.run()), _cache: None })
}

/// Starts the serving node whose TLS client listener is `address`.
async fn start_node(media: &MemoryMedia, auth: &AuthConfig, address: SocketAddr) -> Result<Process> {
    let cache = tempfile::tempdir().map_err(|e| unavailable(&e.to_string()))?;
    let mut spec = media.embedded_node_spec(cache.path(), 512 << 20, std::time::UNIX_EPOCH)?;
    let Role::Node(node) = &mut spec.role else { return Err(invalid("Expected serving node")) };
    node.client = address;
    node.local = None;
    node.configuration = rtdb_host::config::NodeConfiguration::from_engine(
        rtdb_host::config::yaml::parse_yaml(&format!(
            "compactor: {{threads: 0}}\ndatabaseAdminPrincipals: [{{kind: local, realm: {MEMORY_CELL}, subject: {ROOT_USERNAME}, incarnation: 00000000-0000-0000-0000-000000000000}}]"
        ))?,
        std::time::UNIX_EPOCH,
    )?;
    node.configuration.pgwire = None;
    node.configuration.grpc = Some(rtdb_host::config::GrpcSettings { flight_sql: None, ..Default::default() });
    node.configuration.auth = auth.clone();
    node.pool_class = Some(rtdb_cell_registers::pool_class::PoolClass::parse("data")?);
    let (host, driver) = assemble(spec, media.providers(POOL).await?).await?;
    Ok(Process { host, driver: tokio::spawn(driver.run()), _cache: Some(cache) })
}

/// Waits until `process` serves and `control` can place a database in its pool.
async fn placeable(control: &Process, process: &Process, effects: &rtdb_effects::Effects) -> Result<rtdb_net::NetAddress> {
    let addresses = process.serving().await?;
    let client = addresses.client.ok_or_else(|| unavailable("Node has no client listener"))?;
    let pool = process.host.pool().ok_or_else(|| unavailable("Node has no pool"))?;
    tokio::time::timeout(WITHIN, control.host.wait_for_pool_capacity(pool, &**effects.wall())).await
        .map_err(|_| unavailable("No placement capacity"))?;
    Ok(client)
}

fn endpoint(
    media: &MemoryMedia, anchors: &TrustBundle, effects: &rtdb_effects::Effects, consultation: &Consultation,
    address: rtdb_net::NetAddress,
) -> Result<Endpoint> {
    let evidence = HandleEvidence::account(anchors.clone(), ROOT_USERNAME, rtdb_auth::AccountIncarnation::ROOT.as_bytes());
    let client = ProcessIdentity::new(format!("client-{address}"));
    let network = Arc::new(Faulty::new(media.network(), consultation.clone(), client.clone()));
    let origin = Origin::tls_at(
        network, address, &format!("{POOL}.memory.localhost"), anchors.tls(None), effects.wall().clone(),
    )?;
    let connections = Arc::new(Connections::new(&origin, Effects {
        clock: effects.monotonic().clone(), entropy: effects.entropy().clone(),
    })?);
    Ok(Endpoint {
        connections, login: Login::password(ROOT_USERNAME, PASSWORD)?,
        evidence, client, consultation: consultation.clone(),
    })
}

/// Drains every node before the control process that places on them.
async fn drain_all(processes: &mut [(SocketAddr, Process)], control: &mut Process) -> Result<()> {
    for (_, process) in processes { process.drain().await?; }
    control.drain().await
}

/// Run one scenario on a fresh cell. The runtime belongs to this call, so do not nest it inside Tokio.
pub fn run<T>(
    seed: u64, nodes: NonZeroU16, scenario: impl AsyncFnOnce(&Cluster) -> Result<T>,
) -> Result<T> {
    let runtime = DeterministicEffects::new(Seed(seed), FaultPlan::empty())?;
    let effects = runtime.effects();
    let consultation = runtime.consultation();
    let media = MemoryMedia::simulated(effects.clone(), runtime.handle())?;
    runtime.block_on(async move {
        let anchors = anchors(&media)?;
        let auth = AuthConfig::SingleRootUser { password: Secret::new(PASSWORD) };
        let mut control = start_control(&media, &auth).await?;
        let mut processes = Vec::new();
        while let Some(port) = scenario_step::next_client_port(processes.len(), nodes.get()) {
            let address = SocketAddr::from((Ipv4Addr::LOCALHOST, port));
            processes.push((address, start_node(&media, &auth, address).await?));
        }
        control.serving().await?;
        let endpoints = connect_endpoints(&media, &anchors, &effects, &consultation, &control, &processes).await?;
        let mut cluster = Cluster { media, endpoints };
        let result = scenario(&cluster).await;
        for endpoint in cluster.endpoints() { endpoint.heal(); }
        cluster.endpoints.clear();
        let drained = drain_all(&mut processes, &mut control).await;
        scenario_step::finish(result, drained)
    })
}

async fn connect_endpoints(
    media: &MemoryMedia, anchors: &TrustBundle, effects: &rtdb_effects::Effects, consultation: &Consultation,
    control: &Process, processes: &[(SocketAddr, Process)],
) -> Result<Vec<Endpoint>> {
    let mut endpoints = Vec::with_capacity(processes.len());
    while let Some(process) = scenario_step::next_process(processes, endpoints.len()) {
        let client_addr = placeable(control, process, effects).await?;
        endpoints.push(endpoint(media, anchors, effects, consultation, client_addr)?);
    }
    Ok(endpoints)
}
